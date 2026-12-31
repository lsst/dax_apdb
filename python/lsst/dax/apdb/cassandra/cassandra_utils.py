# This file is part of dax_apdb.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (http://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

from __future__ import annotations

__all__ = [
    "ApdbCassandraTableData",
    "PreparedStatementCache",
    "StatementFactory",
    "literal",
    "quote_id",
    "raw_data_factory",
    "select_concurrent",
]

import logging
import math
import warnings
from collections.abc import Collection, Iterable, Iterator, Sequence
from datetime import datetime, timedelta
from typing import Any, Literal, overload
from uuid import UUID

import felis.datamodel
import numpy as np
import pandas

# If cassandra-driver is not there the module can still be imported
# but things will not work.
try:
    import cassandra.concurrent
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Session
    from cassandra.query import PreparedStatement, SimpleStatement

    CASSANDRA_IMPORTED = True
except ImportError:
    CASSANDRA_IMPORTED = False
    EXEC_PROFILE_DEFAULT = object()

from .. import schema_model
from ..apdbReplica import ApdbTableData
from .queries import Query

_LOG = logging.getLogger(__name__)


class ApdbCassandraTableData(ApdbTableData):
    """Implementation of ApdbTableData that wraps Cassandra raw data."""

    def __init__(self, columns: list[str], rows: list[tuple]):
        self._columns = columns
        self._rows = rows
        self._column_types: dict[str, felis.datamodel.DataType] = {}

    def set_column_types(self, types: dict[str, felis.datamodel.DataType]) -> None:
        """Update column types.

        Parameters
        ----------
        types : `dict`[`str`, `felis.datamodel.DataType`]
            Mapping of column name its type.

        Notes
        -----
        Due to the way how instances of this class are constructed it is
        impossible to pass types of columns to the constructor, instead we will
        need to make a call to this method after construction.
        """
        self._column_types = types

    def column_names(self) -> Sequence[str]:
        # docstring inherited
        return self._columns

    def column_index(self, name: str) -> int:
        # docstring inherited
        return self._columns.index(name)

    def column_defs(self) -> Sequence[tuple[str, felis.datamodel.DataType]]:
        return tuple((column, self._column_types[column]) for column in self._columns)

    def rows(self) -> Collection[tuple]:
        # docstring inherited
        return self._rows

    def append(self, other: ApdbCassandraTableData) -> None:
        """Extend rows in this table with rows in other table"""
        if self._columns != other._columns:
            raise ValueError(f"Different columns returned by queries: {self._columns} and {other._columns}")
        self._rows.extend(other._rows)

    def project(self, *, drop: Iterable[str] = set()) -> None:
        """Modify data in place by droppiing some columns."""
        drop_set = set(drop)
        if not drop_set:
            return

        drop_idx = []
        for idx, col_name in enumerate(self._columns):
            if col_name in drop_set:
                drop_idx.append(idx)
        # Have to reverse it so deletion does not change index.
        drop_idx.reverse()

        for row_idx in range(len(self._rows)):
            row = list(self._rows[row_idx])
            for idx in drop_idx:
                del row[idx]
            self._rows[row_idx] = tuple(row)

        for idx in drop_idx:
            del self._columns[idx]

    def to_pandas(self, table: schema_model.Table) -> pandas.DataFrame:
        """Convert data to pandas DataFrame.

        Parameters
        ----------
        table : `schema_model.Table`
            Table schema matching the data in this instance.

        Returns
        -------
        dataframe : `pandas.DataFrame`
            Resulting DataFrame.
        """
        column_types = {column_def.name: column_def.pandas_type for column_def in table.columns}

        # In rare cases there could be columns that are not in the configured
        # schema, e.g. during schema migrations. Use object column type for
        # them but also produce a warning.
        extra_columns = [column for column in self._columns if column not in column_types]
        if extra_columns:
            warnings.warn(
                f"Query result includes column(s) do not appear in schema for table {table.name}: "
                f"{', '.join(extra_columns)}",
                stacklevel=2,
            )

        if not self._rows:
            column_data = {}
            for column in self._columns:
                column_data[column] = pandas.Series(dtype=column_types.get(column, object))
            return pandas.DataFrame(column_data)

        # To avoid nested loops convert everything to ndarray.
        array = np.array(self._rows, dtype=object)
        array = array.T
        column_data = {}
        for i, column in enumerate(self._columns):
            column_data[column] = pandas.Series(array[i], dtype=column_types.get(column, object))
        return pandas.DataFrame(column_data)

    def __iter__(self) -> Iterator[tuple]:
        """Make it look like a row iterator, needed for some odd logic."""
        return iter(self._rows)


class PreparedStatementCache:
    """Cache for prepared Cassandra statements"""

    def __init__(self, session: Session) -> None:
        self._session = session
        self._prepared_statements: dict[str, PreparedStatement] = {}

    def prepare(self, query: str) -> PreparedStatement:
        """Convert query string into prepared statement."""
        stmt = self._prepared_statements.get(query)
        if stmt is None:
            stmt = self._session.prepare(query)
            self._prepared_statements[query] = stmt
        return stmt


class StatementFactory:
    """Class that builds Cassandra statements from Query objects."""

    def __init__(self, session: Session, cache: PreparedStatementCache | None = None) -> None:
        self._session = session
        self._prepared_cache = cache

    @overload
    def __call__(self, query: Query, prepare: Literal[False]) -> SimpleStatement: ...

    @overload
    def __call__(self, query: Query, prepare: Literal[True]) -> PreparedStatement: ...

    @overload
    def __call__(self, query: Query, prepare: bool = False) -> PreparedStatement | SimpleStatement: ...

    def __call__(self, query: Query, prepare: bool = False) -> PreparedStatement | SimpleStatement:
        """Generate Cassandra statement from Query.

        Parameters
        ----------
        query : `Query`
            Query to convert to Cassandra statement.
        prepare : `bool`, optional
            if `True` then generate prepared statement (and only if
            ``query.can_prepare`` is True).

        Returns
        -------
        statement : `PreparedStatement` or `SimpleStatement`
            Statement to execute.
        """
        if prepare and query.can_prepare and self._prepared_cache is not None:
            stmt = self._prepared_cache.prepare(query.render("?"))
        else:
            stmt = SimpleStatement(query.render("%s"))
        return stmt

    @overload
    def with_params(self, query: Query, prepare: Literal[False]) -> tuple[SimpleStatement, tuple]: ...

    @overload
    def with_params(self, query: Query, prepare: Literal[True]) -> tuple[PreparedStatement, tuple]: ...

    @overload
    def with_params(
        self, query: Query, prepare: bool = False
    ) -> tuple[PreparedStatement | SimpleStatement, tuple]: ...

    def with_params(
        self, query: Query, prepare: bool = False
    ) -> tuple[PreparedStatement | SimpleStatement, tuple]:
        """Generate Cassandra statement and its parameters from Query.

        Parameters
        ----------
        query : `Query`
            Query to convert to Cassandra statement.
        prepare : `bool`, optional
            if `True` then generate prepared statement (and only if
            ``query.can_prepare`` is True).

        Returns
        -------
        statement : `PreparedStatement` or `SimpleStatement`
            Statement to execute.
        parameters : `tuple`
            Parameters for this statement.
        """
        stmt = self(query, prepare)
        return stmt, query.parameters


def raw_data_factory(colnames: list[str], rows: list[tuple]) -> ApdbCassandraTableData:
    """Make 2-element tuple containing unmodified data: list of column names
    and list of rows.

    Parameters
    ----------
    colnames : `list` [ `str` ]
        Names of the columns.
    rows : `list` of `tuple`
        Result rows.

    Returns
    -------
    data : `ApdbCassandraTableData`
        Input data wrapped into ApdbCassandraTableData.

    Notes
    -----
    When using this method as row factory for Cassandra, the resulting
    object should be accessed in a non-standard way using
    `ResultSet._current_rows` attribute.
    """
    return ApdbCassandraTableData(colnames, rows)


def execute_concurrent(
    session: Session,
    statements: list[tuple],
    *,
    execution_profile: object = EXEC_PROFILE_DEFAULT,
    concurrency: int = 100,
) -> None:
    """Wrapp call to `cassandra.concurrent.execute_concurrent` to avoid
    importing cassandra in other modules.
    """
    cassandra.concurrent.execute_concurrent(
        session,
        statements,
        concurrency=concurrency,
        execution_profile=execution_profile,
    )


def select_concurrent(
    session: Session, statements: list[tuple], execution_profile: str, concurrency: int
) -> pandas.DataFrame | ApdbCassandraTableData | list:
    """Execute bunch of queries concurrently and merge their results into
    a single result.

    Parameters
    ----------
    statements : `list` [ `tuple` ]
        List of statements and their parameters, passed directly to
        ``execute_concurrent()``.
    execution_profile : `str`
        Execution profile name.

    Returns
    -------
    result
        Combined result of multiple statements, type of the result depends on
        specific row factory defined in execution profile. If row factory is
        `pandas_dataframe_factory` then pandas DataFrame is created from a
        combined result. If row factory is `raw_data_factory` then
        `ApdbCassandraTableData` is built from all records. Otherwise a list of
        rows is returned, type of each row is determined by the row factory.

    Notes
    -----
    This method can raise any exception that is raised by one of the provided
    statements.
    """
    results = cassandra.concurrent.execute_concurrent(
        session,
        statements,
        results_generator=True,
        raise_on_first_error=False,
        concurrency=concurrency,
        execution_profile=execution_profile,
    )

    ep = session.get_execution_profile(execution_profile)
    if ep.row_factory is raw_data_factory:
        # Collect rows into a single list and build Dataframe out of that
        _LOG.debug("making raw data out of rows/columns")
        table_data: ApdbCassandraTableData | None = None
        for success, result in results:
            if success:
                data = result._current_rows
                assert isinstance(data, ApdbCassandraTableData)
                if table_data is None:
                    table_data = data
                else:
                    table_data.append(data)
            else:
                _LOG.error("error returned by query: %s", result)
                raise result
        if table_data is None:
            table_data = ApdbCassandraTableData([], [])
        return table_data

    else:
        # Just concatenate all rows into a single collection.
        rows = []
        for success, result in results:
            if success:
                rows.extend(result)
            else:
                _LOG.error("error returned by query: %s", result)
                raise result
        _LOG.debug("number of rows: %s", len(rows))
        return rows


def literal(v: Any) -> Any:
    """Transform object into a value for the query."""
    # Most of the values are Python floats, for a single value math.isfinite is
    # much faster than numpy.
    if type(v) is float:
        return v if math.isfinite(v) else None
    if v is None or v is pandas.NA:
        v = None
    elif isinstance(v, datetime):
        v = int((v - datetime(1970, 1, 1)) / timedelta(seconds=1) * 1000)
    elif isinstance(v, bytes | str | UUID | int):
        pass
    elif isinstance(v, np.bool_):
        v = bool(v)
    else:
        try:
            if not np.isfinite(v):
                v = None
        except TypeError:
            pass
    return v


def quote_id(columnName: str) -> str:
    """Smart quoting for column names. Lower-case names are not quoted."""
    if not columnName.islower():
        columnName = '"' + columnName + '"'
    return columnName
