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

"""Module defining Apdb class and related methods."""

from __future__ import annotations

__all__ = ["ApdbSql"]

import datetime
import json
import logging
import urllib.parse
import uuid
import warnings
from collections import Counter
from collections.abc import Iterable, Mapping, MutableMapping
from contextlib import closing
from operator import attrgetter
from typing import TYPE_CHECKING, Any, cast

import astropy.time
import numpy as np
import pandas
import sqlalchemy
import sqlalchemy.dialects.postgresql
import sqlalchemy.dialects.sqlite
from sqlalchemy import func, sql
from sqlalchemy.pool import NullPool

from lsst.sphgeom import HtmPixelization, LonLat, Region, UnitVector3d
from lsst.utils.db_auth import DbAuth, DbAuthNotFoundError
from lsst.utils.iteration import chunk_iterable

from ..apdb import Apdb
from ..apdbConfigFreezer import ApdbConfigFreezer
from ..apdbReplica import ReplicaChunk
from ..apdbSchema import ApdbSchema, ApdbTables
from ..apdbUpdateRecord import (
    ApdbCloseDiaObjectValidityRecord,
    ApdbReassignDiaSourceToDiaObjectRecord,
    ApdbUpdateNDiaSourcesRecord,
    ApdbUpdateRecord,
    ApdbWithdrawDiaForcedSourceRecord,
    ApdbWithdrawDiaSourceRecord,
)
from ..config import ApdbConfig
from ..monitor import MonAgent
from ..recordIds import DiaForcedSourceId, DiaObjectId, DiaSourceId
from ..schema_model import Table
from ..timer import Timer
from ..versionTuple import IncompatibleVersionError, VersionTuple
from .apdbMetadataSql import ApdbMetadataSql
from .apdbSqlAdmin import ApdbSqlAdmin
from .apdbSqlReplica import ApdbSqlReplica, ApdbSqlTableData
from .apdbSqlSchema import ApdbSqlSchema, ExtraTables
from .config import ApdbSqlConfig

if TYPE_CHECKING:
    import sqlite3

    from ..apdbMetadata import ApdbMetadata
    from ..apdbUpdateRecord import ApdbUpdateRecord

_LOG = logging.getLogger(__name__)

_MON = MonAgent(__name__)

VERSION = VersionTuple(1, 2, 1)
"""Version for the code controlling non-replication tables. This needs to be
updated following compatibility rules when schema produced by this code
changes.
"""


def _coerce_uint64(df: pandas.DataFrame) -> pandas.DataFrame:
    """Change the type of uint64 columns to int64, and return copy of data
    frame.
    """
    names = [c[0] for c in df.dtypes.items() if c[1] == np.uint64]
    return df.astype(dict.fromkeys(names, np.int64))


def _make_midpointMjdTai_start(visit_time: astropy.time.Time, months: int) -> float:
    """Calculate starting point for time-based source search.

    Parameters
    ----------
    visit_time : `astropy.time.Time`
        Time of current visit.
    months : `int`
        Number of months in the sources history.

    Returns
    -------
    time : `float`
        A ``midpointMjdTai`` starting point, MJD time.
    """
    # TODO: Use of MJD must be consistent with the code in ap_association
    # (see DM-31996)
    return float(visit_time.tai.mjd) - months * 30


def _onSqlite3Connect(
    dbapiConnection: sqlite3.Connection, connectionRecord: sqlalchemy.pool._ConnectionRecord
) -> None:
    # Enable foreign keys
    with closing(dbapiConnection.cursor()) as cursor:
        cursor.execute("PRAGMA foreign_keys=ON;")


class ApdbSql(Apdb):
    """Implementation of APDB interface based on SQL database.

    The implementation is configured via standard ``pex_config`` mechanism
    using `ApdbSqlConfig` configuration class. For an example of different
    configurations check ``config/`` folder.

    Parameters
    ----------
    config : `ApdbSqlConfig`
        Configuration object.
    """

    metadataSchemaVersionKey = "version:schema"
    """Name of the metadata key to store schema version number."""

    metadataCodeVersionKey = "version:ApdbSql"
    """Name of the metadata key to store code version number."""

    metadataReplicaVersionKey = "version:ApdbSqlReplica"
    """Name of the metadata key to store replica code version number."""

    metadataConfigKey = "config:apdb-sql.json"
    """Name of the metadata key to store code version number."""

    metadataDedupKey = "status:deduplication.json"
    """Name of the metadata key to store code version number."""

    _frozen_parameters = (
        "enable_replica",
        "dia_object_index",
        "pixelization.htm_level",
        "pixelization.htm_index_column",
        "ra_dec_columns",
    )
    """Names of the config parameters to be frozen in metadata table."""

    def __init__(self, config: ApdbSqlConfig):
        self._engine = self._makeEngine(config, create=False)

        sa_metadata = sqlalchemy.MetaData(schema=config.namespace)
        meta_table_name = ApdbTables.metadata.table_name(prefix=config.prefix)
        meta_table = sqlalchemy.schema.Table(meta_table_name, sa_metadata, autoload_with=self._engine)
        self._metadata = ApdbMetadataSql(self._engine, meta_table)

        # Get tables schemas.
        self._table_schema = ApdbSchema(config.schema_file, config.ss_schema_file)

        # Check that versions are compatible, must be the first thing before
        # reading frozen config.
        self._db_schema_version, self._db_replica_version = self._versionCheck(
            self._metadata, self._table_schema.schemaVersion()
        )

        # Read frozen config from metadata.
        config_json = self._metadata.get(self.metadataConfigKey)
        if config_json is not None:
            # Update config from metadata.
            freezer = ApdbConfigFreezer[ApdbSqlConfig](self._frozen_parameters)
            self.config = freezer.update(config, config_json)
        else:
            self.config = config

        self._schema = ApdbSqlSchema(
            table_schema=self._table_schema,
            engine=self._engine,
            dia_object_index=self.config.dia_object_index,
            prefix=self.config.prefix,
            namespace=self.config.namespace,
            htm_index_column=self.config.pixelization.htm_index_column,
            enable_replica=self.config.enable_replica,
        )

        self.pixelator = HtmPixelization(self.config.pixelization.htm_level)

        if _LOG.isEnabledFor(logging.DEBUG):
            _LOG.debug("ApdbSql Configuration: %s", self.config.model_dump())

    def close(self) -> None:
        # docstring is inherited from a base class
        self._engine.dispose()

    def _timer(self, name: str, *, tags: Mapping[str, str | int] | None = None) -> Timer:
        """Create `Timer` instance given its name."""
        return Timer(name, _MON, tags=tags)

    @classmethod
    def _makeEngine(cls, config: ApdbSqlConfig, *, create: bool) -> sqlalchemy.engine.Engine:
        """Make SQLALchemy engine based on configured parameters.

        Parameters
        ----------
        config : `ApdbSqlConfig`
            Configuration object.
        create : `bool`
            Whether to try to create new database file, only relevant for
            SQLite backend which always creates new files by default.
        """
        # engine is reused between multiple processes, make sure that we don't
        # share connections by disabling pool (by using NullPool class)
        kw: MutableMapping[str, Any] = dict(config.connection_config.extra_parameters)
        conn_args: dict[str, Any] = {}
        if not config.connection_config.connection_pool:
            kw.update(poolclass=NullPool)
        if config.connection_config.isolation_level is not None:
            kw.update(isolation_level=config.connection_config.isolation_level)
        elif config.db_url.startswith("sqlite"):
            # Use READ_UNCOMMITTED as default value for sqlite.
            kw.update(isolation_level="READ_UNCOMMITTED")
        if config.connection_config.connection_timeout is not None:
            if config.db_url.startswith("sqlite"):
                conn_args.update(timeout=config.connection_config.connection_timeout)
            elif config.db_url.startswith(("postgresql", "mysql")):
                conn_args.update(connect_timeout=int(config.connection_config.connection_timeout))
        kw.update(connect_args=conn_args)
        engine = sqlalchemy.create_engine(cls._connection_url(config.db_url, create=create), **kw)

        if engine.dialect.name == "sqlite":
            # Need to enable foreign keys on every new connection.
            sqlalchemy.event.listen(engine, "connect", _onSqlite3Connect)

        return engine

    @classmethod
    def _connection_url(cls, config_url: str, *, create: bool) -> sqlalchemy.engine.URL | str:
        """Generate a complete URL for database with proper credentials.

        Parameters
        ----------
        config_url : `str`
            Database URL as specified in configuration.
        create : `bool`
            Whether to try to create new database file, only relevant for
            SQLite backend which always creates new files by default.

        Returns
        -------
        connection_url : `sqlalchemy.engine.URL` or `str`
            Connection URL including credentials.
        """
        # Allow 3rd party authentication mechanisms by assuming connection
        # string is correct when we can not recognize (dialect, host, database)
        # matching keys.
        components = urllib.parse.urlparse(config_url)
        if all((components.scheme is not None, components.hostname is not None, components.path is not None)):
            try:
                db_auth = DbAuth()
                config_url = db_auth.getUrl(config_url)
            except DbAuthNotFoundError:
                # Credentials file doesn't exist or no matching credentials,
                # use default auth.
                pass

        # SQLite has a nasty habit creating empty databases when they do not
        # exist, tell it not to do that unless we do need to create it.
        if not create:
            config_url = cls._update_sqlite_url(config_url)

        return config_url

    @classmethod
    def _update_sqlite_url(cls, url_string: str) -> str:
        """If URL refers to sqlite dialect, update it so that the backend does
        not try to create database file if it does not exist already.

        Parameters
        ----------
        url_string : `str`
            Connection string.

        Returns
        -------
        url_string : `str`
            Possibly updated connection string.
        """
        try:
            url = sqlalchemy.make_url(url_string)
        except sqlalchemy.exc.SQLAlchemyError:
            # If parsing fails it means some special format, likely not
            # sqlite so we just return it unchanged.
            return url_string

        if url.get_backend_name() == "sqlite":
            # Massage url so that database name starts with "file:" and
            # option string has "mode=rw&uri=true". Database name
            # should look like a path (:memory: is not supported by
            # Apdb, but someone could still try to use it).
            database = url.database
            if database and not database.startswith((":", "file:")):
                query = dict(url.query, mode="rw", uri="true")
                # If ``database`` is an absolute path then original URL should
                # include four slashes after "sqlite:". Humans are bad at
                # counting things beyond four and sometimes an extra slash gets
                # added unintentionally, which causes sqlite to treat initial
                # element as "authority" and to complain. Strip extra slashes
                # at the start of the path to avoid that (DM-46077).
                if database.startswith("//"):
                    warnings.warn(
                        f"Database URL contains extra leading slashes which will be removed: {url}",
                        stacklevel=3,
                    )
                    database = "/" + database.lstrip("/")
                url = url.set(database=f"file:{database}", query=query)
                url_string = url.render_as_string()

        return url_string

    @classmethod
    def _versionCheck(
        cls, metadata: ApdbMetadataSql, schema_version: VersionTuple
    ) -> tuple[VersionTuple, VersionTuple | None]:
        """Check schema version compatibility and return the database schema
        version abd database replica versiob
        """

        def _get_version(key: str) -> VersionTuple:
            """Retrieve version number from given metadata key."""
            version_str = metadata.get(key)
            if version_str is None:
                # Should not happen with existing metadata table.
                raise RuntimeError(f"Version key {key!r} does not exist in metadata table.")
            return VersionTuple.fromString(version_str)

        db_schema_version = _get_version(cls.metadataSchemaVersionKey)
        db_code_version = _get_version(cls.metadataCodeVersionKey)

        # For now there is no way to make read-only APDB instances, assume that
        # any access can do updates.
        if not schema_version.checkCompatibility(db_schema_version):
            raise IncompatibleVersionError(
                f"Configured schema version {schema_version} "
                f"is not compatible with database version {db_schema_version}"
            )
        if not cls.apdbImplementationVersion().checkCompatibility(db_code_version):
            raise IncompatibleVersionError(
                f"Current code version {cls.apdbImplementationVersion()} "
                f"is not compatible with database version {db_code_version}"
            )

        # Check replica code version only if replica is enabled. Sort of
        # chicken and egg problem - `enable_replica` is a part of frozen
        # configuration, but we cannot read frozen configuration until we
        # validate versions. Assume that if the replica version is present
        # then replication is enabled.
        db_replica_version: VersionTuple | None = None
        if metadata.get(cls.metadataReplicaVersionKey) is not None:
            db_replica_version = _get_version(cls.metadataReplicaVersionKey)
            code_replica_version = ApdbSqlReplica.apdbReplicaImplementationVersion()
            if not code_replica_version.checkCompatibility(db_replica_version):
                raise IncompatibleVersionError(
                    f"Current replication code version {code_replica_version} "
                    f"is not compatible with database version {db_replica_version}"
                )

        return db_schema_version, db_replica_version

    @classmethod
    def apdbImplementationVersion(cls) -> VersionTuple:
        """Return version number for current APDB implementation.

        Returns
        -------
        version : `VersionTuple`
            Version of the code defined in implementation class.
        """
        return VERSION

    @classmethod
    def init_database(
        cls,
        db_url: str,
        *,
        schema_file: str | None = None,
        ss_schema_file: str | None = None,
        read_sources_months: int | None = None,
        read_forced_sources_months: int | None = None,
        enable_replica: bool = False,
        connection_timeout: int | None = None,
        dia_object_index: str | None = None,
        htm_level: int | None = None,
        htm_index_column: str | None = None,
        ra_dec_columns: tuple[str, str] | None = None,
        prefix: str | None = None,
        namespace: str | None = None,
        drop: bool = False,
    ) -> ApdbSqlConfig:
        """Initialize new APDB instance and make configuration object for it.

        Parameters
        ----------
        db_url : `str`
            SQLAlchemy database URL.
        schema_file : `str`, optional
            Location of (YAML) configuration file with APDB schema. If not
            specified then default location will be used.
        ss_schema_file : `str`, optional
            Location of (YAML) configuration file with SSO schema. If not
            specified then default location will be used.
        read_sources_months : `int`, optional
            Number of months of history to read from DiaSource.
        read_forced_sources_months : `int`, optional
            Number of months of history to read from DiaForcedSource.
        enable_replica : `bool`, optional
            If True, make additional tables used for replication to PPDB.
        connection_timeout : `int`, optional
            Database connection timeout in seconds.
        dia_object_index : `str`, optional
            Indexing mode for DiaObject table.
        htm_level : `int`, optional
            HTM indexing level.
        htm_index_column : `str`, optional
            Name of a HTM index column for DiaObject and DiaSource tables.
        ra_dec_columns : `tuple` [`str`, `str`], optional
            Names of ra/dec columns in DiaObject table.
        prefix : `str`, optional
            Optional prefix for all table names.
        namespace : `str`, optional
            Name of the database schema for all APDB tables. If not specified
            then default schema is used.
        drop : `bool`, optional
            If `True` then drop existing tables before re-creating the schema.

        Returns
        -------
        config : `ApdbSqlConfig`
            Resulting configuration object for a created APDB instance.
        """
        config = ApdbSqlConfig(db_url=db_url, enable_replica=enable_replica)
        if schema_file is not None:
            config.schema_file = schema_file
        if ss_schema_file is not None:
            config.ss_schema_file = ss_schema_file
        if read_sources_months is not None:
            config.read_sources_months = read_sources_months
        if read_forced_sources_months is not None:
            config.read_forced_sources_months = read_forced_sources_months
        if connection_timeout is not None:
            config.connection_config.connection_timeout = connection_timeout
        if dia_object_index is not None:
            config.dia_object_index = dia_object_index
        if htm_level is not None:
            config.pixelization.htm_level = htm_level
        if htm_index_column is not None:
            config.pixelization.htm_index_column = htm_index_column
        if ra_dec_columns is not None:
            config.ra_dec_columns = ra_dec_columns
        if prefix is not None:
            config.prefix = prefix
        if namespace is not None:
            config.namespace = namespace

        cls._makeSchema(config, drop=drop)

        # SQLite has a nasty habit of creating empty database by default,
        # update URL in config file to disable that behavior.
        config.db_url = cls._update_sqlite_url(config.db_url)

        return config

    def get_replica(self) -> ApdbSqlReplica:
        """Return `ApdbReplica` instance for this database."""
        return ApdbSqlReplica(self._schema, self._engine, self._db_schema_version)

    def tableRowCount(self) -> dict[str, int]:
        """Return dictionary with the table names and row counts.

        Used by ``ap_proto`` to keep track of the size of the database tables.
        Depending on database technology this could be expensive operation.

        Returns
        -------
        row_counts : `dict`
            Dict where key is a table name and value is a row count.
        """
        res = {}
        tables = [ApdbTables.DiaObject, ApdbTables.DiaSource, ApdbTables.DiaForcedSource]
        if self.config.dia_object_index == "last_object_table":
            tables.append(ApdbTables.DiaObjectLast)
        with self._engine.begin() as conn:
            for table in tables:
                sa_table = self._schema.get_table(table)
                stmt = sql.select(func.count()).select_from(sa_table)
                count: int = conn.execute(stmt).scalar_one()
                res[table.name] = count

        return res

    def getConfig(self) -> ApdbSqlConfig:
        # docstring is inherited from a base class
        return self.config

    def tableDef(self, table: ApdbTables) -> Table | None:
        # docstring is inherited from a base class
        return self._schema.tableSchemas.get(table)

    @classmethod
    def _makeSchema(cls, config: ApdbConfig, drop: bool = False) -> None:
        # docstring is inherited from a base class

        if not isinstance(config, ApdbSqlConfig):
            raise TypeError(f"Unexpected type of configuration object: {type(config)}")

        engine = cls._makeEngine(config, create=True)

        table_schema = ApdbSchema(config.schema_file, config.ss_schema_file)

        # Ask schema class to create all tables.
        schema = ApdbSqlSchema(
            table_schema=table_schema,
            engine=engine,
            dia_object_index=config.dia_object_index,
            prefix=config.prefix,
            namespace=config.namespace,
            htm_index_column=config.pixelization.htm_index_column,
            enable_replica=config.enable_replica,
        )
        schema.makeSchema(drop=drop)

        # Need metadata table to store few items in it.
        meta_table = schema.get_table(ApdbTables.metadata)
        apdb_meta = ApdbMetadataSql(engine, meta_table)

        # Fill version numbers, overwrite if they are already there.
        apdb_meta.set(cls.metadataSchemaVersionKey, str(table_schema.schemaVersion()), force=True)
        apdb_meta.set(cls.metadataCodeVersionKey, str(cls.apdbImplementationVersion()), force=True)
        if config.enable_replica:
            # Only store replica code version if replica is enabled.
            apdb_meta.set(
                cls.metadataReplicaVersionKey,
                str(ApdbSqlReplica.apdbReplicaImplementationVersion()),
                force=True,
            )

        # Store frozen part of a configuration in metadata.
        freezer = ApdbConfigFreezer[ApdbSqlConfig](cls._frozen_parameters)
        apdb_meta.set(cls.metadataConfigKey, freezer.to_json(config), force=True)

        engine.dispose()

    def getDiaObjects(self, region: Region) -> pandas.DataFrame:
        # docstring is inherited from a base class

        # decide what columns we need
        if self.config.dia_object_index == "last_object_table":
            table_enum = ApdbTables.DiaObjectLast
        else:
            table_enum = ApdbTables.DiaObject
        table = self._schema.get_table(table_enum)
        if not self.config.dia_object_columns:
            columns = self._schema.get_apdb_columns(table_enum)
        else:
            columns = [table.c[col] for col in self.config.dia_object_columns]
        query = sql.select(*columns)

        # build selection
        query = query.where(self._filterRegion(table, region))

        validity_end_column = self._timestamp_column_name("validityEnd")

        # select latest version of objects
        if self.config.dia_object_index != "last_object_table":
            query = query.where(table.columns[validity_end_column] == None)  # noqa: E711

        # _LOG.debug("query: %s", query)

        # execute select
        with self._timer("select_time", tags={"table": "DiaObject"}) as timer:
            with self._engine.begin() as conn:
                result = conn.execute(query)
                column_defs = self._table_schema.tableSchemas[table_enum].columns
                table_data = ApdbSqlTableData(result, column_defs)
                objects = table_data.to_pandas()
            timer.add_values(row_count=len(objects))
        _LOG.debug("found %s DiaObjects", len(objects))
        return self._fix_result_timestamps(objects)

    def getDiaSources(
        self,
        region: Region,
        object_ids: Iterable[int] | None,
        visit_time: astropy.time.Time,
        start_time: astropy.time.Time | None = None,
    ) -> pandas.DataFrame | None:
        # docstring is inherited from a base class
        if start_time is None and self.config.read_sources_months == 0:
            _LOG.debug("Skip DiaSources fetching")
            return None

        if start_time is None:
            start_time_mjdTai = _make_midpointMjdTai_start(visit_time, self.config.read_sources_months)
        else:
            start_time_mjdTai = float(start_time.tai.mjd)
        _LOG.debug("start_time_mjdTai = %.6f", start_time_mjdTai)

        if object_ids is None:
            # region-based select
            return self._getDiaSourcesInRegion(region, start_time_mjdTai)
        else:
            return self._getDiaSourcesByIDs(list(object_ids), start_time_mjdTai)

    def getDiaForcedSources(
        self,
        region: Region,
        object_ids: Iterable[int] | None,
        visit_time: astropy.time.Time,
        start_time: astropy.time.Time | None = None,
    ) -> pandas.DataFrame | None:
        # docstring is inherited from a base class
        if start_time is None and self.config.read_forced_sources_months == 0:
            _LOG.debug("Skip DiaForceSources fetching")
            return None

        if object_ids is None:
            # This implementation does not support region-based selection. In
            # the past DiaForcedSource schema did not have ra/dec columns (it
            # had x/y columns). ra/dec were added at some point, so we could
            # add pixelOd column to this table if/when needed.
            raise NotImplementedError("Region-based selection is not supported")

        # TODO: DateTime.MJD must be consistent with code in ap_association,
        # alternatively we can fill midpointMjdTai ourselves in store()
        if start_time is None:
            start_time_mjdTai = _make_midpointMjdTai_start(visit_time, self.config.read_forced_sources_months)
        else:
            start_time_mjdTai = float(start_time.tai.mjd)
        _LOG.debug("start_time_mjdTai = %.6f", start_time_mjdTai)

        with self._timer("select_time", tags={"table": "DiaForcedSource"}) as timer:
            sources = self._getSourcesByIDs(ApdbTables.DiaForcedSource, list(object_ids), start_time_mjdTai)
            timer.add_values(row_count=len(sources))

        _LOG.debug("found %s DiaForcedSources", len(sources))
        return sources

    def getDiaObjectsForDedup(self, since: astropy.time.Time | None = None) -> pandas.DataFrame:
        # docstring is inherited from a base class

        if since is None:
            # Read last deduplication time from metadata.
            dedup_str = self._metadata.get(self.metadataDedupKey)
            if dedup_str is not None:
                dedup_state = json.loads(dedup_str)
                dedup_time_str = dedup_state["dedup_time_iso_tai"]
                since = astropy.time.Time(dedup_time_str, format="iso", scale="tai")

        validity_start_column = self._timestamp_column_name("validityStart")

        # decide what columns we need
        if self.config.dia_object_index == "last_object_table":
            table_enum = ApdbTables.DiaObjectLast
        else:
            table_enum = ApdbTables.DiaObject
        table = self._schema.get_table(table_enum)

        if not self.config.dia_object_columns_for_dedup:
            columns = self._schema.get_apdb_columns(table_enum)
        else:
            column_names = list(self.config.dia_object_columns_for_dedup)
            if validity_start_column not in column_names:
                column_names.insert(0, validity_start_column)
            if "diaObjectId" not in column_names:
                column_names.insert(0, "diaObjectId")
            columns = [table.columns[col] for col in column_names]

        query = sql.select(*columns)

        # build selection
        if since is not None:
            timestamp = self._timestamp_column_value(since)
            query = query.where(table.columns[validity_start_column] >= timestamp)

        # execute select
        with self._timer("select_time", tags={"table": "DiaObject"}) as timer:
            with self._engine.begin() as conn:
                result = conn.execute(query)
                column_defs = self._table_schema.tableSchemas[table_enum].columns
                table_data = ApdbSqlTableData(result, column_defs)
                objects = table_data.to_pandas()
            timer.add_values(row_count=len(objects))
        _LOG.debug("found %s DiaObjects", len(objects))
        return self._fix_result_timestamps(objects)

    def getDiaSourcesForDiaObjects(
        self, objects: list[DiaObjectId], start_time: astropy.time.Time, max_dist_arcsec: float = 1.0
    ) -> pandas.DataFrame:
        # docstring is inherited from a base class
        object_ids = {object_id.diaObjectId for object_id in objects}
        return self._getDiaSourcesByIDs(list(object_ids), float(start_time.tai.mjd))

    def containsVisitDetector(
        self,
        visit: int,
        detector: int,
        region: Region | None = None,
        visit_time: astropy.time.Time | None = None,
    ) -> bool:
        # docstring is inherited from a base class
        src_table: sqlalchemy.schema.Table = self._schema.get_table(ApdbTables.DiaSource)
        frcsrc_table: sqlalchemy.schema.Table = self._schema.get_table(ApdbTables.DiaForcedSource)
        # Query should load only one leaf page of the index
        query1 = sql.select(src_table.c.visit).filter_by(visit=visit, detector=detector).limit(1)

        with self._engine.begin() as conn:
            result = conn.execute(query1).scalar_one_or_none()
            if result is not None:
                return True
            else:
                # Backup query if an image was processed but had no diaSources
                query2 = sql.select(frcsrc_table.c.visit).filter_by(visit=visit, detector=detector).limit(1)
                result = conn.execute(query2).scalar_one_or_none()
                return result is not None

    def store(
        self,
        visit_time: astropy.time.Time,
        objects: pandas.DataFrame,
        sources: pandas.DataFrame | None = None,
        forced_sources: pandas.DataFrame | None = None,
    ) -> None:
        # docstring is inherited from a base class
        objects = self._fix_input_timestamps(objects)
        if sources is not None:
            sources = self._fix_input_timestamps(sources)
        if forced_sources is not None:
            forced_sources = self._fix_input_timestamps(forced_sources)

        # We want to run all inserts in one transaction.
        with self._engine.begin() as connection:
            replica_chunk: ReplicaChunk | None = None
            if self._schema.replication_enabled:
                replica_chunk = ReplicaChunk.make_replica_chunk(visit_time, self.config.replica_chunk_seconds)
                self._storeReplicaChunk(replica_chunk, connection)

            # fill pixelId column for DiaObjects
            objects = self._add_spatial_index(objects)
            self._storeDiaObjects(objects, visit_time, replica_chunk, connection)

            if sources is not None:
                # fill pixelId column for DiaSources
                sources = self._add_spatial_index(sources)
                self._storeDiaSources(sources, replica_chunk, connection)

            if forced_sources is not None:
                self._storeDiaForcedSources(forced_sources, replica_chunk, connection)

    def reassignDiaSourcesToDiaObjects(
        self,
        idMap: Mapping[DiaSourceId, int],
        *,
        increment_nDiaSources: bool = True,
        decrement_nDiaSources: bool = True,
    ) -> None:
        # docstring is inherited from a base class

        # In ApdbSqlReplica version 1.1.0 we added a new field to
        # ApdbUpdateNDiaSourcesRecord class which makes the output of this
        # method incompatible with pre-1.1.0 database. It may be possible to
        # strip that field, but it's not worth the effort.
        if self._db_replica_version is not None and self._db_replica_version < VersionTuple(1, 1, 0):
            raise RuntimeError(
                "Database schema is not compatible with the code, "
                "please upgrade database to ApdbSqlReplica 1.1.0 or newer"
            )

        new_object_ids = set(idMap.values())
        source_ids = {source.diaSourceId for source in idMap}

        current_time = self._current_time()
        current_time_ns = int(current_time.unix_tai * 1e9)

        with self._engine.begin() as conn:
            # Make sure that all DiaSources exist.
            found_sources = self._get_diasource_data(conn, source_ids, "diaObjectId")
            if missing_ids := (source_ids - {row.diaSourceId for row in found_sources}):
                raise LookupError(f"Some source IDs are missing from DiaSource table: {missing_ids}")
            original_object_ids = {row.diaSourceId: row.diaObjectId for row in found_sources}

            # Make sure that all DiaObjects exist, we also want to know
            # nDiaSources count for current and new records because we want to
            # send updated values to replica.
            all_object_ids = new_object_ids | set(original_object_ids.values())
            validity_start_column = self._timestamp_column_name("validityStart")
            found_objects = self._get_diaobject_data(
                conn, all_object_ids, "ra", "dec", "nDiaSources", validity_start_column
            )
            if missing_ids := (new_object_ids - {row.diaObjectId for row in found_objects}):
                raise LookupError(f"Some object IDs are missing from DiaObject table: {missing_ids}")

            found_objects_by_id = {row.diaObjectId: row for row in found_objects}

            update_records: list[ApdbUpdateRecord] = []
            update_order = 0

            # Update DiaSources.
            source_table = self._schema.get_table(ApdbTables.DiaSource)
            for source, diaObjectId in idMap.items():
                update = (
                    source_table.update()
                    .where(source_table.columns["diaSourceId"] == source.diaSourceId)
                    .values(diaObjectId=diaObjectId)
                )
                conn.execute(update)

                if self._schema.replication_enabled:
                    update_records.append(
                        ApdbReassignDiaSourceToDiaObjectRecord(
                            diaSourceId=source.diaSourceId,
                            ra=source.ra,
                            dec=source.dec,
                            midpointMjdTai=source.midpointMjdTai,
                            diaObjectId=diaObjectId,
                            update_time_ns=current_time_ns,
                            update_order=update_order,
                        )
                    )
                    update_order += 1

            # DiaObject tables to update.
            object_tables = [(self._schema.get_table(ApdbTables.DiaObject), True)]
            if self.config.dia_object_index == "last_object_table":
                object_tables.append((self._schema.get_table(ApdbTables.DiaObjectLast), False))

            # Things to increment/decrement.
            increments: Counter = Counter()
            if increment_nDiaSources:
                increments.update(idMap.values())
            if decrement_nDiaSources:
                increments.subtract(original_object_ids[source_id.diaSourceId] for source_id in idMap)

            if increments:
                for table, constraint_validity_end in object_tables:
                    for diaObjectId, increment in increments.items():
                        update = (
                            table.update()
                            .where(table.columns["diaObjectId"] == diaObjectId)
                            .values(nDiaSources=table.columns["nDiaSources"] + increment)
                        )
                        if constraint_validity_end:
                            validity_end_column = self._timestamp_column_name("validityEnd")
                            update = update.where(table.columns[validity_end_column].is_(None))
                        conn.execute(update)

                # Also send updated values to replica.
                if self._schema.replication_enabled:
                    get_validity_start = attrgetter(validity_start_column)
                    for diaObjectId, increment in increments.items():
                        dia_object = found_objects_by_id[diaObjectId]
                        # Replication uses MJD timestamps but this code still
                        # supports datetime timestamps, need to convert.
                        # Datetime support will be dropped at some point, no
                        # need to make it look nice.
                        if self.schema.has_mjd_timestamps:
                            validity_start = cast(float, get_validity_start(dia_object))
                        else:
                            dt = get_validity_start(dia_object)
                            validity_start = float(astropy.time.Time(dt, format="datetime", scale="tai").mjd)

                        update_records.append(
                            ApdbUpdateNDiaSourcesRecord(
                                diaObjectId=diaObjectId,
                                validityStartMjdTai=validity_start,
                                ra=dia_object.ra,
                                dec=dia_object.dec,
                                nDiaSources=dia_object.nDiaSources + increment,
                                update_time_ns=current_time_ns,
                                update_order=update_order,
                            )
                        )
                        update_order += 1

            if update_records:
                replica_chunk = ReplicaChunk.make_replica_chunk(
                    current_time, self.config.replica_chunk_seconds
                )
                self._storeUpdateRecords(update_records, replica_chunk, connection=conn, store_chunk=True)

    def setValidityEnd(
        self, objects: list[DiaObjectId], validityEnd: astropy.time.Time, raise_on_missing_id: bool = False
    ) -> int:
        # docstring is inherited from a base class

        with self._engine.begin() as conn:
            return self._setValidityEnd(conn, objects, validityEnd, raise_on_missing_id=raise_on_missing_id)

    def _setValidityEnd(
        self,
        conn: sqlalchemy.Connection,
        objects: list[DiaObjectId],
        validityEnd: astropy.time.Time,
        raise_on_missing_id: bool = False,
    ) -> int:
        # docstring is inherited from a base class
        if not objects:
            return 0

        # In ApdbSqlReplica version 1.1.0 we added a new field to
        # ApdbCloseDiaObjectValidityRecord class which makes the output of this
        # method incompatible with pre-1.1.0 database. It may be possible to
        # strip that field, but it's not worth the effort.
        if self._db_replica_version is not None and self._db_replica_version < VersionTuple(1, 1, 0):
            raise RuntimeError(
                "Database schema is not compatible with the code, "
                "please upgrade database to ApdbSqlReplica 1.1.0 or newer"
            )

        requested_ids = {obj.diaObjectId for obj in objects}

        validity_start_column = self._timestamp_column_name("validityStart")
        validity_end_column = self._timestamp_column_name("validityEnd")
        validityEnd_value = self._timestamp_column_value(validityEnd)

        # Find all matching DiaObjects with validityEnd = NULL.
        table = self._schema.get_table(ApdbTables.DiaObject)
        query = sql.select(table.columns["diaObjectId"], table.columns[validity_start_column]).where(
            sqlalchemy.and_(
                table.columns["diaObjectId"].in_(sorted(requested_ids)),
                table.columns[validity_end_column].is_(None),
            )
        )

        found_objects = list(conn.execute(query))
        found_ids = {row[0] for row in found_objects}

        # Check that we found all that is requested.
        if raise_on_missing_id:
            if missing_ids := (requested_ids - found_ids):
                raise LookupError(f"Some object IDs are missing from DiaObject table: {missing_ids}")

        # Filter existing records.
        if len(objects) != len(found_ids):
            objects = [obj for obj in objects if obj.diaObjectId in found_ids]

        if not objects:
            return 0

        values = {validity_end_column: validityEnd_value}
        update = (
            table.update()
            .where(
                sqlalchemy.and_(
                    table.columns["diaObjectId"].in_(sorted(found_ids)),
                    table.columns[validity_end_column].is_(None),
                )
            )
            .values(**values)
        )
        result = conn.execute(update)
        if result.rowcount != len(found_ids):
            raise RuntimeError(
                f"Unexpected mismatch in the number of records updated. Object IDs = {found_ids}"
            )

        # Also drop them from DiaObjectLast.
        if self.config.dia_object_index == "last_object_table":
            last_table = self._schema.get_table(ApdbTables.DiaObjectLast)
            delete = last_table.delete().where(last_table.columns["diaObjectId"].in_(sorted(found_ids)))
            result = conn.execute(delete)
            if result.rowcount != len(found_ids):
                raise RuntimeError(
                    f"Unexpected mismatch in the number of records deleted. Object IDs = {found_ids}"
                )

        # If replication is enabled then send all updates.
        if self._schema.replication_enabled:
            # Replication uses MJD timestamps but this code still supports
            # datetime timestamps, need to convert. Datetime support will be
            # dropped at some point, no need to make it look nice.
            id_to_validity: dict[int, float]
            if self.schema.has_mjd_timestamps:
                id_to_validity = {rec[0]: cast(float, rec[1]) for rec in found_objects}
            else:
                id_to_validity = {
                    rec[0]: float(astropy.time.Time(rec[1], format="datetime", scale="utc").tai.mjd)
                    for rec in found_objects
                }

            current_time = self._current_time()
            current_time_ns = int(current_time.unix_tai * 1e9)
            replica_chunk = ReplicaChunk.make_replica_chunk(current_time, self.config.replica_chunk_seconds)

            update_records = [
                ApdbCloseDiaObjectValidityRecord(
                    diaObjectId=obj.diaObjectId,
                    validityStartMjdTai=id_to_validity[obj.diaObjectId],
                    ra=obj.ra,
                    dec=obj.dec,
                    update_time_ns=current_time_ns,
                    update_order=index,
                    validityEndMjdTai=float(validityEnd.tai.mjd),
                    nDiaSources=None,
                )
                for index, obj in enumerate(objects)
            ]

            self._storeUpdateRecords(update_records, replica_chunk, store_chunk=True, connection=conn)

        return len(objects)

    def resetDedup(self, dedup_time: astropy.time.Time | None = None) -> None:
        # docstring is inherited from a base class

        # SQL backend does not have separate dedup tables, nothing to delete,
        # only save last dedup time in metadata.
        if dedup_time is None:
            dedup_time = self._current_time()
        data = {"dedup_time_iso_tai": dedup_time.tai.to_value("iso")}
        data_json = json.dumps(data)
        self._metadata.set(self.metadataDedupKey, data_json, force=True)

    def reassignDiaSources(self, idMap: Mapping[int, int]) -> None:
        # docstring is inherited from a base class

        timestamp: float | datetime.datetime
        now = self._current_time()
        timestamp_column = self._timestamp_column_name("ssObjectReassocTime")
        timestamp = self._timestamp_column_value(now)

        table = self._schema.get_table(ApdbTables.DiaSource)
        query = table.update().where(table.columns["diaSourceId"] == sql.bindparam("srcId"))

        with self._engine.begin() as conn:
            # Need to make sure that every ID exists in the database, but
            # executemany may not support rowcount, so iterate and check what
            # is missing.
            missing_ids: list[int] = []
            for key, value in idMap.items():
                params = {
                    "srcId": key,
                    "diaObjectId": 0,
                    "ssObjectId": value,
                    timestamp_column: timestamp,
                }
                result = conn.execute(query, params)
                if result.rowcount == 0:
                    missing_ids.append(key)
            if missing_ids:
                missing = ",".join(str(item) for item in missing_ids)
                raise ValueError(f"Following DiaSource IDs do not exist in the database: {missing}")

    def withdrawDiaSources(
        self,
        diaSourceIds: Iterable[DiaSourceId],
        *,
        timeWithdrawn: astropy.time.Time | None = None,
    ) -> None:
        # docstring is inherited from a base class

        diaSourceIds = list(diaSourceIds)
        source_ids = {source.diaSourceId for source in diaSourceIds}

        if timeWithdrawn is None:
            timeWithdrawn = self._current_time()
        time_value = self._timestamp_column_value(timeWithdrawn)
        column_name = self._timestamp_column_name("time_withdrawn")

        with self._engine.begin() as conn:
            # Make sure that all DiaSources exist.
            found_sources = self._get_diasource_data(conn, source_ids, "diaObjectId", column_name)
            if missing_ids := (source_ids - {row.diaSourceId for row in found_sources}):
                raise LookupError(f"Some source IDs are missing from DiaSource table: {missing_ids}")

            # Ignore sources already withdrawn.
            source_ids = {row.diaSourceId for row in found_sources if getattr(row, column_name) is None}
            diaSourceIds = [source for source in diaSourceIds if source.diaSourceId in source_ids]

            # Set time_withdrawn for sources.
            table = self._schema.get_table(ApdbTables.DiaSource)
            where = table.columns["diaSourceId"].in_(sorted(source_ids))
            update = table.update().where(where).values({column_name: time_value})
            conn.execute(update)

            # If replication is enabled then send all updates.
            if self._schema.replication_enabled:
                current_time = self._current_time()
                current_time_ns = int(current_time.unix_tai * 1e9)
                replica_chunk = ReplicaChunk.make_replica_chunk(
                    current_time, self.config.replica_chunk_seconds
                )

                update_records = [
                    ApdbWithdrawDiaSourceRecord(
                        diaSourceId=source.diaSourceId,
                        ra=source.ra,
                        dec=source.dec,
                        midpointMjdTai=source.midpointMjdTai,
                        update_time_ns=current_time_ns,
                        update_order=update_order,
                        timeWithdrawnMjdTai=float(timeWithdrawn.tai.mjd),
                    )
                    for update_order, source in enumerate(diaSourceIds)
                ]
                if update_records:
                    self._storeUpdateRecords(update_records, replica_chunk, store_chunk=True, connection=conn)

    def withdrawDiaForcedSources(
        self,
        diaForcedSourceIds: Iterable[DiaForcedSourceId],
        *,
        timeWithdrawn: astropy.time.Time | None = None,
    ) -> None:
        # docstring is inherited from a base class

        def _fsrc_id(fsource: Any) -> tuple[int, int, int]:
            return (fsource.diaObjectId, fsource.visit, fsource.detector)

        diaForcedSourceIds = list(diaForcedSourceIds)
        source_ids = {_fsrc_id(source) for source in diaForcedSourceIds}

        if timeWithdrawn is None:
            timeWithdrawn = self._current_time()
        time_value = self._timestamp_column_value(timeWithdrawn)
        column_name = self._timestamp_column_name("time_withdrawn")

        with self._engine.begin() as conn:
            # Make sure that all DiaForcedSources exist.
            table = self._schema.get_table(ApdbTables.DiaForcedSource)
            id_columns = [table.columns["diaObjectId"], table.columns["visit"], table.columns["detector"]]
            where = sqlalchemy.tuple_(*id_columns).in_(sorted(source_ids))
            query = sql.select(table.columns[column_name], *id_columns).where(where)
            result = list(conn.execute(query))
            if missing_ids := (source_ids - {_fsrc_id(row) for row in result}):
                raise LookupError(f"Some source IDs are missing from DiaForcedSource table: {missing_ids}")

            # Ignore sources already withdrawn.
            source_ids = {_fsrc_id(row) for row in result if getattr(row, column_name) is None}
            diaForcedSourceIds = [source for source in diaForcedSourceIds if _fsrc_id(source) in source_ids]

            where = sqlalchemy.tuple_(*id_columns).in_(sorted(source_ids))
            update = table.update().where(where).values({column_name: time_value})
            conn.execute(update)

            # If replication is enabled then send all updates.
            if self._schema.replication_enabled:
                current_time = self._current_time()
                current_time_ns = int(current_time.unix_tai * 1e9)
                replica_chunk = ReplicaChunk.make_replica_chunk(
                    current_time, self.config.replica_chunk_seconds
                )

                update_records = [
                    ApdbWithdrawDiaForcedSourceRecord(
                        diaObjectId=source.diaObjectId,
                        visit=source.visit,
                        detector=source.detector,
                        ra=source.ra,
                        dec=source.dec,
                        midpointMjdTai=source.midpointMjdTai,
                        update_time_ns=current_time_ns,
                        update_order=index,
                        timeWithdrawnMjdTai=float(timeWithdrawn.tai.mjd),
                    )
                    for index, source in enumerate(diaForcedSourceIds)
                ]

                self._storeUpdateRecords(update_records, replica_chunk, store_chunk=True, connection=conn)

    def countUnassociatedObjects(self) -> int:
        # docstring is inherited from a base class

        # Retrieve the DiaObject table.
        table: sqlalchemy.schema.Table = self._schema.get_table(ApdbTables.DiaObject)

        # Construct the sql statement.
        validity_end_column = self._timestamp_column_name("validityEnd")
        stmt = (
            sql.select(func.count())
            .select_from(table)
            .where(
                sqlalchemy.and_(
                    table.columns["nDiaSources"] == 1,
                    table.columns[validity_end_column].is_(None),
                )
            )
        )

        # Return the count.
        with self._engine.begin() as conn:
            count = conn.execute(stmt).scalar_one()

        return count

    @property
    def schema(self) -> ApdbSchema:
        # docstring is inherited from a base class
        return self._table_schema

    @property
    def metadata(self) -> ApdbMetadata:
        # docstring is inherited from a base class
        return self._metadata

    @property
    def admin(self) -> ApdbSqlAdmin:
        # docstring is inherited from a base class
        return ApdbSqlAdmin(self.pixelator)

    def _getDiaSourcesInRegion(self, region: Region, start_time_mjdTai: float) -> pandas.DataFrame:
        """Return catalog of DiaSource instances from given region.

        Parameters
        ----------
        region : `lsst.sphgeom.Region`
            Region to search for DIASources.
        start_time_mjdTai : `float`
            Lower bound of time window for the query.

        Returns
        -------
        catalog : `pandas.DataFrame`
            Catalog containing DiaSource records.
        """
        table = self._schema.get_table(ApdbTables.DiaSource)
        columns = self._schema.get_apdb_columns(ApdbTables.DiaSource)
        query = sql.select(*columns)

        # build selection
        time_filter = table.columns["midpointMjdTai"] > start_time_mjdTai
        where = sql.expression.and_(self._filterRegion(table, region), time_filter)
        query = query.where(where)

        # execute select
        with self._timer("DiaSource_select_time", tags={"table": "DiaSource"}) as timer:
            with self._engine.begin() as conn:
                result = conn.execute(query)
                column_defs = self._table_schema.tableSchemas[ApdbTables.DiaSource].columns
                table_data = ApdbSqlTableData(result, column_defs)
                sources = table_data.to_pandas()
            timer.add_values(row_counts=len(sources))
        _LOG.debug("found %s DiaSources", len(sources))
        return self._fix_result_timestamps(sources)

    def _getDiaSourcesByIDs(self, object_ids: list[int], start_time_mjdTai: float) -> pandas.DataFrame:
        """Return catalog of DiaSource instances given set of DiaObject IDs.

        Parameters
        ----------
        object_ids :
            Collection of DiaObject IDs
        start_time_mjdTai : `float`
            Lower bound of time window for the query.

        Returns
        -------
        catalog : `pandas.DataFrame`
            Catalog containing DiaSource records.
        """
        with self._timer("select_time", tags={"table": "DiaSource"}) as timer:
            sources = self._getSourcesByIDs(ApdbTables.DiaSource, object_ids, start_time_mjdTai)
            timer.add_values(row_count=len(sources))

        _LOG.debug("found %s DiaSources", len(sources))
        return sources

    def _getSourcesByIDs(
        self, table_enum: ApdbTables, object_ids: list[int], midpointMjdTai_start: float
    ) -> pandas.DataFrame:
        """Return catalog of DiaSource or DiaForcedSource instances given set
        of DiaObject IDs.

        Parameters
        ----------
        table : `sqlalchemy.schema.Table`
            Database table.
        object_ids :
            Collection of DiaObject IDs
        midpointMjdTai_start : `float`
            Earliest midpointMjdTai to retrieve.

        Returns
        -------
        catalog : `pandas.DataFrame`
            Catalog contaning DiaSource records. `None` is returned if
            ``read_sources_months`` configuration parameter is set to 0 or
            when ``object_ids`` is empty.
        """
        table = self._schema.get_table(table_enum)
        columns = self._schema.get_apdb_columns(table_enum)
        column_defs = self._table_schema.tableSchemas[table_enum].columns

        sources: pandas.DataFrame | None = None
        if len(object_ids) <= 0:
            _LOG.debug("ID list is empty, just fetch empty result")
            query = sql.select(*columns).where(sql.literal(False))
            with self._engine.begin() as conn:
                result = conn.execute(query)
                table_data = ApdbSqlTableData(result, column_defs)
                sources = table_data.to_pandas()
        else:
            data_frames: list[pandas.DataFrame] = []
            for ids in chunk_iterable(sorted(object_ids), 1000):
                query = sql.select(*columns)

                # Some types like np.int64 can cause issues with
                # sqlalchemy, convert them to int.
                int_ids = [int(oid) for oid in ids]

                # select by object id
                query = query.where(
                    sql.expression.and_(
                        table.columns["diaObjectId"].in_(int_ids),
                        table.columns["midpointMjdTai"] >= midpointMjdTai_start,
                    )
                )

                # execute select
                with self._engine.begin() as conn:
                    result = conn.execute(query)
                    table_data = ApdbSqlTableData(result, column_defs)
                    data_frames.append(table_data.to_pandas())

            if len(data_frames) == 1:
                sources = data_frames[0]
            else:
                sources = pandas.concat(data_frames)
        assert sources is not None, "Catalog cannot be None"
        return self._fix_result_timestamps(sources)

    def _storeReplicaChunk(
        self,
        replica_chunk: ReplicaChunk,
        connection: sqlalchemy.engine.Connection,
    ) -> None:
        # `visit_time.datetime` returns naive datetime, even though all astropy
        # times are in UTC. Add UTC timezone to timestamp so that database
        # can store a correct value.
        dt = datetime.datetime.fromtimestamp(replica_chunk.last_update_time.unix_tai, tz=datetime.UTC)

        table = self._schema.get_table(ExtraTables.ApdbReplicaChunks)

        # We need UPSERT which is dialect-specific construct
        values = {"last_update_time": dt, "unique_id": replica_chunk.unique_id}
        row = {"apdb_replica_chunk": replica_chunk.id} | values
        if connection.dialect.name == "sqlite":
            insert_sqlite = sqlalchemy.dialects.sqlite.insert(table)
            insert_sqlite = insert_sqlite.on_conflict_do_update(index_elements=table.primary_key, set_=values)
            connection.execute(insert_sqlite, row)
        elif connection.dialect.name == "postgresql":
            insert_pg = sqlalchemy.dialects.postgresql.dml.insert(table)
            insert_pg = insert_pg.on_conflict_do_update(constraint=table.primary_key, set_=values)
            connection.execute(insert_pg, row)
        else:
            raise TypeError(f"Unsupported dialect {connection.dialect.name} for upsert.")

    def _storeDiaObjects(
        self,
        objs: pandas.DataFrame,
        visit_time: astropy.time.Time,
        replica_chunk: ReplicaChunk | None,
        connection: sqlalchemy.engine.Connection,
    ) -> None:
        """Store catalog of DiaObjects from current visit.

        Parameters
        ----------
        objs : `pandas.DataFrame`
            Catalog with DiaObject records.
        visit_time : `astropy.time.Time`
            Time of the visit.
        replica_chunk : `ReplicaChunk`
            Insert identifier.
        """
        if len(objs) == 0:
            _LOG.debug("No objects to write to database.")
            return

        # Some types like np.int64 can cause issues with sqlalchemy, convert
        # them to int.
        ids = sorted(int(oid) for oid in objs["diaObjectId"])
        _LOG.debug("first object ID: %d", ids[0])

        validity_start_column = self._timestamp_column_name("validityStart")
        validity_end_column = self._timestamp_column_name("validityEnd")
        timestamp = self._timestamp_column_value(visit_time)

        # everything to be done in single transaction
        if self.config.dia_object_index == "last_object_table":
            # Insert and replace all records in LAST table.
            table = self._schema.get_table(ApdbTables.DiaObjectLast)

            # DiaObjectLast did not have this column in the past.
            use_validity_start = self._schema.check_column(ApdbTables.DiaObjectLast, validity_start_column)

            # Drop the previous objects (pandas cannot upsert).
            query = table.delete().where(table.columns["diaObjectId"].in_(ids))

            with self._timer("delete_time", tags={"table": table.name}) as timer:
                res = connection.execute(query)
                timer.add_values(row_count=res.rowcount)
            _LOG.debug("deleted %s objects", res.rowcount)

            # DiaObjectLast is a subset of DiaObject, strip missing columns
            last_column_names = [column.name for column in table.columns]
            if validity_start_column in last_column_names and validity_start_column not in objs.columns:
                last_column_names.remove(validity_start_column)
            last_objs = objs[last_column_names]
            last_objs = _coerce_uint64(last_objs)

            # Fill validityStart, only when it is in the schema.
            if use_validity_start:
                if validity_start_column in last_objs:
                    last_objs[validity_start_column] = timestamp
                else:
                    extra_column = pandas.Series([timestamp] * len(last_objs), name=validity_start_column)
                    last_objs = last_objs.set_index(extra_column.index)
                    last_objs = pandas.concat([last_objs, extra_column], axis="columns")

            with self._timer("insert_time", tags={"table": "DiaObjectLast"}) as timer:
                last_objs.to_sql(
                    table.name,
                    connection,
                    if_exists="append",
                    index=False,
                    schema=table.schema,
                )
                timer.add_values(row_count=len(last_objs))

        # truncate existing validity intervals
        table = self._schema.get_table(ApdbTables.DiaObject)

        update = (
            table.update()
            .values(**{validity_end_column: timestamp})
            .where(
                sql.expression.and_(
                    table.columns["diaObjectId"].in_(ids),
                    table.columns[validity_end_column].is_(None),
                )
            )
        )

        with self._timer("truncate_time", tags={"table": table.name}) as timer:
            res = connection.execute(update)
            timer.add_values(row_count=res.rowcount)
        _LOG.debug("truncated %s intervals", res.rowcount)

        objs = _coerce_uint64(objs)

        # Fill additional columns
        extra_columns: list[pandas.Series] = []
        if validity_start_column in objs.columns:
            objs[validity_start_column] = timestamp
        else:
            extra_columns.append(pandas.Series([timestamp] * len(objs), name=validity_start_column))
        if validity_end_column in objs.columns:
            objs[validity_end_column] = None
        else:
            extra_columns.append(pandas.Series([None] * len(objs), name=validity_end_column))
        if extra_columns:
            objs = objs.set_index(extra_columns[0].index)
            objs = pandas.concat([objs] + extra_columns, axis="columns")

        # Insert replica data
        table = self._schema.get_table(ApdbTables.DiaObject)
        replica_data: list[dict] = []
        replica_stmt: Any = None
        replica_table_name = ""
        if replica_chunk is not None:
            pk_names = [column.name for column in table.primary_key]
            replica_data = objs[pk_names].to_dict("records")
            if replica_data:
                for row in replica_data:
                    row["apdb_replica_chunk"] = replica_chunk.id
                replica_table = self._schema.get_table(ExtraTables.DiaObjectChunks)
                replica_table_name = replica_table.name
                replica_stmt = replica_table.insert()

        # insert new versions
        with self._timer("insert_time", tags={"table": table.name}) as timer:
            objs.to_sql(table.name, connection, if_exists="append", index=False, schema=table.schema)
            timer.add_values(row_count=len(objs))
        if replica_stmt is not None:
            with self._timer("insert_time", tags={"table": replica_table_name}) as timer:
                connection.execute(replica_stmt, replica_data)
                timer.add_values(row_count=len(replica_data))

    def _storeDiaSources(
        self,
        sources: pandas.DataFrame,
        replica_chunk: ReplicaChunk | None,
        connection: sqlalchemy.engine.Connection,
    ) -> None:
        """Store catalog of DiaSources from current visit.

        Parameters
        ----------
        sources : `pandas.DataFrame`
            Catalog containing DiaSource records
        """
        table = self._schema.get_table(ApdbTables.DiaSource)

        # Insert replica data
        replica_data: list[dict] = []
        replica_stmt: Any = None
        replica_table_name = ""
        if replica_chunk is not None:
            pk_names = [column.name for column in table.primary_key]
            replica_data = sources[pk_names].to_dict("records")
            if replica_data:
                for row in replica_data:
                    row["apdb_replica_chunk"] = replica_chunk.id
                replica_table = self._schema.get_table(ExtraTables.DiaSourceChunks)
                replica_table_name = replica_table.name
                replica_stmt = replica_table.insert()

        # everything to be done in single transaction
        with self._timer("insert_time", tags={"table": table.name}) as timer:
            sources = _coerce_uint64(sources)
            sources.to_sql(table.name, connection, if_exists="append", index=False, schema=table.schema)
            timer.add_values(row_count=len(sources))
        if replica_stmt is not None:
            with self._timer("replica_insert_time", tags={"table": replica_table_name}) as timer:
                connection.execute(replica_stmt, replica_data)
                timer.add_values(row_count=len(replica_data))

    def _storeDiaForcedSources(
        self,
        sources: pandas.DataFrame,
        replica_chunk: ReplicaChunk | None,
        connection: sqlalchemy.engine.Connection,
    ) -> None:
        """Store a set of DiaForcedSources from current visit.

        Parameters
        ----------
        sources : `pandas.DataFrame`
            Catalog containing DiaForcedSource records
        """
        table = self._schema.get_table(ApdbTables.DiaForcedSource)

        # Insert replica data
        replica_data: list[dict] = []
        replica_stmt: Any = None
        replica_table_name = ""
        if replica_chunk is not None:
            pk_names = [column.name for column in table.primary_key]
            replica_data = sources[pk_names].to_dict("records")
            if replica_data:
                for row in replica_data:
                    row["apdb_replica_chunk"] = replica_chunk.id
                replica_table = self._schema.get_table(ExtraTables.DiaForcedSourceChunks)
                replica_table_name = replica_table.name
                replica_stmt = replica_table.insert()

        # everything to be done in single transaction
        with self._timer("insert_time", tags={"table": table.name}) as timer:
            sources = _coerce_uint64(sources)
            sources.to_sql(table.name, connection, if_exists="append", index=False, schema=table.schema)
            timer.add_values(row_count=len(sources))
        if replica_stmt is not None:
            with self._timer("insert_time", tags={"table": replica_table_name}) as timer:
                connection.execute(replica_stmt, replica_data)
                timer.add_values(row_count=len(replica_data))

    def _storeUpdateRecords(
        self,
        records: Iterable[ApdbUpdateRecord],
        chunk: ReplicaChunk,
        *,
        store_chunk: bool = False,
        connection: sqlalchemy.engine.Connection | None = None,
    ) -> None:
        """Store ApdbUpdateRecords in the replica table for those records.

        Parameters
        ----------
        records : `list` [`ApdbUpdateRecord`]
            Records to store.
        chunk : `ReplicaChunk`
            Replica chunk for these records.
        store_chunk : `bool`
            If True then also store replica chunk.
        connection : `sqlalchemy.engine.Connection`
            SQLALchemy connection to use, if `None` the new connection will be
            made. `None` is useful for tests only, regular use will call this
            method in the same transaction that saves other types of records.

        Raises
        ------
        TypeError
            Raised if replication is not enabled for this instance.
        """
        if not self._schema.replication_enabled:
            raise TypeError("Replication is not enabled for this APDB instance.")

        apdb_replica_chunk = chunk.id
        # Do not use unique_if from ReplicaChunk as it could be reused in
        # multiple calls to this method.
        update_unique_id = uuid.uuid4()

        record_dicts = []
        for record in records:
            record_dicts.append(
                {
                    "apdb_replica_chunk": apdb_replica_chunk,
                    "update_time_ns": record.update_time_ns,
                    "update_order": record.update_order,
                    "update_unique_id": update_unique_id,
                    "update_payload": record.to_json(),
                }
            )

        if not record_dicts:
            return

        # TODO: Need to check that table exists.
        table = self._schema.get_table(ExtraTables.ApdbUpdateRecordChunks)

        def _do_store(connection: sqlalchemy.engine.Connection) -> None:
            if store_chunk:
                self._storeReplicaChunk(chunk, connection)
            with self._timer("insert_time", tags={"table": table.name}) as timer:
                connection.execute(table.insert(), record_dicts)
                timer.add_values(row_count=len(record_dicts))

        if connection is None:
            with self._engine.begin() as connection:
                _do_store(connection)
        else:
            _do_store(connection)

    def _htm_indices(self, region: Region) -> list[tuple[int, int]]:
        """Generate a set of HTM indices covering specified region.

        Parameters
        ----------
        region: `sphgeom.Region`
            Region that needs to be indexed.

        Returns
        -------
        Sequence of ranges, range is a tuple (minHtmID, maxHtmID).
        """
        _LOG.debug("region: %s", region)
        indices = self.pixelator.envelope(region, self.config.pixelization.htm_max_ranges)

        return indices.ranges()

    def _filterRegion(self, table: sqlalchemy.schema.Table, region: Region) -> sql.ColumnElement:
        """Make SQLAlchemy expression for selecting records in a region."""
        htm_index_column = table.columns[self.config.pixelization.htm_index_column]
        exprlist = []
        pixel_ranges = self._htm_indices(region)
        for low, upper in pixel_ranges:
            upper -= 1
            if low == upper:
                exprlist.append(htm_index_column == low)
            else:
                exprlist.append(sql.expression.between(htm_index_column, low, upper))

        return sql.expression.or_(*exprlist)

    def _add_spatial_index(self, df: pandas.DataFrame) -> pandas.DataFrame:
        """Calculate spatial index for each record and add it to a DataFrame.

        Parameters
        ----------
        df : `pandas.DataFrame`
            DataFrame which has to contain ra/dec columns, names of these
            columns are defined by configuration ``ra_dec_columns`` field.

        Returns
        -------
        df : `pandas.DataFrame`
            DataFrame with ``pixelId`` column which contains pixel index
            for ra/dec coordinates.

        Notes
        -----
        This overrides any existing column in a DataFrame with the same name
        (pixelId). Original DataFrame is not changed, copy of a DataFrame is
        returned.
        """
        # calculate HTM index for every DiaObject
        htm_index = np.zeros(df.shape[0], dtype=np.int64)
        ra_col, dec_col = self.config.ra_dec_columns
        for i, (ra, dec) in enumerate(zip(df[ra_col], df[dec_col])):
            uv3d = UnitVector3d(LonLat.fromDegrees(ra, dec))
            idx = self.pixelator.index(uv3d)
            htm_index[i] = idx
        df = df.copy()
        df[self.config.pixelization.htm_index_column] = htm_index
        return df

    def _fix_input_timestamps(self, df: pandas.DataFrame) -> pandas.DataFrame:
        """Update timestamp columns in input DataFrame to be aware datetime
        type in in UTC.

        AP pipeline generates naive datetime instances, we want them to be
        aware before they go to database. All naive timestamps are assumed to
        be in UTC timezone (they should be TAI).
        """
        # Find all columns with aware non-UTC timestamps and convert to UTC.
        columns = [
            column
            for column, dtype in df.dtypes.items()
            if isinstance(dtype, pandas.DatetimeTZDtype) and dtype.tz is not datetime.UTC
        ]
        for column in columns:
            df[column] = df[column].dt.tz_convert(datetime.UTC)
        # Find all columns with naive timestamps and add UTC timezone.
        columns = [
            column for column, dtype in df.dtypes.items() if pandas.api.types.is_datetime64_dtype(dtype)
        ]
        for column in columns:
            df[column] = df[column].dt.tz_localize(datetime.UTC)
        return df

    def _fix_result_timestamps(self, df: pandas.DataFrame) -> pandas.DataFrame:
        """Update timestamp columns to be naive datetime type in returned
        DataFrame.

        AP pipeline code expects DataFrames to contain naive datetime columns,
        while Postgres queries return timezone-aware type. This method converts
        those columns to naive datetime in UTC timezone.
        """
        # Find all columns with aware timestamps.
        columns = [column for column, dtype in df.dtypes.items() if isinstance(dtype, pandas.DatetimeTZDtype)]
        for column in columns:
            # tz_convert(None) will convert to UTC and drop timezone.
            df[column] = df[column].dt.tz_convert(None)
        return df

    def _timestamp_column_name(self, column: str) -> str:
        """Return column name before/after schema migration to MJD TAI."""
        return self.schema.timestamp_column_name(column)

    def _timestamp_column_value(self, time: astropy.time.Time) -> float | datetime.datetime:
        """Return column value before/after schema migration to MJD TAI."""
        if self.schema.has_mjd_timestamps:
            return float(time.tai.mjd)
        else:
            return time.datetime.astimezone(tz=datetime.UTC)

    def _get_diaobject_data(
        self, conn: sqlalchemy.engine.Connection, object_ids: Iterable[int], *columns: str
    ) -> list:
        """Select records from either DiaObject or DiaObjectLast and return
        selected rows as names tuples.
        """
        where: sqlalchemy.ColumnElement[bool]
        if self.config.dia_object_index == "last_object_table":
            table = self._schema.get_table(ApdbTables.DiaObjectLast)
            where = table.columns["diaObjectId"].in_(sorted(object_ids))
        else:
            table = self._schema.get_table(ApdbTables.DiaObject)
            validity_end_column = self._timestamp_column_name("validityEnd")
            where = sqlalchemy.and_(
                table.columns["diaObjectId"].in_(sorted(object_ids)),
                table.columns[validity_end_column].is_(None),
            )
        column_list = [table.columns["diaObjectId"]] + [table.columns[column] for column in columns]
        query = sql.select(*column_list).where(where)
        result = conn.execute(query)

        return list(result)

    def _get_diasource_data(
        self, conn: sqlalchemy.engine.Connection, source_ids: Iterable[int], *columns: str
    ) -> list:
        """Select records from DiaSource table by diaSourceId and return
        selected rows as named tuples.
        """
        table = self._schema.get_table(ApdbTables.DiaSource)
        where = table.columns["diaSourceId"].in_(sorted(source_ids))
        column_list = [table.columns["diaSourceId"]] + [table.columns[column] for column in columns]
        query = sql.select(*column_list).where(where)
        result = conn.execute(query)

        return list(result)
