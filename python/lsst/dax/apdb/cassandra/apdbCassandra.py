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

__all__ = ["ApdbCassandra"]

import datetime
import json
import logging
import random
import uuid
import warnings
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping, Set
from operator import attrgetter
from typing import TYPE_CHECKING, Any, cast

import numpy as np
import pandas

# If cassandra-driver is not there the module can still be imported
# but ApdbCassandra cannot be instantiated.
try:
    import cassandra
    import cassandra.query
    from cassandra.query import UNSET_VALUE

    CASSANDRA_IMPORTED = True
except ImportError:
    CASSANDRA_IMPORTED = False

import astropy.time
import felis.datamodel

from lsst import sphgeom
from lsst.utils.iteration import chunk_iterable

from ..apdb import Apdb, ApdbConfig
from ..apdbConfigFreezer import ApdbConfigFreezer
from ..apdbReplica import ApdbTableData, ReplicaChunk
from ..apdbSchema import ApdbSchema, ApdbTables
from ..apdbUpdateRecord import (
    ApdbCloseDiaObjectValidityRecord,
    ApdbReassignDiaSourceToDiaObjectRecord,
    ApdbUpdateNDiaSourcesRecord,
    ApdbWithdrawDiaForcedSourceRecord,
    ApdbWithdrawDiaSourceRecord,
)
from ..monitor import MonAgent
from ..recordIds import DiaForcedSourceId, DiaObjectId, DiaSourceId
from ..schema_model import Table
from ..timer import Timer
from ..versionTuple import VersionTuple
from .apdbCassandraAdmin import ApdbCassandraAdmin
from .apdbCassandraReplica import ApdbCassandraReplica
from .apdbCassandraSchema import ApdbCassandraSchema, CreateTableOptions, ExtraTables
from .apdbMetadataCassandra import ApdbMetadataCassandra
from .cassandra_utils import (
    ApdbCassandraTableData,
    execute_concurrent,
    literal,
    select_concurrent,
)
from .config import ApdbCassandraConfig, ApdbCassandraConnectionConfig, ApdbCassandraTimePartitionRange
from .connectionContext import ConnectionContext, DbVersions
from .exceptions import CassandraMissingError
from .partitioner import Partitioner
from .queries import Column as C  # noqa: N817
from .queries import ColumnExpr, Delete, Insert, QExpr, Select, Update
from .sessionFactory import SessionContext, SessionFactory

if TYPE_CHECKING:
    from ..apdbMetadata import ApdbMetadata
    from ..apdbUpdateRecord import ApdbUpdateRecord

_LOG = logging.getLogger(__name__)

_MON = MonAgent(__name__)

VERSION = VersionTuple(1, 3, 0)
"""Version for the code controlling non-replication tables. This needs to be
updated following compatibility rules when schema produced by this code
changes.
"""


class _BoundStatement:
    """Wrapper for Cassandra statement with associated parameters."""

    statement: cassandra.query.BoundStatement

    def __init__(self, statement: cassandra.query.PreparedStatement, parameters: tuple | None = None):
        self.statement = statement.bind(parameters)

    @property
    def size(self) -> int:
        """Return an estimate of the statement size in bytes."""
        # The purpose of this method is to limit Batch size to a pre-configured
        # size. Cassandra wire protocol for prepared queries (and batches) only
        # sends column values with an additional 4 bytes per value specifying
        # size. Value is not included for NULL or NOT_SET values, but the size
        # is always there. There is additional small per-query overhead, which
        # we ignore.

        # statement.values are bytes.
        size = sum(4 if val in (None, UNSET_VALUE) else (4 + len(val)) for val in self.statement.values)
        # Add small overhead for other fields.
        size += 16

        return size


class ApdbCassandra(Apdb):
    """Implementation of APDB database with Apache Cassandra backend.

    Parameters
    ----------
    config : `ApdbCassandraConfig`
        Configuration object.
    """

    def __init__(self, config: ApdbCassandraConfig):
        if not CASSANDRA_IMPORTED:
            raise CassandraMissingError()

        self._config = config
        self._keyspace = config.keyspace
        self._schema = ApdbSchema(config.schema_file, config.ss_schema_file)

        self._session_factory = SessionFactory(config)
        self._connection_context: ConnectionContext | None = None

    def close(self) -> None:
        # docstring is inherited from a base class
        self._session_factory.close()

    @property
    def _context(self) -> ConnectionContext:
        """Establish connection if not established and return context."""
        if self._connection_context is None:
            current_versions = DbVersions(
                schema_version=self.schema.schemaVersion(),
                code_version=self.apdbImplementationVersion(),
                replica_version=ApdbCassandraReplica.apdbReplicaImplementationVersion(),
            )
            _LOG.debug("Current versions: %s", current_versions)

            session = self._session_factory.session()
            self._connection_context = ConnectionContext(
                session, self._config, self.schema.tableSchemas, current_versions
            )

            if _LOG.isEnabledFor(logging.DEBUG):
                _LOG.debug("ApdbCassandra Configuration: %s", self._connection_context.config.model_dump())

        return self._connection_context

    def _timer(self, name: str, *, tags: Mapping[str, str | int] | None = None) -> Timer:
        """Create `Timer` instance given its name."""
        return Timer(name, _MON, tags=tags)

    @classmethod
    def apdbImplementationVersion(cls) -> VersionTuple:
        """Return version number for current APDB implementation.

        Returns
        -------
        version : `VersionTuple`
            Version of the code defined in implementation class.
        """
        return VERSION

    def getConfig(self) -> ApdbCassandraConfig:
        # docstring is inherited from a base class
        return self._context.config

    def tableDef(self, table: ApdbTables) -> Table | None:
        # docstring is inherited from a base class
        return self.schema.tableSchemas.get(table)

    @classmethod
    def init_database(
        cls,
        hosts: tuple[str, ...],
        keyspace: str,
        *,
        schema_file: str | None = None,
        ss_schema_file: str | None = None,
        read_sources_months: int | None = None,
        read_forced_sources_months: int | None = None,
        enable_replica: bool = False,
        replica_skips_diaobjects: bool = False,
        port: int | None = None,
        username: str | None = None,
        dbauth_alias: str | None = None,
        prefix: str | None = None,
        part_pixelization: str | None = None,
        part_pix_level: int | None = None,
        time_partition_tables: bool = True,
        time_partition_start: str | None = None,
        time_partition_end: str | None = None,
        read_consistency: str | None = None,
        write_consistency: str | None = None,
        read_timeout: int | None = None,
        write_timeout: int | None = None,
        ra_dec_columns: tuple[str, str] | None = None,
        replication_factor: int | None = None,
        drop: bool = False,
        table_options: CreateTableOptions | None = None,
    ) -> ApdbCassandraConfig:
        """Initialize new APDB instance and make configuration object for it.

        Parameters
        ----------
        hosts : `tuple` [`str`, ...]
            List of host names or IP addresses for Cassandra cluster.
        keyspace : `str`
            Name of the keyspace for APDB tables.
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
        replica_skips_diaobjects : `bool`, optional
            If `True` then do not fill regular ``DiaObject`` table when
            ``enable_replica`` is `True`.
        port : `int`, optional
            Port number to use for Cassandra connections.
        username : `str`, optional
            User name for Cassandra connections.
        dbauth_alias : `str`, optional
            If specified then this string will be used to as a host name when
            checking credentials in db-auth.yaml in addition to regular host
            names in contact_points. For example if
            dbauth_alias='pp_apdb_prod_cluster' then the entry
            'cassandra://pp_apdb_prod_cluster/' will match. Port number should
            not be used in that entry. Alias has higher priority than host
            names.
        prefix : `str`, optional
            Optional prefix for all table names.
        part_pixelization : `str`, optional
            Name of the MOC pixelization used for partitioning.
        part_pix_level : `int`, optional
            Pixelization level.
        time_partition_tables : `bool`, optional
            Create per-partition tables.
        time_partition_start : `str`, optional
            Starting time for per-partition tables, in yyyy-mm-ddThh:mm:ss
            format, in TAI.
        time_partition_end : `str`, optional
            Ending time for per-partition tables, in yyyy-mm-ddThh:mm:ss
            format, in TAI.
        read_consistency : `str`, optional
            Name of the consistency level for read operations.
        write_consistency : `str`, optional
            Name of the consistency level for write operations.
        read_timeout : `int`, optional
            Read timeout in seconds.
        write_timeout : `int`, optional
            Write timeout in seconds.
        ra_dec_columns : `tuple` [`str`, `str`], optional
            Names of ra/dec columns in DiaObject table.
        replication_factor : `int`, optional
            Replication factor used when creating new keyspace, if keyspace
            already exists its replication factor is not changed.
        drop : `bool`, optional
            If `True` then drop existing tables before re-creating the schema.
        table_options : `CreateTableOptions`, optional
            Options used when creating Cassandra tables.

        Returns
        -------
        config : `ApdbCassandraConfig`
            Resulting configuration object for a created APDB instance.
        """
        # Some non-standard defaults for connection parameters, these can be
        # changed later in generated config. Check Cassandra driver
        # documentation for what these parameters do. These parameters are not
        # used during database initialization, but they will be saved with
        # generated config.
        connection_config = ApdbCassandraConnectionConfig(
            extra_parameters={
                "idle_heartbeat_interval": 0,
                "idle_heartbeat_timeout": 30,
                "control_connection_timeout": 100,
            },
        )
        config = ApdbCassandraConfig(
            contact_points=hosts,
            keyspace=keyspace,
            enable_replica=enable_replica,
            replica_skips_diaobjects=replica_skips_diaobjects,
            connection_config=connection_config,
        )
        config.partitioning.time_partition_tables = time_partition_tables
        if schema_file is not None:
            config.schema_file = schema_file
        if ss_schema_file is not None:
            config.ss_schema_file = ss_schema_file
        if read_sources_months is not None:
            config.read_sources_months = read_sources_months
        if read_forced_sources_months is not None:
            config.read_forced_sources_months = read_forced_sources_months
        if port is not None:
            config.connection_config.port = port
        if username is not None:
            config.connection_config.username = username
        if dbauth_alias is not None:
            config.connection_config.dbauth_alias = dbauth_alias
        if prefix is not None:
            config.prefix = prefix
        if part_pixelization is not None:
            config.partitioning.part_pixelization = part_pixelization
        if part_pix_level is not None:
            config.partitioning.part_pix_level = part_pix_level
        if time_partition_start is not None:
            config.partitioning.time_partition_start = time_partition_start
        if time_partition_end is not None:
            config.partitioning.time_partition_end = time_partition_end
        if read_consistency is not None:
            config.connection_config.read_consistency = read_consistency
        if write_consistency is not None:
            config.connection_config.write_consistency = write_consistency
        if read_timeout is not None:
            config.connection_config.read_timeout = read_timeout
        if write_timeout is not None:
            config.connection_config.write_timeout = write_timeout
        if ra_dec_columns is not None:
            config.ra_dec_columns = ra_dec_columns

        cls._makeSchema(config, drop=drop, replication_factor=replication_factor, table_options=table_options)

        return config

    def get_replica(self) -> ApdbCassandraReplica:
        """Return `ApdbReplica` instance for this database."""
        # Note that this instance has to stay alive while replica exists, so
        # we pass reference to self.
        return ApdbCassandraReplica(self)

    @classmethod
    def _makeSchema(
        cls,
        config: ApdbConfig,
        *,
        drop: bool = False,
        replication_factor: int | None = None,
        table_options: CreateTableOptions | None = None,
    ) -> None:
        # docstring is inherited from a base class

        if not isinstance(config, ApdbCassandraConfig):
            raise TypeError(f"Unexpected type of configuration object: {type(config)}")

        simple_schema = ApdbSchema(config.schema_file, config.ss_schema_file)

        with SessionContext(config) as session:
            schema = ApdbCassandraSchema(
                session=session,
                keyspace=config.keyspace,
                table_schemas=simple_schema.tableSchemas,
                prefix=config.prefix,
                time_partition_tables=config.partitioning.time_partition_tables,
                enable_replica=config.enable_replica,
                replica_skips_diaobjects=config.replica_skips_diaobjects,
            )

            # Ask schema to create all tables.
            part_range_config: ApdbCassandraTimePartitionRange | None = None
            if config.partitioning.time_partition_tables:
                partitioner = Partitioner(config)
                time_partition_start = astropy.time.Time(
                    config.partitioning.time_partition_start, format="isot", scale="tai"
                )
                time_partition_end = astropy.time.Time(
                    config.partitioning.time_partition_end, format="isot", scale="tai"
                )
                part_range_config = ApdbCassandraTimePartitionRange(
                    start=partitioner.time_partition(time_partition_start),
                    end=partitioner.time_partition(time_partition_end),
                )
                schema.makeSchema(
                    drop=drop,
                    part_range=part_range_config,
                    replication_factor=replication_factor,
                    table_options=table_options,
                )
            else:
                schema.makeSchema(
                    drop=drop, replication_factor=replication_factor, table_options=table_options
                )

            meta_table_name = ApdbTables.metadata.table_name(config.prefix)
            metadata = ApdbMetadataCassandra(
                session, meta_table_name, config.keyspace, "read_tuples", "write"
            )

            # Fill version numbers, overrides if they existed before.
            metadata.set(
                ConnectionContext.metadataSchemaVersionKey, str(simple_schema.schemaVersion()), force=True
            )
            metadata.set(
                ConnectionContext.metadataCodeVersionKey, str(cls.apdbImplementationVersion()), force=True
            )

            if config.enable_replica:
                # Only store replica code version if replica is enabled.
                metadata.set(
                    ConnectionContext.metadataReplicaVersionKey,
                    str(ApdbCassandraReplica.apdbReplicaImplementationVersion()),
                    force=True,
                )

            # Store frozen part of a configuration in metadata.
            freezer = ApdbConfigFreezer[ApdbCassandraConfig](ConnectionContext.frozen_parameters)
            metadata.set(ConnectionContext.metadataConfigKey, freezer.to_json(config), force=True)

            # Store time partition range.
            if part_range_config:
                part_range_config.save_to_meta(metadata)

    def getDiaObjects(self, region: sphgeom.Region) -> pandas.DataFrame:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        sp_where, num_sp_part = context.partitioner.spatial_where(region)
        _LOG.debug("getDiaObjects: #partitions: %s", len(sp_where))

        # We need to exclude extra partitioning columns from result.
        column_names = context.schema.apdbColumnNames(ApdbTables.DiaObjectLast)
        table_name = context.schema.tableName(ApdbTables.DiaObjectLast)
        query = Select(self._keyspace, table_name, column_names)
        statements: list[tuple] = []
        for where_clause in sp_where:
            full_query = query.where(where_clause)
            statements.append(context.stmt_factory.with_params(full_query, prepare=True))
        _LOG.debug("getDiaObjects: #queries: %s", len(statements))

        with self._timer("select_time", tags={"table": "DiaObject", "method": "getDiaObjects"}) as timer:
            raw_objects = cast(
                ApdbCassandraTableData,
                select_concurrent(
                    context.session,
                    statements,
                    "read_raw_multi",
                    config.connection_config.read_concurrency,
                ),
            )
            objects = raw_objects.to_pandas(context.schema._table_schema(ApdbTables.DiaObjectLast))
            timer.add_values(row_count=len(objects), num_sp_part=num_sp_part, num_queries=len(statements))

        self._fix_null_columns(ApdbTables.DiaObjectLast, objects)

        _LOG.debug("found %s DiaObjects", objects.shape[0])
        return objects

    def getDiaSources(
        self,
        region: sphgeom.Region,
        object_ids: Iterable[int] | None,
        visit_time: astropy.time.Time,
        start_time: astropy.time.Time | None = None,
    ) -> pandas.DataFrame | None:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        months = config.read_sources_months
        if start_time is None and months == 0:
            return None

        mjd_end = float(visit_time.tai.mjd)
        if start_time is None:
            mjd_start = mjd_end - months * 30
        else:
            mjd_start = float(start_time.tai.mjd)

        sources = self._getSources(region, object_ids, mjd_start, mjd_end, ApdbTables.DiaSource)

        self._fix_null_columns(ApdbTables.DiaSource, sources)

        return sources

    def getDiaForcedSources(
        self,
        region: sphgeom.Region,
        object_ids: Iterable[int] | None,
        visit_time: astropy.time.Time,
        start_time: astropy.time.Time | None = None,
    ) -> pandas.DataFrame | None:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        months = config.read_forced_sources_months
        if start_time is None and months == 0:
            return None

        mjd_end = float(visit_time.tai.mjd)
        if start_time is None:
            mjd_start = mjd_end - months * 30
        else:
            mjd_start = float(start_time.tai.mjd)

        sources = self._getSources(region, object_ids, mjd_start, mjd_end, ApdbTables.DiaForcedSource)

        self._fix_null_columns(ApdbTables.DiaForcedSource, sources)

        return sources

    def getDiaObjectsForDedup(self, since: astropy.time.Time | None = None) -> pandas.DataFrame:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        if not context.has_dedup_table:
            raise TypeError("DiaObjectDedup table does not exist in this APDB instance.")

        if since is None:
            # Read last deduplication time from metadata.
            dedup_str = context.metadata.get(context.metadataDedupKey)
            if dedup_str is not None:
                dedup_state = json.loads(dedup_str)
                dedup_time_str = dedup_state["dedup_time_iso_tai"]
                since = astropy.time.Time(dedup_time_str, format="iso", scale="tai")

        column_names = context.schema.apdbColumnNames(ExtraTables.DiaObjectDedup)

        validity_start_column = self._timestamp_column_name("validityStart")
        timestamp = None if since is None else self._timestamp_column_value(since)

        table_name = context.schema.tableName(ExtraTables.DiaObjectDedup)
        query = Select(self._keyspace, table_name, column_names, extra_clause="ALLOW FILTERING")
        query = query.where(C("dedup_part") == 0)
        if since is not None:
            query = query.where(C(validity_start_column) >= 0)

        statement = context.stmt_factory(query, prepare=False)

        num_part = config.partitioning.num_part_dedup
        statements = []
        for dedup_part in range(num_part):
            params = (dedup_part,) if timestamp is None else (dedup_part, timestamp)
            statements.append((statement, params))

        with self._timer(
            "select_time", tags={"table": "DiaObjectDedup", "method": "getDiaObjectsForDedup"}
        ) as timer:
            objects_raw = cast(
                ApdbCassandraTableData,
                select_concurrent(
                    context.session,
                    statements,
                    "read_raw_multi_dedup",
                    config.connection_config.read_concurrency,
                ),
            )
            objects = objects_raw.to_pandas(context.schema._table_schema(ExtraTables.DiaObjectDedup))
            timer.add_values(row_count=len(objects), num_queries=num_part)

        # DiaObjectDedup columns are copies of DiaObject columns.
        self._fix_null_columns(ApdbTables.DiaObject, objects)

        _LOG.debug("found %s DiaObjectDedup records", objects.shape[0])
        return objects

    def getDiaSourcesForDiaObjects(
        self, objects: list[DiaObjectId], start_time: astropy.time.Time, max_dist_arcsec: float = 1.0
    ) -> pandas.DataFrame:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        # Which tables to query and temporal constraints.
        end_time = self._current_time()
        tables, temporal_where = context.partitioner.temporal_where(
            ApdbTables.DiaSource,
            start_time,
            end_time,
            partitons_range=context.time_partitions_range,
            query_per_time_part=False,
        )
        if not tables:
            warnings.warn(
                f"Query time range ({start_time.isot} - {end_time.isot}) does not overlap database "
                "time partitions."
            )

        # Group DiaObjects by partition.
        partitioned_object_ids = self._group_dia_objects_by_partition(
            context.partitioner, objects, max_dist_arcsec
        )

        # Columns to return.
        column_names = context.schema.apdbColumnNames(ApdbTables.DiaSource)

        # Make a bunch of queries.
        statements = []
        for apdb_part, diaObjectIds in partitioned_object_ids.items():
            spatial_where = [C("apdb_part") == apdb_part]
            for table in tables:
                query = Select(self._keyspace, table, column_names, extra_clause="ALLOW FILTERING")
                for id_chunk in chunk_iterable(diaObjectIds, 10_000):
                    id_where = C("diaObjectId").in_(id_chunk)
                    for clause in QExpr.combine(spatial_where, temporal_where, extra=id_where):
                        statements.append(
                            context.stmt_factory.with_params(query.where(clause), prepare=False)
                        )

        _LOG.debug("getDiaSourcesForDiaObjects #queries: %s", len(statements))

        with self._timer(
            "select_time", tags={"table": "DiaSource", "method": "getDiaSourcesForDiaObjects"}
        ) as timer:
            table_data_raw = cast(
                ApdbCassandraTableData,
                select_concurrent(
                    context.session,
                    statements,
                    "read_raw_multi",
                    config.connection_config.read_concurrency,
                ),
            )
            catalog = table_data_raw.to_pandas(context.schema._table_schema(ApdbTables.DiaSource))
            timer.add_values(row_count_from_db=len(catalog), num_queries=len(statements))

            # precise filtering on midpointMjdTai
            catalog = cast(pandas.DataFrame, catalog[catalog["midpointMjdTai"] >= start_time.tai.mjd])

            timer.add_values(row_count=len(catalog))

        self._fix_null_columns(ApdbTables.DiaSource, catalog)

        _LOG.debug("found %d DiaSources", len(catalog))
        return catalog

    def containsVisitDetector(
        self,
        visit: int,
        detector: int,
        region: sphgeom.Region | None = None,
        visit_time: astropy.time.Time | None = None,
    ) -> bool:
        # docstring is inherited from a base class
        context = self._context

        table_name = context.schema.tableName(ExtraTables.ApdbVisitDetector)
        query = Select(self._keyspace, table_name, [ColumnExpr("count(*)")])
        query = query.where((C("visit") == visit) & (C("detector") == detector))
        stmt, params = context.stmt_factory.with_params(query, prepare=False)

        with self._timer("contains_visit_detector_time", tags={"table": table_name}):
            result = context.session.execute(stmt, params)
            return bool(result.one()[0])

    def store(
        self,
        visit_time: astropy.time.Time,
        objects: pandas.DataFrame,
        sources: pandas.DataFrame | None = None,
        forced_sources: pandas.DataFrame | None = None,
    ) -> None:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        # Store visit/detector in a special table, this has to be done
        # before all other writes so if there is a failure at any point
        # later we still have a record for attempted write.
        visit_detector: set[tuple[int, int]] = set()
        for df in sources, forced_sources:
            if df is not None and not df.empty:
                df = df[["visit", "detector"]]
                for visit, detector in df.itertuples(index=False):
                    visit_detector.add((visit, detector))

        # In case we try to do atomic batch insert collect statements into
        # two lists - one for forced sorces inserts and another for all other
        # inserts. If the total number of inserts does not exceed batch size
        # limit then both lists will be inserted in one batch, otherwise we try
        # to insert non-forced sources and forced sources as two separate
        # batches.
        regular_inserts: list[_BoundStatement] = []
        fsources_inserts: list[_BoundStatement] = []

        if visit_detector:
            # Typically there is only one entry, do not bother with
            # concurrency.
            table_name = context.schema.tableName(ExtraTables.ApdbVisitDetector)
            query = Insert(self._keyspace, table_name, ("visit", "detector"))
            stmt = context.stmt_factory(query, prepare=True)
            if config.atomic_updates:
                regular_inserts += [_BoundStatement(stmt, item) for item in visit_detector]
            else:
                for item in visit_detector:
                    context.session.execute(stmt, item, execution_profile="write")

        objects = self._fix_input_timestamps(objects)
        if sources is not None:
            sources = self._fix_input_timestamps(sources)
        if forced_sources is not None:
            forced_sources = self._fix_input_timestamps(forced_sources)

        replica_chunk: ReplicaChunk | None = None
        if context.schema.replication_enabled:
            replica_chunk = ReplicaChunk.make_replica_chunk(visit_time, config.replica_chunk_seconds)
            regular_inserts += [_BoundStatement(*item) for item in self._storeReplicaChunk(replica_chunk)]

        # fill region partition column for DiaObjects
        objects = self._add_apdb_part(objects)
        regular_inserts += self._storeDiaObjects(objects, visit_time, replica_chunk)

        if sources is not None and len(sources) > 0:
            # copy apdb_part column from DiaObjects to DiaSources
            sources = self._add_apdb_part(sources)
            subchunk, inserts = self._storeDiaSources(ApdbTables.DiaSource, sources, replica_chunk)
            regular_inserts += inserts
            regular_inserts += self._storeDiaSourcesPartitions(sources, visit_time, replica_chunk, subchunk)

        if forced_sources is not None and len(forced_sources) > 0:
            forced_sources = self._add_apdb_part(forced_sources)
            _, inserts = self._storeDiaSources(ApdbTables.DiaForcedSource, forced_sources, replica_chunk)
            fsources_inserts += inserts

        if regular_inserts or fsources_inserts:
            assert config.atomic_updates, "Can only happen when atomic_updates is set"

            batches = []
            max_batch_size = 0
            sum_size = 0
            for batch, batch_size in self._make_batches(regular_inserts, fsources_inserts):
                max_batch_size = max(max_batch_size, batch_size)
                sum_size += batch_size
                batches.append((batch, None))

            with self._timer("insert_time", tags={"table": "multi-table", "method": "store"}) as timer:
                execute_concurrent(context.session, batches, execution_profile="write")
                row_count = len(regular_inserts) + len(fsources_inserts)
                timer.add_values(
                    row_count=row_count,
                    num_batches=len(batches),
                    max_batch_size=max_batch_size,
                    sum_size=sum_size,
                )

    def reassignDiaSourcesToDiaObjects(
        self,
        idMap: Mapping[DiaSourceId, int],
        *,
        increment_nDiaSources: bool = True,
        decrement_nDiaSources: bool = True,
    ) -> None:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        # In ApdbCassandraReplica version 1.2.0 we added a new field to
        # ApdbUpdateNDiaSourcesRecord class which makes the output of this
        # method incompatible with pre-1.2.0 database. It may be possible to
        # strip that field, but it's not worth the effort.
        if (
            context.db_versions.replica_version is not None
            and context.db_versions.replica_version < VersionTuple(1, 2, 0)
        ):
            raise RuntimeError(
                "Database schema is not compatible with the code, "
                "please upgrade database to ApdbCassandraReplica 1.2.0 or newer"
            )

        source_ids = {source_id.diaSourceId for source_id in idMap}

        # Find all DiaSources.
        found_sources = self._get_diasource_data(
            idMap, "apdb_part", "diaObjectId", "ra", "dec", "midpointMjdTai"
        )

        if missing_ids := (source_ids - {row.diaSourceId for row in found_sources}):
            raise LookupError(f"Some source IDs were not found in DiaSource table: {missing_ids}")

        found_sources_by_id = {row.diaSourceId: row for row in found_sources}

        # Make sure that all DiaObjects exist, we also want to know
        # nDiaSources count for current and new records because we want to
        # send updated values to replica.
        current_object_ids = {
            DiaObjectId(diaObjectId=row.diaObjectId, ra=row.ra, dec=row.dec) for row in found_sources
        }
        # Assume that DiaSource ra/dec are very close to re-assigned objects.
        new_object_ids = {
            DiaObjectId(diaObjectId=diaObjectId, ra=source_id.ra, dec=source_id.dec)
            for source_id, diaObjectId in idMap.items()
        }
        all_object_ids = new_object_ids | current_object_ids
        validity_start_column = self._timestamp_column_name("validityStart")
        found_objects = self._get_diaobject_data(
            all_object_ids, "apdb_part", "ra", "dec", "nDiaSources", validity_start_column
        )

        if missing_ids := (
            {row.diaObjectId for row in all_object_ids} - {row.diaObjectId for row in found_objects}
        ):
            raise LookupError(f"Some object IDs were not found in DiaObjectLast table: {missing_ids}")

        update_records: list[ApdbUpdateRecord] = []
        update_order = 0
        current_time = self._current_time()
        current_time_ns = int(current_time.unix_tai * 1e9)

        # Update DiaSources.
        statements: list[tuple] = []
        for source_id, diaObjectId in idMap.items():
            source_row = found_sources_by_id[source_id.diaSourceId]
            apdb_part = source_row.apdb_part
            time_part = context.partitioner.time_partition(source_row.midpointMjdTai)

            if config.partitioning.time_partition_tables:
                table_name = context.schema.tableName(ApdbTables.DiaSource, time_part)
                update = (
                    Update(self._keyspace, table_name)
                    .values(C("diaObjectId").update(diaObjectId))
                    .where(C("apdb_part") == apdb_part)
                    .where(C("diaSourceId") == source_id.diaSourceId)
                )
            else:
                table_name = context.schema.tableName(ApdbTables.DiaSource)
                update = (
                    Update(self._keyspace, table_name)
                    .values(C("diaObjectId").update(diaObjectId))
                    .where(C("apdb_part") == apdb_part)
                    .where(C("apdb_time_part") == time_part)
                    .where(C("diaSourceId") == source_id.diaSourceId)
                )
            statements.append(context.stmt_factory.with_params(update, prepare=True))

            if context.schema.replication_enabled:
                update_records.append(
                    ApdbReassignDiaSourceToDiaObjectRecord(
                        diaSourceId=source_id.diaSourceId,
                        ra=source_id.ra,
                        dec=source_id.dec,
                        midpointMjdTai=source_id.midpointMjdTai,
                        diaObjectId=diaObjectId,
                        update_time_ns=current_time_ns,
                        update_order=update_order,
                    )
                )
                update_order += 1

        with self._timer(
            "update_time", tags={"table": "DiaSource", "method": "reassignDiaSourcesToDiaObjects"}
        ) as timer:
            execute_concurrent(context.session, statements, execution_profile="write")
            timer.add_values(num_queries=len(statements))

        # Update nDiaSources in DiaObjectLast. We do not update DiaObject table
        # here because it may not even exist. PPDB updates DiaObject from
        # update records.
        if increment_nDiaSources or decrement_nDiaSources:
            table_name = context.schema.tableName(ApdbTables.DiaObjectLast)
            update = (
                Update(self._keyspace, table_name)
                .values(C("nDiaSources").update(-1))
                .where(C("apdb_part") == -1)
                .where(C("diaObjectId") == -1)
            )
            statement = context.stmt_factory(update, prepare=True)
            statements = []

            # Calculate increments/decrements for all affected DiaObjects.
            increments: Counter = Counter()
            if increment_nDiaSources:
                increments.update(idMap.values())
            if decrement_nDiaSources:
                increments.subtract(row.diaObjectId for row in found_sources)

            get_validity_start = attrgetter(validity_start_column)
            for row in found_objects:
                if increments.get(row.diaObjectId):
                    nDiaSources = row.nDiaSources + increments[row.diaObjectId]
                    statements.append((statement, (nDiaSources, row.apdb_part, row.diaObjectId)))

                    # Also send updated values to replica.
                    if context.schema.replication_enabled:
                        # Replication uses MJD timestamps but this code still
                        # supports datetime timestamps, need to convert.
                        # Datetime support will be dropped at some point, no
                        # need to make it look nice.
                        if self._schema.has_mjd_timestamps:
                            validity_start = cast(float, get_validity_start(row))
                        else:
                            dt = get_validity_start(row)
                            validity_start = float(
                                astropy.time.Time(dt, format="datetime", scale="utc").tai.mjd
                            )

                        update_records.append(
                            ApdbUpdateNDiaSourcesRecord(
                                diaObjectId=row.diaObjectId,
                                validityStartMjdTai=validity_start,
                                ra=row.ra,
                                dec=row.dec,
                                nDiaSources=nDiaSources,
                                update_time_ns=current_time_ns,
                                update_order=update_order,
                            )
                        )
                        update_order += 1

            if statements:
                with self._timer(
                    "update_time", tags={"table": table_name, "method": "reassignDiaSourcesToDiaObjects"}
                ) as timer:
                    execute_concurrent(context.session, statements, execution_profile="write")
                    timer.add_values(num_queries=len(statements))

        if update_records:
            replica_chunk = ReplicaChunk.make_replica_chunk(current_time, config.replica_chunk_seconds)
            self._storeUpdateRecords(update_records, replica_chunk, store_chunk=True)

    def setValidityEnd(
        self, objects: list[DiaObjectId], validityEnd: astropy.time.Time, raise_on_missing_id: bool = False
    ) -> int:
        # docstring is inherited from a base class
        if not objects:
            return 0

        context = self._context
        config = context.config

        # In ApdbCassandraReplica version 1.2.0 we added a new field to
        # ApdbCloseDiaObjectValidityRecord class which makes the output of this
        # method incompatible with pre-1.2.0 database. It may be possible to
        # strip that field, but it's not worth the effort.
        if (
            context.db_versions.replica_version is not None
            and context.db_versions.replica_version < VersionTuple(1, 2, 0)
        ):
            raise RuntimeError(
                "Database schema is not compatible with the code, "
                "please upgrade database to ApdbCassandraReplica 1.2.0 or newer"
            )

        pad_arcsec = 1.0
        partitioned_object_ids = self._group_dia_objects_by_partition(
            context.partitioner, objects, pad_arcsec
        )

        validity_start_column = self._timestamp_column_name("validityStart")

        # Check that all objects exist and get validity start.
        table_name = context.schema.tableName(ApdbTables.DiaObjectLast)
        statements: list[tuple] = []
        for apdb_part, diaObjectIds in partitioned_object_ids.items():
            query = Select(self._keyspace, table_name, ["apdb_part", "diaObjectId", validity_start_column])
            query = query.where(C("apdb_part") == apdb_part)
            query = query.where(C("diaObjectId").in_(diaObjectIds))
            statements.append(context.stmt_factory.with_params(query, prepare=False))

        with self._timer("select_time", tags={"table": table_name, "method": "setValidityEnd"}) as timer:
            records = cast(
                list[tuple[int, int, float | datetime.datetime]],
                select_concurrent(
                    context.session,
                    statements,
                    "read_tuples",
                    config.connection_config.read_concurrency,
                ),
            )
            timer.add_values(row_count=len(objects))

        requested_ids = {obj.diaObjectId for obj in objects}
        found_ids = {rec[1] for rec in records}
        if extra_ids := (found_ids - requested_ids):
            raise RuntimeError(f"Consistency error - found duplicate records for object IDs: {extra_ids}")
        if raise_on_missing_id:
            if missing_ids := (requested_ids - found_ids):
                raise LookupError(f"Some object IDs are missing from DiaObjectLast table: {missing_ids}")

        # Filter existing records.
        if len(objects) != len(found_ids):
            objects = [obj for obj in objects if obj.diaObjectId in found_ids]

        if not objects:
            return 0

        # Group by partitions again.
        grouped_object_ids: dict[int, list[int]] = defaultdict(list)
        for apdb_part, diaObjectId, _ in records:
            grouped_object_ids[apdb_part].append(diaObjectId)

        # Remove all matching rows from DiaObjectLast.
        statements = []
        for apdb_part, diaObjectIds in grouped_object_ids.items():
            delete = (
                Delete(self._keyspace, table_name)
                .where(C("apdb_part") == apdb_part)
                .where(C("diaObjectId").in_(diaObjectIds))
            )
            statements.append(context.stmt_factory.with_params(delete))

        # Also remove from DiaObjectLastToPartition.
        reverse_table_name = context.schema.tableName(ExtraTables.DiaObjectLastToPartition)
        delete = Delete(self._keyspace, reverse_table_name).where(
            C("diaObjectId").in_([rec[1] for rec in records])
        )
        statements.append(context.stmt_factory.with_params(delete))

        with self._timer("delete_time", tags={"table": table_name, "method": "setValidityEnd"}) as timer:
            execute_concurrent(context.session, statements, execution_profile="write")
            timer.add_values(row_count=len(records))

        # If repication is enabled then send all updates.
        if context.schema.replication_enabled:
            # Replication uses MJD timestamps but this code still supports
            # datetime timestamps, need to convert. Datetime support will be
            # dropped at some point, no need to make it look nice.
            id_to_validity: dict[int, float]
            if self._schema.has_mjd_timestamps:
                id_to_validity = {rec[1]: cast(float, rec[2]) for rec in records}
            else:
                id_to_validity = {
                    rec[1]: float(astropy.time.Time(rec[2], format="datetime", scale="utc").tai.mjd)
                    for rec in records
                }

            current_time = self._current_time()
            current_time_ns = int(current_time.unix_tai * 1e9)
            replica_chunk = ReplicaChunk.make_replica_chunk(current_time, config.replica_chunk_seconds)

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

            self._storeUpdateRecords(update_records, replica_chunk, store_chunk=True)

        return len(objects)

    def resetDedup(self, dedup_time: astropy.time.Time | None = None) -> None:
        # docstring is inherited from a base class
        context = self._context

        if not context.has_dedup_table:
            raise TypeError("DiaObjectDedup table does not exist in this APDB instance.")

        if dedup_time is None:
            dedup_time = self._current_time()

        validity_start_column = self._timestamp_column_name("validityStart")

        # Find latest timestamp in deduplication table.
        table_name = context.schema.tableName(ExtraTables.DiaObjectDedup)
        query = Select(self._keyspace, table_name, [ColumnExpr(f'MAX("{validity_start_column}")')])
        stmt = context.stmt_factory(query, prepare=False)

        result = context.session.execute(stmt, execution_profile="read_tuples")
        max_value = result.one()[0]
        if self._schema.has_mjd_timestamps:
            max_validity_start = astropy.time.Time(max_value, format="mjd", scale="tai")
        else:
            max_validity_start = astropy.time.Time(max_value, format="datetime", scale="tai")

        # If max time is lower than dedup time we can do TRUNCATE.
        if dedup_time >= max_validity_start:
            query_str = f'TRUNCATE TABLE "{self._keyspace}"."{table_name}"'
            context.session.execute(query_str, execution_profile="write")
        else:
            dedup_time_value = self._timestamp_column_value(dedup_time)
            delete = Delete(self._keyspace, table_name).where(C(validity_start_column) < dedup_time_value)
            stmt, params = context.stmt_factory.with_params(delete)
            context.session.execute(stmt, params, execution_profile="write")

        # Store dedup time.
        data = {"dedup_time_iso_tai": dedup_time.tai.to_value("iso")}
        data_json = json.dumps(data)
        context.metadata.set(context.metadataDedupKey, data_json, force=True)

    def reassignDiaSources(self, idMap: Mapping[int, int]) -> None:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        now = self._current_time()
        reassign_time_column = self._timestamp_column_name("ssObjectReassocTime")
        reassignTime = self._timestamp_column_value(now)

        # To update a record we need to know its exact primary key (including
        # partition key) so we start by querying for diaSourceId to find the
        # primary keys.

        table_name = context.schema.tableName(ExtraTables.DiaSourceToPartition)
        # split it into 1k IDs per query
        selects: list[tuple] = []
        columns = ["diaSourceId", "apdb_part", "apdb_time_part", "apdb_replica_chunk"]
        query = Select(self._keyspace, table_name, columns)
        for ids in chunk_iterable(idMap.keys(), 1_000):
            full_query = query.where(C("diaSourceId").in_(ids))
            selects.append(context.stmt_factory.with_params(full_query, prepare=False))

        # No need for DataFrame here, read data as tuples.
        result = cast(
            list[tuple[int, int, int, int | None]],
            select_concurrent(
                context.session, selects, "read_tuples", config.connection_config.read_concurrency
            ),
        )

        # Make mapping from source ID to its partition.
        id2partitions: dict[int, tuple[int, int]] = {}
        id2chunk_id: dict[int, int] = {}
        for row in result:
            id2partitions[row[0]] = row[1:3]
            if row[3] is not None:
                id2chunk_id[row[0]] = row[3]

        # make sure we know partitions for each ID
        if set(id2partitions) != set(idMap):
            missing = ",".join(str(item) for item in set(idMap) - set(id2partitions))
            raise ValueError(f"Following DiaSource IDs do not exist in the database: {missing}")

        # Reassign in standard tables
        queries: list[tuple[cassandra.query.PreparedStatement, tuple]] = []
        for diaSourceId, ssObjectId in idMap.items():
            apdb_part, apdb_time_part = id2partitions[diaSourceId]
            if config.partitioning.time_partition_tables:
                table_name = context.schema.tableName(ApdbTables.DiaSource, apdb_time_part)
                update = (
                    Update(self._keyspace, table_name)
                    .values(
                        C("ssObjectId").update(ssObjectId),
                        C("diaObjectId").update(None),
                        C(reassign_time_column).update(reassignTime),
                    )
                    .where(C("apdb_part") == apdb_part)
                    .where(C("diaSourceId") == diaSourceId)
                )
            else:
                table_name = context.schema.tableName(ApdbTables.DiaSource)
                update = (
                    Update(self._keyspace, table_name)
                    .values(
                        C("ssObjectId").update(ssObjectId),
                        C("diaObjectId").update(None),
                        C(reassign_time_column).update(reassignTime),
                    )
                    .where(C("apdb_part") == apdb_part)
                    .where(C("apdb_time_part") == apdb_time_part)
                    .where(C("diaSourceId") == diaSourceId)
                )
            queries.append(context.stmt_factory.with_params(update, prepare=True))

        # TODO: (DM-50190) Replication for updated records is not implemented.
        if id2chunk_id:
            warnings.warn("Replication of reassigned DiaSource records is not implemented.", stacklevel=2)

        _LOG.debug("%s: will update %d records", table_name, len(idMap))
        with self._timer("source_reassign_time") as timer:
            execute_concurrent(context.session, queries, execution_profile="write")
            timer.add_values(source_count=len(idMap))

    def withdrawDiaSources(
        self,
        diaSourceIds: Iterable[DiaSourceId],
        *,
        timeWithdrawn: astropy.time.Time | None = None,
    ) -> None:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        if timeWithdrawn is None:
            timeWithdrawn = self._current_time()
        time_value = self._timestamp_column_value(timeWithdrawn)
        column_name = self._timestamp_column_name("time_withdrawn")

        diaSourceIds = list(diaSourceIds)
        source_ids = {source_id.diaSourceId for source_id in diaSourceIds}

        # Find all DiaSources.
        found_sources = self._get_diasource_data(
            diaSourceIds, "apdb_part", "diaObjectId", "ra", "dec", "midpointMjdTai", column_name
        )

        if missing_ids := (source_ids - {row.diaSourceId for row in found_sources}):
            raise LookupError(f"Some source IDs were not found in DiaSource table: {missing_ids}")

        found_sources_by_id = {row.diaSourceId: row for row in found_sources}

        update_records: list[ApdbUpdateRecord] = []
        update_order = 0
        current_time = self._current_time()
        current_time_ns = int(current_time.unix_tai * 1e9)

        # Update DiaSources.
        statements: list[tuple] = []
        for source_id in diaSourceIds:
            source_row = found_sources_by_id[source_id.diaSourceId]
            # Ignore sources already withdrawn.
            if getattr(source_row, column_name) is not None:
                continue

            apdb_part = source_row.apdb_part
            time_part = context.partitioner.time_partition(source_row.midpointMjdTai)

            if config.partitioning.time_partition_tables:
                table_name = context.schema.tableName(ApdbTables.DiaSource, time_part)
                update = (
                    Update(self._keyspace, table_name)
                    .values(C(column_name).update(time_value))
                    .where(C("apdb_part") == apdb_part)
                    .where(C("diaSourceId") == source_id.diaSourceId)
                )
            else:
                table_name = context.schema.tableName(ApdbTables.DiaSource)
                update = (
                    Update(self._keyspace, table_name)
                    .values(C(column_name).update(time_value))
                    .where(C("apdb_part") == apdb_part)
                    .where(C("apdb_time_part") == time_part)
                    .where(C("diaSourceId") == source_id.diaSourceId)
                )
            statements.append(context.stmt_factory.with_params(update, prepare=True))

            if context.schema.replication_enabled:
                update_records.append(
                    ApdbWithdrawDiaSourceRecord(
                        diaSourceId=source_id.diaSourceId,
                        ra=source_id.ra,
                        dec=source_id.dec,
                        midpointMjdTai=source_id.midpointMjdTai,
                        update_time_ns=current_time_ns,
                        update_order=update_order,
                        timeWithdrawnMjdTai=float(timeWithdrawn.tai.mjd),
                    )
                )
                update_order += 1

        with self._timer("update_time", tags={"table": "DiaSource", "method": "withdrawDiaSources"}) as timer:
            execute_concurrent(context.session, statements, execution_profile="write")
            timer.add_values(num_queries=len(statements))

        if update_records:
            replica_chunk = ReplicaChunk.make_replica_chunk(current_time, config.replica_chunk_seconds)
            self._storeUpdateRecords(update_records, replica_chunk, store_chunk=True)

    def withdrawDiaForcedSources(
        self,
        diaForcedSourceIds: Iterable[DiaForcedSourceId],
        *,
        timeWithdrawn: astropy.time.Time | None = None,
    ) -> None:
        # docstring is inherited from a base class
        context = self._context
        config = context.config

        def _fsrc_id(fsource: Any) -> tuple[int, int, int]:
            return (fsource.diaObjectId, fsource.visit, fsource.detector)

        if timeWithdrawn is None:
            timeWithdrawn = self._current_time()
        time_value = self._timestamp_column_value(timeWithdrawn)
        column_name = self._timestamp_column_name("time_withdrawn")

        diaForcedSourceIds = list(diaForcedSourceIds)
        fsource_keys = {_fsrc_id(source) for source in diaForcedSourceIds}

        found_fsources = self._get_diaforcedsource_data(
            diaForcedSourceIds, "apdb_part", "ra", "dec", "midpointMjdTai", column_name
        )

        found_keys = {_fsrc_id(row) for row in found_fsources}
        if missing_ids := (fsource_keys - found_keys):
            raise LookupError(f"Some source IDs were not found in DiaForcedSource table: {missing_ids}")

        statements: list[tuple] = []
        update_records = []
        update_order = 0
        current_time = self._current_time()
        current_time_ns = int(current_time.unix_tai * 1e9)

        for source_row in found_fsources:
            # Ignore sources already withdrawn.
            if getattr(source_row, column_name) is not None:
                continue

            apdb_part = source_row.apdb_part
            time_part = context.partitioner.time_partition(source_row.midpointMjdTai)

            if config.partitioning.time_partition_tables:
                table_name = context.schema.tableName(ApdbTables.DiaForcedSource, time_part)
                update = (
                    Update(self._keyspace, table_name)
                    .values(C(column_name).update(time_value))
                    .where(C("apdb_part") == apdb_part)
                    .where(C("diaObjectId") == source_row.diaObjectId)
                    .where(C("visit") == source_row.visit)
                    .where(C("detector") == source_row.detector)
                )
            else:
                table_name = context.schema.tableName(ApdbTables.DiaForcedSource)
                update = (
                    Update(self._keyspace, table_name)
                    .values(C(column_name).update(time_value))
                    .where(C("apdb_part") == apdb_part)
                    .where(C("apdb_time_part") == time_part)
                    .where(C("diaObjectId") == source_row.diaObjectId)
                    .where(C("visit") == source_row.visit)
                    .where(C("detector") == source_row.detector)
                )
            statements.append(context.stmt_factory.with_params(update, prepare=True))

            if context.schema.replication_enabled:
                update_records.append(
                    ApdbWithdrawDiaForcedSourceRecord(
                        diaObjectId=source_row.diaObjectId,
                        visit=source_row.visit,
                        detector=source_row.detector,
                        ra=source_row.ra,
                        dec=source_row.dec,
                        midpointMjdTai=source_row.midpointMjdTai,
                        update_time_ns=current_time_ns,
                        update_order=update_order,
                        timeWithdrawnMjdTai=float(timeWithdrawn.tai.mjd),
                    )
                )
                update_order += 1

        if statements:
            with self._timer(
                "update_time", tags={"table": "DiaForcedSource", "method": "withdrawDiaForcedSources"}
            ) as timer:
                execute_concurrent(context.session, statements, execution_profile="write")
                timer.add_values(num_queries=len(statements))

        if update_records:
            replica_chunk = ReplicaChunk.make_replica_chunk(current_time, config.replica_chunk_seconds)
            self._storeUpdateRecords(update_records, replica_chunk, store_chunk=True)

    def countUnassociatedObjects(self) -> int:
        # docstring is inherited from a base class

        # It's too inefficient to implement it for Cassandra in current schema.
        raise NotImplementedError()

    @property
    def schema(self) -> ApdbSchema:
        # docstring is inherited from a base class
        return self._schema

    @property
    def metadata(self) -> ApdbMetadata:
        # docstring is inherited from a base class
        context = self._context
        return context.metadata

    @property
    def admin(self) -> ApdbCassandraAdmin:
        # docstring is inherited from a base class
        return ApdbCassandraAdmin(self)

    def _getSources(
        self,
        region: sphgeom.Region,
        object_ids: Iterable[int] | None,
        mjd_start: float,
        mjd_end: float,
        table_name: ApdbTables,
    ) -> pandas.DataFrame:
        """Return catalog of DiaSource instances given set of DiaObject IDs.

        Parameters
        ----------
        region : `lsst.sphgeom.Region`
            Spherical region.
        object_ids :
            Collection of DiaObject IDs
        mjd_start : `float`
            Lower bound of time interval.
        mjd_end : `float`
            Upper bound of time interval.
        table_name : `ApdbTables`
            Name of the table.

        Returns
        -------
        catalog : `pandas.DataFrame`, or `None`
            Catalog containing DiaSource records. Empty catalog is returned if
            ``object_ids`` is empty.
        """
        context = self._context
        config = context.config

        object_id_set: Set[int] = set()
        if object_ids is not None:
            object_id_set = set(object_ids)
            if len(object_id_set) == 0:
                return self._make_empty_catalog(table_name)

        sp_where, num_sp_part = context.partitioner.spatial_where(region)
        tables, temporal_where = context.partitioner.temporal_where(
            table_name, mjd_start, mjd_end, partitons_range=context.time_partitions_range
        )
        if not tables:
            start = astropy.time.Time(mjd_start, format="mjd", scale="tai")
            end = astropy.time.Time(mjd_end, format="mjd", scale="tai")
            warnings.warn(
                f"Query time range ({start.isot} - {end.isot}) does not overlap database time partitions."
            )

        # We need to exclude extra partitioning columns from result.
        column_names = context.schema.apdbColumnNames(table_name)

        # Build all queries
        statements: list[tuple] = []
        for table in tables:
            query = Select(self._keyspace, table, column_names)
            for clause in QExpr.combine(sp_where, temporal_where):
                statements.append(context.stmt_factory.with_params(query.where(clause), prepare=True))
        _LOG.debug("_getSources %s: #queries: %s", table_name, len(statements))

        with self._timer("select_time", tags={"table": table_name.name, "method": "_getSources"}) as timer:
            table_data_raw = cast(
                ApdbCassandraTableData,
                select_concurrent(
                    context.session,
                    statements,
                    "read_raw_multi",
                    config.connection_config.read_concurrency,
                ),
            )
            catalog = table_data_raw.to_pandas(context.schema._table_schema(table_name))
            timer.add_values(
                row_count_from_db=len(catalog), num_sp_part=num_sp_part, num_queries=len(statements)
            )

            # filter by given object IDs
            if len(object_id_set) > 0:
                catalog = cast(pandas.DataFrame, catalog[catalog["diaObjectId"].isin(object_id_set)])

            # precise filtering on midpointMjdTai
            catalog = cast(pandas.DataFrame, catalog[catalog["midpointMjdTai"] > mjd_start])

            timer.add_values(row_count=len(catalog))

        _LOG.debug("found %d %ss", catalog.shape[0], table_name.name)
        return catalog

    def _storeReplicaChunk(
        self, replica_chunk: ReplicaChunk
    ) -> list[tuple[cassandra.query.Statement, tuple]]:
        context = self._context
        config = context.config

        # Cassandra timestamp uses milliseconds since epoch
        timestamp = int(replica_chunk.last_update_time.unix_tai * 1000)

        # everything goes into a single partition
        partition = 0

        table_name = context.schema.tableName(ExtraTables.ApdbReplicaChunks)

        columns = ["partition", "apdb_replica_chunk", "last_update_time", "unique_id"]
        values = [partition, replica_chunk.id, timestamp, replica_chunk.unique_id]
        if context.has_chunk_sub_partitions:
            columns.append("has_subchunks")
            values.append(True)

        query = Insert(self._keyspace, table_name, columns)
        stmt = context.stmt_factory(query, prepare=True)

        if config.atomic_updates:
            return [(stmt, tuple(values))]
        else:
            context.session.execute(
                stmt,
                values,
                timeout=config.connection_config.write_timeout,
                execution_profile="write",
            )
            return []

    def _queryDiaObjectLastPartitions(self, ids: Iterable[int]) -> Mapping[int, int]:
        """Return existing mapping of diaObjectId to its last partition."""
        context = self._context
        config = context.config

        table_name = context.schema.tableName(ExtraTables.DiaObjectLastToPartition)
        queries = []
        object_count = 0
        for id_chunk in chunk_iterable(ids, 10_000):
            id_chunk_list = tuple(id_chunk)
            query = Select(self._keyspace, table_name, ("diaObjectId", "apdb_part"))
            query = query.where(C("diaObjectId").in_(id_chunk_list))
            queries.append(context.stmt_factory.with_params(query, prepare=False))
            object_count += len(id_chunk_list)

        with self._timer("query_object_last_partitions", tags={"table": table_name}) as timer:
            data = cast(
                ApdbTableData,
                select_concurrent(
                    context.session,
                    queries,
                    "read_raw_multi",
                    config.connection_config.read_concurrency,
                ),
            )
            timer.add_values(object_count=object_count, row_count=len(data.rows()))

        if data.column_names() != ["diaObjectId", "apdb_part"]:
            raise RuntimeError(f"Unexpected column names in query result: {data.column_names()}")

        return {row[0]: row[1] for row in data.rows()}

    def _deleteMovingObjects(self, objs: pandas.DataFrame) -> list[_BoundStatement]:
        """Objects in DiaObjectsLast can move from one spatial partition to
        another. For those objects inserting new version does not replace old
        one, so we need to explicitly remove old versions before inserting new
        ones.
        """
        context = self._context
        config = context.config

        # Extract all object IDs.
        new_partitions = dict(zip(objs["diaObjectId"], objs["apdb_part"]))
        old_partitions = self._queryDiaObjectLastPartitions(objs["diaObjectId"])

        moved_oids: dict[int, tuple[int, int]] = {}
        for oid, old_part in old_partitions.items():
            new_part = new_partitions.get(oid, old_part)
            if new_part != old_part:
                moved_oids[oid] = (old_part, new_part)
        _LOG.debug("DiaObject IDs that moved to new partition: %s", moved_oids)

        all_updates = []
        if moved_oids:
            # Delete old records from DiaObjectLast.
            table_name = context.schema.tableName(ApdbTables.DiaObjectLast)
            query = Delete(self._keyspace, table_name)
            query = query.where('apdb_part = {} AND "diaObjectId" = {}', (-1, -1))
            statement = context.stmt_factory(query, prepare=True)
            queries = []
            for oid, (old_part, _) in moved_oids.items():
                queries.append((statement, (old_part, oid)))
            if config.atomic_updates:
                all_updates += queries
            else:
                with self._timer("delete_object_last", tags={"table": table_name}) as timer:
                    execute_concurrent(context.session, queries, execution_profile="write")
                    timer.add_values(row_count=len(moved_oids))

        # Add all new records to the map.
        table_name = context.schema.tableName(ExtraTables.DiaObjectLastToPartition)
        insert = Insert(self._keyspace, table_name, ("diaObjectId", "apdb_part"))
        statement = context.stmt_factory(insert, prepare=True)

        queries = []
        for oid, new_part in new_partitions.items():
            queries.append((statement, (oid, new_part)))

        if config.atomic_updates:
            all_updates += queries
        else:
            with self._timer("update_object_last_partition", tags={"table": table_name}) as timer:
                execute_concurrent(context.session, queries, execution_profile="write")
                timer.add_values(row_count=len(queries))

        return [_BoundStatement(*item) for item in all_updates]

    def _storeDiaObjects(
        self, objs: pandas.DataFrame, visit_time: astropy.time.Time, replica_chunk: ReplicaChunk | None
    ) -> list[_BoundStatement]:
        """Store catalog of DiaObjects from current visit.

        Parameters
        ----------
        objs : `pandas.DataFrame`
            Catalog with DiaObject records
        visit_time : `astropy.time.Time`
            Time of the current visit.
        replica_chunk : `ReplicaChunk` or `None`
            Replica chunk identifier if replication is configured.

        Returns
        -------
        statements
            List of statements, empty list returned when
            ``config.atomic_updates`` is `False`.
        """
        if len(objs) == 0:
            _LOG.debug("No objects to write to database.")
            return []

        context = self._context
        config = context.config

        updates: list[_BoundStatement] = []

        updates += self._deleteMovingObjects(objs)

        validity_start_column = self._timestamp_column_name("validityStart")
        timestamp = self._timestamp_column_value(visit_time)

        # DiaObjectLast did not have this column in the past.
        extra_columns: dict[str, Any] = {}
        if context.schema.check_column(ApdbTables.DiaObjectLast, validity_start_column):
            extra_columns[validity_start_column] = timestamp

        updates += self._storeObjectsPandas(objs, ApdbTables.DiaObjectLast, extra_columns=extra_columns)

        extra_columns[validity_start_column] = timestamp
        visit_time_part = context.partitioner.time_partition(visit_time)
        time_part: int | None = visit_time_part
        if (time_partitions_range := context.time_partitions_range) is not None:
            self._check_time_partitions([visit_time_part], time_partitions_range)
        if not config.partitioning.time_partition_tables:
            extra_columns["apdb_time_part"] = time_part
            time_part = None

        # Only store DiaObects if not doing replication or explicitly
        # configured to always store them.
        if replica_chunk is None or not config.replica_skips_diaobjects:
            updates += self._storeObjectsPandas(
                objs, ApdbTables.DiaObject, extra_columns=extra_columns, time_part=time_part
            )

        if replica_chunk is not None:
            extra_columns = {"apdb_replica_chunk": replica_chunk.id, validity_start_column: timestamp}
            table = ExtraTables.DiaObjectChunks
            if context.has_chunk_sub_partitions:
                table = ExtraTables.DiaObjectChunks2
                # Use a random number for a second part of partitioning key so
                # that different clients could wrtite to different partitions.
                # This makes it not exactly reproducible.
                extra_columns["apdb_replica_subchunk"] = random.randrange(config.replica_sub_chunk_count)
            updates += self._storeObjectsPandas(objs, table, extra_columns=extra_columns)

        # Store copy of the records in dedup table.
        if context.has_dedup_table:
            table = ExtraTables.DiaObjectDedup
            extra_columns = {
                "dedup_part": random.randrange(config.partitioning.num_part_dedup),
                validity_start_column: timestamp,
            }
            updates += self._storeObjectsPandas(objs, table, extra_columns=extra_columns)

        return updates

    def _storeDiaSources(
        self,
        table_name: ApdbTables,
        sources: pandas.DataFrame,
        replica_chunk: ReplicaChunk | None,
    ) -> tuple[int | None, list[_BoundStatement]]:
        """Store catalog of DIASources or DIAForcedSources from current visit.

        Parameters
        ----------
        table_name : `ApdbTables`
            Table where to store the data.
        sources : `pandas.DataFrame`
            Catalog containing DiaSource records
        visit_time : `astropy.time.Time`
            Time of the current visit.
        replica_chunk : `ReplicaChunk` or `None`
            Replica chunk identifier if replication is configured.

        Returns
        -------
        subchunk : `int` or `None`
            Subchunk number for resulting replica data, `None` if relication is
            not enabled ot subchunking is not enabled.
        statements
            List of statements, empty list returned when
            ``config.atomic_updates`` is `False`.
        """
        context = self._context
        config = context.config

        updates: list[_BoundStatement] = []

        # Time partitioning has to be based on midpointMjdTai, not visit_time
        # as visit_time is not really a visit time.
        tp_sources = sources.copy(deep=False)
        tp_sources["apdb_time_part"] = tp_sources["midpointMjdTai"].apply(context.partitioner.time_partition)
        if (time_partitions_range := context.time_partitions_range) is not None:
            self._check_time_partitions(tp_sources["apdb_time_part"], time_partitions_range)
        extra_columns: dict[str, Any] = {}
        if not config.partitioning.time_partition_tables:
            updates += self._storeObjectsPandas(tp_sources, table_name)
        else:
            # Group by time partition
            partitions = set(tp_sources["apdb_time_part"])
            if len(partitions) == 1:
                # Single partition - just save the whole thing.
                time_part = partitions.pop()
                updates += self._storeObjectsPandas(sources, table_name, time_part=time_part)
            else:
                # group by time partition.
                for time_part, sub_frame in tp_sources.groupby(by="apdb_time_part"):
                    sub_frame = sub_frame.drop(columns="apdb_time_part")
                    updates += self._storeObjectsPandas(sub_frame, table_name, time_part=time_part)

        subchunk: int | None = None
        if replica_chunk is not None:
            extra_columns = {"apdb_replica_chunk": replica_chunk.id}
            if context.has_chunk_sub_partitions:
                subchunk = random.randrange(config.replica_sub_chunk_count)
                extra_columns["apdb_replica_subchunk"] = subchunk
                if table_name is ApdbTables.DiaSource:
                    extra_table = ExtraTables.DiaSourceChunks2
                else:
                    extra_table = ExtraTables.DiaForcedSourceChunks2
            else:
                if table_name is ApdbTables.DiaSource:
                    extra_table = ExtraTables.DiaSourceChunks
                else:
                    extra_table = ExtraTables.DiaForcedSourceChunks
            updates += self._storeObjectsPandas(sources, extra_table, extra_columns=extra_columns)

        return subchunk, updates

    def _check_time_partitions(
        self, partitions: Iterable[int], time_partitions_range: ApdbCassandraTimePartitionRange
    ) -> None:
        """Check that time partitons for new data actually exist.

        Parameters
        ----------
        partitions : `~collections.abc.Iterable` [`int`]
            Time partitions for new data.
        time_partitions_range : `ApdbCassandraTimePartitionRange`
            Currrent time partition range.
        """
        partitions = set(partitions)
        min_part = min(partitions)
        max_part = max(partitions)
        if min_part < time_partitions_range.start or max_part > time_partitions_range.end:
            raise ValueError(
                "Attempt to store data for time partitions that do not yet exist. "
                f"Partitons for new records: {min_part}-{max_part}. "
                f"Database partitons: {time_partitions_range.start}-{time_partitions_range.end}."
            )
        # Make a noise when writing to the last partition.
        if max_part == time_partitions_range.end:
            warnings.warn(
                "Writing into the last temporal partition. Partition range needs to be extended soon.",
                stacklevel=3,
            )

    def _storeDiaSourcesPartitions(
        self,
        sources: pandas.DataFrame,
        visit_time: astropy.time.Time,
        replica_chunk: ReplicaChunk | None,
        subchunk: int | None,
    ) -> list[_BoundStatement]:
        """Store mapping of diaSourceId to its partitioning values.

        Parameters
        ----------
        sources : `pandas.DataFrame`
            Catalog containing DiaSource records
        visit_time : `astropy.time.Time`
            Time of the current visit.
        replica_chunk : `ReplicaChunk` or `None`
            Replication chunk, or `None` when replication is disabled.
        subchunk : `int` or `None`
            Replication sub-chunk, or `None` when replication is disabled or
            sub-chunking is not used.

        Returns
        -------
        statements
            List of statements, empty list returned when
            ``config.atomic_updates`` is `False`.
        """
        context = self._context

        id_map = cast(pandas.DataFrame, sources[["diaSourceId", "apdb_part"]])
        extra_columns = {
            "apdb_time_part": context.partitioner.time_partition(visit_time),
            "apdb_replica_chunk": replica_chunk.id if replica_chunk is not None else None,
        }
        if context.has_chunk_sub_partitions:
            extra_columns["apdb_replica_subchunk"] = subchunk

        return self._storeObjectsPandas(
            id_map, ExtraTables.DiaSourceToPartition, extra_columns=extra_columns, time_part=None
        )

    def _storeObjectsPandas(
        self,
        records: pandas.DataFrame,
        table_name: ApdbTables | ExtraTables,
        extra_columns: Mapping | None = None,
        time_part: int | None = None,
    ) -> list[_BoundStatement]:
        """Store generic objects.

        Takes Pandas catalog and stores a bunch of records in a table.

        Parameters
        ----------
        records : `pandas.DataFrame`
            Catalog containing object records
        table_name : `ApdbTables`
            Name of the table as defined in APDB schema.
        extra_columns : `dict`, optional
            Mapping (column_name, column_value) which gives fixed values for
            columns in each row, overrides values in ``records`` if matching
            columns exist there.
        time_part : `int`, optional
            If not `None` then insert into a per-partition table.

        Returns
        -------
        statements
            List of statements, empty list returned when
            ``config.atomic_updates`` is `False`.

        Notes
        -----
        If Pandas catalog contains additional columns not defined in table
        schema they are ignored. Catalog does not have to contain all columns
        defined in a table, but partition and clustering keys must be present
        in a catalog or ``extra_columns``.
        """
        context = self._context
        config = context.config

        # use extra columns if specified
        if extra_columns is None:
            extra_columns = {}
        extra_fields = list(extra_columns.keys())

        # Fields that will come from dataframe.
        df_fields = [column for column in records.columns if column not in extra_fields]

        column_map = context.schema.getColumnMap(table_name)
        # list of columns (as in felis schema)
        fields = [column_map[field].name for field in df_fields if field in column_map]
        fields += extra_fields

        # check that all partitioning and clustering columns are defined
        partition_columns = context.schema.partitionColumns(table_name)
        required_columns = partition_columns + context.schema.clusteringColumns(table_name)
        missing_columns = [column for column in required_columns if column not in fields]
        if missing_columns:
            raise ValueError(f"Primary key columns are missing from catalog: {missing_columns}")

        batch_size = self._batch_size(table_name)

        # Multi-partition batches are problematic in general, so we want to
        # group records in a batch by their partition key.
        values_by_key: dict[tuple, list[list]] = defaultdict(list)
        for rec in records.itertuples(index=False):
            values = []
            partitioning_values: dict[str, Any] = {}
            for field in df_fields:
                if field not in column_map:
                    continue
                value = getattr(rec, field)
                if column_map[field].datatype is felis.datamodel.DataType.timestamp:
                    if isinstance(value, pandas.Timestamp):
                        value = value.to_pydatetime()
                    elif value is pandas.NaT:
                        value = None
                    else:
                        # Assume it's seconds since epoch, Cassandra
                        # datetime is in milliseconds
                        value = int(value * 1000)
                value = literal(value)
                values.append(UNSET_VALUE if value is None else value)
                if field in partition_columns:
                    partitioning_values[field] = value
            for field in extra_fields:
                value = literal(extra_columns[field])
                values.append(UNSET_VALUE if value is None else value)
                if field in partition_columns:
                    partitioning_values[field] = value

            key = tuple(partitioning_values[field] for field in partition_columns)
            values_by_key[key].append(values)

        table = context.schema.tableName(table_name, time_part)

        query = Insert(self._keyspace, table, fields)
        statement = context.stmt_factory(query, prepare=True)
        # Cassandra has 64k limit on batch size, normally that should be
        # enough but some tests generate too many forced sources.
        if config.atomic_updates:
            queries = []
            for key_values in values_by_key.values():
                queries += [_BoundStatement(statement, tuple(values)) for values in key_values]
            return queries
        else:
            batches = []
            batch_sizes = []
            for key_values in values_by_key.values():
                for values_chunk in chunk_iterable(key_values, batch_size):
                    batch = cassandra.query.BatchStatement()
                    batch_size = 0
                    for row_values in values_chunk:
                        bound_stmt = _BoundStatement(statement, row_values)
                        batch.add(bound_stmt.statement)
                        batch_size += bound_stmt.size
                    batches.append((batch, None))
                    batch_sizes.append(batch_size)
                    assert batch.routing_key is not None and batch.keyspace is not None

            _LOG.debug("%s: will store %d records", context.schema.tableName(table_name), records.shape[0])
            with self._timer(
                "insert_time", tags={"table": table_name.name, "method": "_storeObjectsPandas"}
            ) as timer:
                execute_concurrent(context.session, batches, execution_profile="write")
                timer.add_values(
                    row_count=len(records),
                    num_batches=len(batches),
                    max_batch_size=max(batch_sizes),
                    sum_size=sum(batch_sizes),
                )
            return []

    def _storeUpdateRecords(
        self, records: Iterable[ApdbUpdateRecord], chunk: ReplicaChunk, *, store_chunk: bool = False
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

        Raises
        ------
        TypeError
            Raised if replication is not enabled for this instance.
        """
        context = self._context
        config = context.config

        if not context.schema.replication_enabled:
            raise TypeError("Replication is not enabled for this APDB instance.")

        chunk_inserts = []
        if store_chunk:
            chunk_inserts = self._storeReplicaChunk(chunk)

        apdb_replica_chunk = chunk.id
        # Do not use unique_if from ReplicaChunk as it could be reused in
        # multiple calls to this method.
        update_unique_id = uuid.uuid4()

        rows = []
        for record in records:
            rows.append(
                [
                    apdb_replica_chunk,
                    record.update_time_ns,
                    record.update_order,
                    update_unique_id,
                    record.to_json(),
                ]
            )
        columns = [
            "apdb_replica_chunk",
            "update_time_ns",
            "update_order",
            "update_unique_id",
            "update_payload",
        ]
        if context.has_chunk_sub_partitions:
            subchunk = random.randrange(config.replica_sub_chunk_count)
            for row in rows:
                row.append(subchunk)
            columns.append("apdb_replica_subchunk")

        table_name = context.schema.tableName(ExtraTables.ApdbUpdateRecordChunks)
        query = Insert(self._keyspace, table_name, columns)
        stmt = context.stmt_factory(query)
        queries = chunk_inserts + [(stmt, tuple(row)) for row in rows]

        with self._timer("store_update_record", tags={"table": table_name}) as timer:
            execute_concurrent(context.session, queries, execution_profile="write")
            timer.add_values(row_count=len(queries))

    def _add_apdb_part(self, df: pandas.DataFrame) -> pandas.DataFrame:
        """Calculate spatial partition for each record and add it to a
        DataFrame.

        Parameters
        ----------
        df : `pandas.DataFrame`
            DataFrame which has to contain ra/dec columns, names of these
            columns are defined by configuration ``ra_dec_columns`` field.

        Returns
        -------
        df : `pandas.DataFrame`
            DataFrame with ``apdb_part`` column which contains pixel index
            for ra/dec coordinates.

        Notes
        -----
        This overrides any existing column in a DataFrame with the same name
        (``apdb_part``). Original DataFrame is not changed, copy of a DataFrame
        is returned.
        """
        context = self._context
        config = context.config

        # Calculate pixelization index for every record.
        apdb_part = np.zeros(df.shape[0], dtype=np.int64)
        ra_col, dec_col = config.ra_dec_columns
        for i, (ra, dec) in enumerate(zip(df[ra_col], df[dec_col])):
            idx = context.partitioner.pixel(ra, dec)
            apdb_part[i] = idx
        df = df.copy()
        df["apdb_part"] = apdb_part
        return df

    def _make_empty_catalog(self, table_name: ApdbTables) -> pandas.DataFrame:
        """Make an empty catalog for a table with a given name.

        Parameters
        ----------
        table_name : `ApdbTables`
            Name of the table.

        Returns
        -------
        catalog : `pandas.DataFrame`
            An empty catalog.
        """
        table = self.schema.tableSchemas[table_name]

        data = {columnDef.name: pandas.Series(dtype=columnDef.pandas_type) for columnDef in table.columns}
        return pandas.DataFrame(data)

    def _fix_input_timestamps(self, df: pandas.DataFrame) -> pandas.DataFrame:
        """Update timestamp columns in input DataFrame to be naive datetime
        type.

        Clients may or may not generate aware timestamps, code in this class
        assumes that timestamps are naive, so we convert them to UTC and
        drop timezone.
        """
        # Find all columns with aware timestamps.
        columns = [column for column, dtype in df.dtypes.items() if isinstance(dtype, pandas.DatetimeTZDtype)]
        for column in columns:
            # tz_convert(None) will convert to UTC and drop timezone.
            df[column] = df[column].dt.tz_convert(None)
        return df

    def _batch_size(self, table: ApdbTables | ExtraTables) -> int:
        """Calculate batch size based on config parameters."""
        context = self._context
        config = context.config

        # Cassandra limit on number of statements in a batch is 64k.
        batch_size = 65_535
        if 0 < config.batch_statement_limit < batch_size:
            batch_size = config.batch_statement_limit
        if config.batch_size_limit > 0:
            # The purpose of this limit is to try not to exceed batch size
            # threshold which is set on server side. Cassandra wire protocol
            # for prepared queries (and batches) only sends column values with
            # an additional 4 bytes per value specifying size. Value is not
            # included for NULL or NOT_SET values, but the size is always
            # there. There is additional small per-query overhead, which we
            # ignore.
            row_size = context.schema.table_row_size(table)
            row_size += 4 * len(context.schema.getColumnMap(table))
            batch_size = min(batch_size, (config.batch_size_limit // row_size) + 1)
        return batch_size

    def _make_batches(
        self, regular_updates: list[_BoundStatement], fsources_updates: list[_BoundStatement]
    ) -> Iterator[tuple[cassandra.query.BatchStatement, int]]:
        """Make batch stetement out of the lists of bound statement, taking
        into account limits on batch size.
        """
        context = self._context
        config = context.config

        # Cassandra limit on number of statements in a batch is 64k.
        count_limit = 65_535
        if 0 < config.batch_statement_limit < count_limit:
            count_limit = config.batch_statement_limit

        def _statement_chunks(
            statements: list[_BoundStatement],
        ) -> Iterator[tuple[list[_BoundStatement], int]]:
            stmts: list[_BoundStatement] = []
            current_size = 0
            for stmt in statements:
                stmt_size = stmt.size
                if current_size + stmt_size > config.batch_size_limit or len(stmts) >= count_limit:
                    assert stmts, "expect one or more statements here"
                    yield stmts, current_size
                    stmts = []
                    current_size = 0

                stmts.append(stmt)
                current_size += stmt_size

            if stmts:
                yield stmts, current_size

        regular_batches = list(_statement_chunks(regular_updates))
        fsources_batches = list(_statement_chunks(fsources_updates))

        # See if then can go into a single batch.
        if (
            len(regular_batches) == 1
            and len(fsources_batches) == 1
            and len(regular_batches[0][0]) + len(fsources_batches[0][0]) <= count_limit
            and regular_batches[0][1] + fsources_batches[0][1] < config.batch_size_limit
        ):
            # Merge into one list.
            statements_list = [
                (
                    regular_batches[0][0] + fsources_batches[0][0],
                    regular_batches[0][1] + fsources_batches[0][1],
                )
            ]
        else:
            statements_list = regular_batches + fsources_batches

        for statements, batch_size in statements_list:
            batch = cassandra.query.BatchStatement()
            for stmt in statements:
                batch.add(stmt.statement)
            yield batch, batch_size

    def _group_dia_objects_by_partition(
        self, partitioner: Partitioner, objects: list[DiaObjectId], pad_arcsec: float
    ) -> Mapping[int, list[int]]:
        """Group DiaObjects by partition.

        Parameters
        ----------
        partitioner : `Partitioner`
            Objects which knows how to partition things.
        objects : `list` [`DiaObjectId`]
            Collection of objects to partition.
        pad_arcsec : `float`
            Additional padding around object position.

        Returns
        -------
        grouped_objects
            Mapping of spatial patition ID to list ob object IDs that it
            contains. Some objects may belong to more than one partition.
        """
        partitioned_object_ids: dict[int, list[int]] = defaultdict(list)
        for obj_id in objects:
            partitions = partitioner.pixelization.circle_pixels(obj_id.ra, obj_id.dec, pad_arcsec)
            for pixel in partitions:
                partitioned_object_ids[pixel].append(obj_id.diaObjectId)
        return partitioned_object_ids

    def _timestamp_column_name(self, column: str) -> str:
        """Return column name before/after schema migration to MJD TAI."""
        return self._schema.timestamp_column_name(column)

    def _timestamp_column_value(self, time: astropy.time.Time) -> float | int:
        """Return column value before/after schema migration to MJD TAI."""
        if self._schema.has_mjd_timestamps:
            return float(time.tai.mjd)
        else:
            return int(time.datetime.astimezone(tz=datetime.UTC).timestamp() * 1000)

    def _get_diasource_data(self, source_ids: Iterable[DiaSourceId], *columns: str) -> list:
        """Select records from DiaSource table by diaSourceId and return all
        records as a list of named tuples.
        """
        context = self._context
        config = context.config
        partitioner = context.partitioner

        columns = ("diaSourceId",) + columns

        # Allow some uncertainty for coordinates and time when calculating
        # partitions.
        statements: list[tuple] = []
        pad_arcsec = 1.0
        pad_time_day = 10 / (24 * 3600)
        for source_id in source_ids:
            center = sphgeom.UnitVector3d(sphgeom.LonLat.fromDegrees(source_id.ra, source_id.dec))
            region = sphgeom.Circle(center, sphgeom.Angle.fromDegrees(pad_arcsec / 3600.0))
            spatial_where, _ = partitioner.spatial_where(region)

            tables, temporal_where = partitioner.temporal_where(
                ApdbTables.DiaSource,
                source_id.midpointMjdTai - pad_time_day,
                source_id.midpointMjdTai + pad_time_day,
                partitons_range=context.time_partitions_range,
                query_per_time_part=True,
            )

            id_where = QExpr('"diaSourceId" = {}', (source_id.diaSourceId,))

            for table in tables:
                query = Select(self._keyspace, table, columns)
                for clause in QExpr.combine(spatial_where, temporal_where, extra=id_where):
                    statements.append(context.stmt_factory.with_params(query.where(clause), prepare=True))

        with self._timer(
            "select_time", tags={"table": "DiaSource", "method": "_get_diasource_data"}
        ) as timer:
            result = cast(
                list[tuple],
                select_concurrent(
                    context.session,
                    statements,
                    "read_named_tuples",
                    config.connection_config.read_concurrency,
                ),
            )
            timer.add_values(row_count=len(result), num_queries=len(statements))

        return result

    def _get_diaforcedsource_data(self, source_ids: Iterable[DiaForcedSourceId], *columns: str) -> list:
        """Select records from DiaForcedSource table by (diaObjectId, visit,
        detector) and return all records as a list of named tuples.
        """
        context = self._context
        config = context.config
        partitioner = context.partitioner

        columns = ("diaObjectId", "visit", "detector") + columns

        # Allow some uncertainty for coordinates and time when calculating
        # partitions.
        statements: list[tuple] = []
        pad_arcsec = 1.0
        pad_time_day = 10 / (24 * 3600)
        for source_id in source_ids:
            center = sphgeom.UnitVector3d(sphgeom.LonLat.fromDegrees(source_id.ra, source_id.dec))
            region = sphgeom.Circle(center, sphgeom.Angle.fromDegrees(pad_arcsec / 3600.0))
            spatial_where, _ = partitioner.spatial_where(region)

            tables, temporal_where = partitioner.temporal_where(
                ApdbTables.DiaForcedSource,
                source_id.midpointMjdTai - pad_time_day,
                source_id.midpointMjdTai + pad_time_day,
                partitons_range=context.time_partitions_range,
                query_per_time_part=True,
            )

            id_where = (
                (C("diaObjectId") == source_id.diaObjectId)
                & (C("visit") == source_id.visit)
                & (C("detector") == source_id.detector)
            )

            for table in tables:
                query = Select(self._keyspace, table, columns)
                for clause in QExpr.combine(spatial_where, temporal_where, extra=id_where):
                    statements.append(context.stmt_factory.with_params(query.where(clause), prepare=True))

        with self._timer(
            "select_time", tags={"table": "DiaForcedSource", "method": "_get_diaforcedsource_data"}
        ) as timer:
            result = cast(
                list[tuple],
                select_concurrent(
                    context.session,
                    statements,
                    "read_named_tuples",
                    config.connection_config.read_concurrency,
                ),
            )
            timer.add_values(row_count=len(result), num_queries=len(statements))

        return result

    def _get_diaobject_data(self, object_ids: Iterable[DiaObjectId], *columns: str) -> list:
        """Select records from DiaObjectLast table by diaObjectId and return
        all records as a list of named tuples.
        """
        context = self._context
        config = context.config
        partitioner = context.partitioner

        table_name = context.schema.tableName(ApdbTables.DiaObjectLast)
        columns = ("diaObjectId",) + columns

        # Allow some uncertainty for coordinates when calculating partitions.
        pad_arcsec = 1.0
        ids_by_partition = defaultdict(list)
        for object_id in object_ids:
            pixels = partitioner.pixelization.circle_pixels(object_id.ra, object_id.dec, pad_arcsec)
            for pixel in pixels:
                ids_by_partition[pixel].append(object_id.diaObjectId)

        statements: list[tuple] = []
        for apdb_part, diaObjectIds in ids_by_partition.items():
            query = Select(self._keyspace, table_name, columns)
            query = query.where(C("apdb_part") == apdb_part)
            query = query.where(C("diaObjectId").in_(diaObjectIds))
            statements.append(context.stmt_factory.with_params(query, prepare=False))

        with self._timer(
            "select_time", tags={"table": "DiaObjectLast", "method": "_get_diaobject_data"}
        ) as timer:
            result = cast(
                list[tuple],
                select_concurrent(
                    context.session,
                    statements,
                    "read_named_tuples",
                    config.connection_config.read_concurrency,
                ),
            )
            timer.add_values(row_count=len(result), num_queries=len(statements))

        return result

    def _fix_null_columns(self, table: ApdbTables, df: pandas.DataFrame) -> None:
        """For non-null columns replace NULL values with column defaults.

        When new non-null columns are added to the schema we do not populate
        values for existing records. Instead when reading old data back we
        fill NULLs with the defaults. The dataflame is updated in-place.
        """
        # Find all non-null columns  which also have default values defined.
        table_schema = self._schema.tableSchemas[table]
        defaults = {
            column.name: column.value
            for column in table_schema.columns
            if not column.nullable and column.value is not None
        }
        if defaults:
            df.fillna(defaults, inplace=True)
