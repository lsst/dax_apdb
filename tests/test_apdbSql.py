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

"""Unit test for Apdb class."""

import gc
import os
import shutil
import tempfile
import time
import unittest
from contextlib import closing
from typing import Any
from unittest.mock import patch

import felis.datamodel
import sqlalchemy

import lsst.utils.tests
from lsst.dax.apdb import (
    Apdb,
    ApdbConfig,
    ApdbReplica,
    ApdbTables,
    ApdbUpdateRecord,
    IncompatibleVersionError,
    ReplicaChunk,
)
from lsst.dax.apdb.pixelization import Pixelization
from lsst.dax.apdb.sql import ApdbSql, ApdbSqlConfig
from lsst.dax.apdb.tests import ApdbSchemaUpdateTest, ApdbTest
from lsst.dax.apdb.tests.data_factory import makeObjectCatalog
from lsst.dax.apdb.tests.utils import modified_environment

try:
    import testing.postgresql
except ImportError:
    testing = None

TEST_SCHEMA = os.path.join(os.path.abspath(os.path.dirname(__file__)), "config/schema-apdb.yaml")
TEST_SCHEMA_SSO = os.path.join(os.path.abspath(os.path.dirname(__file__)), "config/schema-sso.yaml")
# Schema that uses `datetime` for timestamps and combines APDB and SSP.
TEST_SCHEMA_DT = os.path.join(os.path.abspath(os.path.dirname(__file__)), "config/schema-datetime.yaml")


class ApdbSQLTest(ApdbTest):
    """A common base class for SQL APDB tests."""

    dia_object_index: str

    def make_instance(self, **kwargs: Any) -> ApdbConfig:
        """Create database and return its config."""
        kw = {
            "schema_file": TEST_SCHEMA,
            "ss_schema_file": TEST_SCHEMA_SSO,
            "dia_object_index": self.dia_object_index,
            "enable_replica": self.enable_replica,
        }
        kw.update(kwargs)
        return ApdbSql.init_database(**kw)  # type: ignore[arg-type]

    def getDiaObjects_table(self) -> ApdbTables:
        """Return type of table returned from getDiaObjects method."""
        return ApdbTables.DiaObject

    def pixelization(self, config: ApdbConfig) -> Pixelization:
        """Return pixelization used by implementation."""
        assert isinstance(config, ApdbSqlConfig), "Only expect ApdbSqlConfig here"
        return Pixelization("htm", config.pixelization.htm_level, config.pixelization.htm_max_ranges)

    def test_connection_timeout(self) -> None:
        """Test that setting connection timeout does not break things."""
        config = self.make_instance()
        assert isinstance(config, ApdbSqlConfig), "Only expect ApdbSqlConfig here"
        config.connection_config.connection_timeout = 60.0
        with closing(Apdb.from_config(config)):
            pass

    def store_update_records(self, apdb: Apdb, records: list[ApdbUpdateRecord], chunk: ReplicaChunk) -> None:
        # Docstring inherited.
        assert isinstance(apdb, ApdbSql), "Expecting ApdbSql instance"
        apdb._storeUpdateRecords(records, chunk, store_chunk=True)

    def _count_after_reset_dedup(self, count_before: int) -> int:
        return count_before


class ApdbSQLiteTestCase(ApdbSQLTest, unittest.TestCase):
    """A test case for ApdbSql class using SQLite backend."""

    fsrc_requires_id_list = True
    dia_object_index = "baseline"
    use_mjd = True

    def setUp(self) -> None:
        self.tempdir = tempfile.mkdtemp()
        self.db_url = f"sqlite:///{self.tempdir}/apdb.sqlite3"

    def tearDown(self) -> None:
        shutil.rmtree(self.tempdir, ignore_errors=True)

    def make_instance(self, **kwargs: Any) -> ApdbConfig:
        return super().make_instance(db_url=self.db_url, **kwargs)


class ApdbSQLiteDatetimeTestCase(ApdbSQLTest, unittest.TestCase):
    """A test case for ApdbSql class using SQLite backend and schema with
    timestamps in TAI MJD.
    """

    fsrc_requires_id_list = True
    dia_object_index = "baseline"
    use_mjd = False

    def setUp(self) -> None:
        self.tempdir = tempfile.mkdtemp()
        self.db_url = f"sqlite:///{self.tempdir}/apdb.sqlite3"

    def tearDown(self) -> None:
        shutil.rmtree(self.tempdir, ignore_errors=True)

    def make_instance(self, **kwargs: Any) -> ApdbConfig:
        if "schema_file" in kwargs:
            return super().make_instance(db_url=self.db_url, **kwargs)
        else:
            return super().make_instance(db_url=self.db_url, schema_file=TEST_SCHEMA_DT, **kwargs)


class ApdbSQLiteTestCaseLastObject(ApdbSQLiteTestCase):
    """A test case for ApdbSql class using SQLite backend and DiaObjectLast
    table.
    """

    dia_object_index = "last_object_table"

    def getDiaObjects_table(self) -> ApdbTables:
        """Return type of table returned from getDiaObjects method."""
        return ApdbTables.DiaObjectLast


class ApdbSQLiteTestCasePixIdIovIndex(ApdbSQLiteTestCase):
    """A test case for ApdbSql class using SQLite backend with pix_id_iov
    indexing.
    """

    dia_object_index = "pix_id_iov"


class ApdbSQLiteTestCaseReplica(ApdbSQLiteTestCase):
    """Test case for ApdbSql class using SQLite backend with replica tables."""

    enable_replica = True
    meta_row_count = 4

    def test_replica_chunk_time(self) -> None:
        """Test that time of a chunk does not depend on a local time zone."""
        config = self.make_instance()
        with closing(Apdb.from_config(config)) as apdb:
            apdb.store(self.visit_time, makeObjectCatalog(self.make_region(), 1))

        # Reset local time zone after the environment is restored.
        self.addCleanup(time.tzset)
        for tz in ("UTC", "America/Santiago", "Asia/Tokyo"):
            with (
                self.subTest(tz=tz),
                modified_environment(TZ=tz),
                closing(ApdbReplica.from_config(config)) as apdb_replica,
            ):
                time.tzset()
                chunks = apdb_replica.getReplicaChunks()
                assert chunks is not None
                self.assertEqual(len(chunks), 1)
                delta = chunks[0].last_update_time - self.visit_time
                self.assertAlmostEqual(delta.to_value("sec"), 0.0, places=3)


@unittest.skipUnless(testing is not None, "testing.postgresql module not found")
class ApdbPostgresTestCase(ApdbSQLTest, unittest.TestCase):
    """A test case for ApdbSql class using Postgres backend."""

    fsrc_requires_id_list = True
    dia_object_index = "last_object_table"
    postgresql: Any
    enable_replica = True
    meta_row_count = 4
    timestamp_type_name = "datetime64[ns]"

    @classmethod
    def setUpClass(cls) -> None:
        # Create the postgres test server.
        cls.postgresql = testing.postgresql.PostgresqlFactory(cache_initialized_db=True)
        super().setUpClass()

    @classmethod
    def tearDownClass(cls) -> None:
        # Clean up any lingering SQLAlchemy engines/connections
        # so they're closed before we shut down the server.
        gc.collect()
        cls.postgresql.clear_cache()
        super().tearDownClass()

    def setUp(self) -> None:
        self.server = self.postgresql()

    def tearDown(self) -> None:
        self.server = self.postgresql()

    def make_instance(self, **kwargs: Any) -> ApdbConfig:
        return super().make_instance(db_url=self.server.url(), **kwargs)

    def getDiaObjects_table(self) -> ApdbTables:
        """Return type of table returned from getDiaObjects method."""
        return ApdbTables.DiaObjectLast


@unittest.skipUnless(testing is not None, "testing.postgresql module not found")
class ApdbPostgresNamespaceTestCase(ApdbPostgresTestCase):
    """A test case for ApdbSql class using Postgres backend with schema name"""

    # use mixed case to trigger quoting
    namespace = "ApdbSchema"

    def make_instance(self, **kwargs: Any) -> ApdbConfig:
        """Make config class instance used in all tests."""
        return super().make_instance(namespace=self.namespace, **kwargs)


class ApdbSchemaUpdateSQLiteTestCase(ApdbSchemaUpdateTest, unittest.TestCase):
    """A test case for schema updates using SQLite backend."""

    def setUp(self) -> None:
        self.tempdir = tempfile.mkdtemp()
        self.db_url = f"sqlite:///{self.tempdir}/apdb.sqlite3"

    def tearDown(self) -> None:
        shutil.rmtree(self.tempdir, ignore_errors=True)

    def make_instance(self, **kwargs: Any) -> ApdbConfig:
        """Make config class instance used in all tests."""
        kw = {
            "db_url": self.db_url,
            "schema_file": TEST_SCHEMA,
            "ss_schema_file": TEST_SCHEMA_SSO,
        }
        kw.update(kwargs)
        return ApdbSql.init_database(**kw)  # type: ignore[arg-type]

    def add_column(self, apdb: Apdb, table: ApdbTables, column: felis.datamodel.Column) -> None:
        # SQLAlchemy does not have API for adding columns, have to do it
        # manually.
        assert isinstance(apdb, ApdbSql)

        # Few selected types that we support.
        type_names = {
            felis.datamodel.DataType.int: "INT",
            felis.datamodel.DataType.float: "FLOAT",
            felis.datamodel.DataType.double: "DOUBLE",
            felis.datamodel.DataType.string: "TEXT",
        }

        table_name = table.table_name()
        datatype = type_names[column.datatype]
        not_null = "" if column.nullable else "NOT NULL"
        value = "" if column.value is None else column.value
        if isinstance(value, str):
            value = f"'{value}'"
        query = f'ALTER TABLE "{table_name}" ADD COLUMN "{column.name}" {datatype} {not_null}'
        if value:
            query += f" DEFAULT {value}"
        with apdb._engine.begin() as conn:
            conn.execute(sqlalchemy.text(query))


class ApdbSQLiteFromUriTestCase(unittest.TestCase):
    """A test case for instantiating ApdbSql via URI."""

    def setUp(self) -> None:
        self.tempdir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tempdir, ignore_errors=True)
        self.db_url = f"sqlite:///{self.tempdir}/apdb.sqlite3"
        config = ApdbSql.init_database(
            db_url=self.db_url, schema_file=TEST_SCHEMA, ss_schema_file=TEST_SCHEMA_SSO
        )
        # TODO: This will need update when we switch to pydantic configs.
        self.config_path = os.path.join(self.tempdir, "apdb-config.yaml")
        config.save(self.config_path)
        self.bad_config_path = os.path.join(self.tempdir, "not-config.yaml")
        self.index_path = os.path.join(self.tempdir, "apdb-index.yaml")
        with open(self.index_path, "w") as index_file:
            print(f'label1: "{self.config_path}"', file=index_file)
            print(f'"label2/pex_config": "{self.config_path}"', file=index_file)
            print(f'bad-label: "{self.bad_config_path}"', file=index_file)
        # File with incorrect format.
        self.bad_index_path = os.path.join(self.tempdir, "apdb-index-bad.yaml")
        with open(self.bad_index_path, "w") as index_file:
            print(f'label1: ["{self.config_path}"]', file=index_file)
        self.missing_index_path = os.path.join(self.tempdir, "no-apdb-index.yaml")

    def test_make_apdb_from_path(self) -> None:
        """Check that we can make APDB instance from config URI."""
        with closing(Apdb.from_uri(self.config_path)):
            with self.assertRaises(FileNotFoundError):
                Apdb.from_uri(self.bad_config_path)

    def test_make_apdb_from_labels(self) -> None:
        """Check that we can make APDB instance from config URI."""
        # Replace DAX_APDB_INDEX_URI value
        new_env = {"DAX_APDB_INDEX_URI": self.index_path}
        with patch.dict(os.environ, new_env, clear=True):
            with closing(Apdb.from_uri("label:label1")):
                pass
            with closing(Apdb.from_uri("label:label2")):
                pass
            # Label does not exist.
            with self.assertRaises(ValueError):
                Apdb.from_uri("label:not-a-label")
            # Label exists but points to a missing config.
            with self.assertRaises(FileNotFoundError):
                Apdb.from_uri("label:bad-label")

    def test_make_apdb_bad_index(self) -> None:
        """Check what happens when DAX_APDB_INDEX_URI is broken."""
        # envvar is set but empty.
        new_env = {"DAX_APDB_INDEX_URI": ""}
        with patch.dict(os.environ, new_env, clear=True):
            with self.assertRaises(RuntimeError):
                Apdb.from_uri("label:label")

        # envvar is set to something non-existing.
        new_env = {"DAX_APDB_INDEX_URI": self.missing_index_path}
        with patch.dict(os.environ, new_env, clear=True):
            with self.assertRaises(FileNotFoundError):
                Apdb.from_uri("label:label")

        # envvar points to an incorrect file.
        new_env = {"DAX_APDB_INDEX_URI": self.bad_index_path}
        with patch.dict(os.environ, new_env, clear=True):
            with self.assertRaises(TypeError):
                Apdb.from_uri("label:label")

    def test_remove_database_file(self) -> None:
        """Check that SQLite does not try to recreate database after it was
        removed, but config persisted.
        """
        os.unlink(f"{self.tempdir}/apdb.sqlite3")
        with self.assertRaisesRegex(sqlalchemy.exc.OperationalError, "unable to open database file"):
            Apdb.from_uri(self.config_path)

    def test_make_apdb_replica(self) -> None:
        """Check that we can make ApdbReplica instance from config URI."""
        with closing(ApdbReplica.from_uri(self.config_path)):
            pass
        with self.assertRaises(FileNotFoundError):
            Apdb.from_uri(self.bad_config_path)


class ApdbSQLiteVersionCheck(unittest.TestCase):
    """A test case to verify that version check happens before reading
    frozen configuration.
    """

    def setUp(self) -> None:
        self.tempdir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tempdir, ignore_errors=True)
        self.db_url = f"sqlite:///{self.tempdir}/apdb.sqlite3"
        self.config = ApdbSql.init_database(
            db_url=self.db_url, schema_file=TEST_SCHEMA, ss_schema_file=TEST_SCHEMA_SSO
        )

    def test_version_check(self) -> None:
        """Test that version check happens before reading config."""
        with closing(Apdb.from_config(self.config)) as apdb:
            assert isinstance(apdb, ApdbSql)

            # Store incompatible version.
            apdb.metadata.set(ApdbSql.metadataSchemaVersionKey, "99.0.0", force=True)

            # Overwrite frozen config with something that will break.
            apdb.metadata.set(ApdbSql.metadataConfigKey, '{"not_a_config_key": 0}', force=True)

            # Try again.
            with self.assertRaises(IncompatibleVersionError):
                Apdb.from_config(self.config)


class MyMemoryTestCase(lsst.utils.tests.MemoryTestCase):
    """Run file leak tests."""


def setup_module(module: Any) -> None:
    """Configure pytest."""
    lsst.utils.tests.init()


if __name__ == "__main__":
    lsst.utils.tests.init()
    unittest.main()
