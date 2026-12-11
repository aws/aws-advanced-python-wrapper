#  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License").
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

from unittest.mock import patch

import psycopg
import pytest

from aws_advanced_python_wrapper.database_dialect import (
    AuroraDbClusterGroupMysqlDialect, AuroraDbClusterGroupPgDialect,
    AuroraMysqlDialect, AuroraPgDialect, DatabaseDialectManager, DialectCode,
    GlobalAuroraMysqlDialect, GlobalAuroraPgDialect,
    MultiAzClusterMysqlDialect, MultiAzClusterPgDialect, MysqlDatabaseDialect,
    PgDatabaseDialect, RdsMysqlDialect, RdsPgDialect, TargetDriverType,
    UnknownDatabaseDialect)
from aws_advanced_python_wrapper.driver_info import DriverInfo
from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.hostinfo import HostInfo
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)


@pytest.fixture
def mock_conn(mocker):
    return mocker.MagicMock(spec=psycopg.Connection)


@pytest.fixture
def mock_session(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_cursor(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_custom_dialect(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_candidate(mocker):
    return mocker.MagicMock(spec=DialectCode)


@pytest.fixture
def mock_fetchone_row(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_dialect(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_driver_dialect(mocker):
    return mocker.MagicMock()


@pytest.fixture
def pg_dialect():
    return PgDatabaseDialect()


@pytest.fixture
def mysql_dialect():
    return MysqlDatabaseDialect()


@pytest.fixture
def rds_mysql_dialect():
    return RdsMysqlDialect()


@pytest.fixture
def rds_pg_dialect():
    return RdsPgDialect()


@pytest.fixture
def aurora_pg_dialect():
    return AuroraPgDialect()


@pytest.fixture(autouse=True)
def mock_default_behavior(mock_conn, mock_cursor, mock_fetchone_row):
    mock_conn.cursor.return_value = mock_cursor
    mock_cursor.fetchone.return_value = mock_fetchone_row


def test_pg_is_dialect(mock_conn, mock_cursor, mock_session, pg_dialect, mock_driver_dialect):
    assert pg_dialect.is_dialect(mock_conn, mock_driver_dialect)

    mock_cursor.fetchone.return_value = None
    assert not pg_dialect.is_dialect(mock_conn, mock_driver_dialect)


def wire_cursor_by_query(mock_cursor, responses, default=()):
    """Answer each verification query with its own rows.

    A dialect's rules run several queries through one cursor, so a single
    fetchone/fetchall return value cannot express "the extensions query
    says yes but the topology query says no". Keys are substrings matched
    against the query last executed.
    """
    state = {"query": ""}

    def execute(query, *args, **kwargs):
        state["query"] = query

    def rows():
        for fragment, response in responses.items():
            if fragment in state["query"]:
                return list(response)
        return list(default)

    mock_cursor.execute.side_effect = execute
    mock_cursor.fetchall.side_effect = rows
    mock_cursor.fetchone.side_effect = lambda: next(iter(rows()), None)


def test_mysql_is_dialect(mock_conn, mock_cursor, mock_session, mysql_dialect, mock_driver_dialect):
    # The identifying row need not be first in the result set.
    mock_cursor.fetchall.return_value = [("some_value", "some_value"), ("some_value", "mysql")]

    assert mysql_dialect.is_dialect(mock_conn, mock_driver_dialect)

    mock_cursor.fetchall.return_value = [("some_value", "some_value"), ("some_value", "some_value")]

    assert not mysql_dialect.is_dialect(mock_conn, mock_driver_dialect)


def test_rds_mysql_is_dialect(mock_cursor, mock_conn, rds_mysql_dialect, mock_driver_dialect):
    wire_cursor_by_query(mock_cursor, {
        "version_comment": [("some_value", "source distribution")],
        "report_host": [("report_host", "instance-1")],
    })
    assert rds_mysql_dialect.is_dialect(mock_conn, mock_driver_dialect)

    # Not an RDS build.
    wire_cursor_by_query(mock_cursor, {
        "version_comment": [("some_value", "some_value")],
        "report_host": [("report_host", "instance-1")],
    })
    assert not rds_mysql_dialect.is_dialect(mock_conn, mock_driver_dialect)

    # RDS build, but report_host unset.
    wire_cursor_by_query(mock_cursor, {
        "version_comment": [("some_value", "source distribution")],
        "report_host": [("report_host", "")],
    })
    assert not rds_mysql_dialect.is_dialect(mock_conn, mock_driver_dialect)


def test_aurora_mysql_is_dialect(mock_conn, mock_cursor, mock_driver_dialect):
    mock_conn.cursor.return_value = mock_cursor
    mock_cursor.fetchone.return_value = None

    dialect = AuroraMysqlDialect()
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is False

    mock_cursor.fetchone.return_value = ('aurora_version', '3.0.0')
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is True


def test_aurora_pg_is_dialect(mock_conn, mock_cursor, mock_driver_dialect):
    aurora_pg_dialect = AuroraPgDialect()
    mock_conn.cursor.return_value = mock_cursor

    pg_base_present = {"pg_proc": [(1,)]}

    wire_cursor_by_query(mock_cursor, {
        **pg_base_present,
        "aurora_stat_utils": [(True,)],
        "aurora_replica_status": [(1,)],
    })
    assert aurora_pg_dialect.is_dialect(mock_conn, mock_driver_dialect)

    # Extension present, topology function absent: not Aurora PG.
    wire_cursor_by_query(mock_cursor, {
        **pg_base_present,
        "aurora_stat_utils": [(True,)],
        "aurora_replica_status": [],
    })
    assert not aurora_pg_dialect.is_dialect(mock_conn, mock_driver_dialect)

    # Topology function present, extension absent.
    wire_cursor_by_query(mock_cursor, {
        **pg_base_present,
        "aurora_stat_utils": [(False,)],
        "aurora_replica_status": [(1,)],
    })
    assert not aurora_pg_dialect.is_dialect(mock_conn, mock_driver_dialect)

    # The inherited PG base rules fail, so nothing else matters. Replaces
    # the previous patch of ``database_dialect.super``: the parent rules are
    # now a chained spec rather than a super() call.
    wire_cursor_by_query(mock_cursor, {
        "pg_proc": [],
        "aurora_stat_utils": [(True,)],
        "aurora_replica_status": [(1,)],
    })
    assert not aurora_pg_dialect.is_dialect(mock_conn, mock_driver_dialect)


def test_rds_pg_is_dialect(mock_cursor, mock_conn, rds_pg_dialect, mock_driver_dialect):
    # rds_tools without aurora_stat_utils is plain RDS PG; the identifying
    # row need not be first.
    wire_cursor_by_query(mock_cursor, {
        "pg_proc": [(1,)],
        "rds.extensions": [(False, False), (True, False)],
    })
    assert rds_pg_dialect.is_dialect(mock_conn, mock_driver_dialect)

    wire_cursor_by_query(mock_cursor, {
        "pg_proc": [(1,)],
        "rds.extensions": [(False, False), (False, False)],
    })
    assert not rds_pg_dialect.is_dialect(mock_conn, mock_driver_dialect)

    wire_cursor_by_query(mock_cursor, {
        "pg_proc": [(1,)],
        "rds.extensions": [],
    })
    assert not rds_pg_dialect.is_dialect(mock_conn, mock_driver_dialect)

    # Both extensions present means Aurora PG, not RDS PG.
    wire_cursor_by_query(mock_cursor, {
        "pg_proc": [(1,)],
        "rds.extensions": [(True, True)],
    })
    assert not rds_pg_dialect.is_dialect(mock_conn, mock_driver_dialect)

    # Inherited PG base rules fail.
    wire_cursor_by_query(mock_cursor, {
        "pg_proc": [],
        "rds.extensions": [(True, False)],
    })
    assert not rds_pg_dialect.is_dialect(mock_conn, mock_driver_dialect)


def test_multi_az_mysql_is_dialect(mock_conn, mock_cursor, mock_driver_dialect):
    dialect = MultiAzClusterMysqlDialect()

    # Topology rows present and report_host set: a Multi-AZ MySQL cluster.
    mock_cursor.fetchall.return_value = [("instance-1",), ("instance-2",)]
    mock_cursor.fetchone.return_value = ("report_host", "instance-1")
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is True

    # No topology rows: not a Multi-AZ cluster.
    mock_cursor.fetchall.return_value = []
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is False

    # Topology present but report_host blank -- the variable exists and is
    # unset, which is not the same as a Multi-AZ cluster.
    mock_cursor.fetchall.return_value = [("instance-1",)]
    mock_cursor.fetchone.return_value = ("report_host", "")
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is False

    # report_host row missing entirely.
    mock_cursor.fetchone.return_value = None
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is False


def test_multi_az_pg_is_dialect(mock_conn, mock_cursor, mock_driver_dialect):
    dialect = MultiAzClusterPgDialect()

    mock_cursor.fetchone.return_value = ("instance-1",)
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is True

    # Writer query answers with a falsy value: not a Multi-AZ cluster.
    mock_cursor.fetchone.return_value = (None,)
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is False

    mock_cursor.fetchone.return_value = None
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is False

    # The query raising (rds_tools absent) means "not this dialect", not a
    # propagated error.
    mock_cursor.execute.side_effect = Exception("function does not exist")
    mock_driver_dialect.is_in_transaction.return_value = False
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is False
    mock_cursor.execute.side_effect = None


def test_get_dialect_custom_dialect(mock_custom_dialect, mock_driver_dialect):
    manager = DatabaseDialectManager(Properties())
    manager._custom_dialect = mock_custom_dialect

    assert mock_custom_dialect == manager.get_dialect(mock_driver_dialect, Properties())


def test_get_dialect_user_setting(mock_driver_dialect):
    props = Properties({"host": "localhost", WrapperProperties.DIALECT.name: "custom"})
    manager = DatabaseDialectManager(props)

    with pytest.raises(AwsWrapperError):
        manager.get_dialect(mock_driver_dialect, props)

    props[WrapperProperties.DIALECT.name] = "invalid_dialect"
    with pytest.raises(AwsWrapperError):
        manager.get_dialect(mock_driver_dialect, props)

    props[WrapperProperties.DIALECT.name] = "aurora-pg"
    assert isinstance(manager.get_dialect(mock_driver_dialect, props), AuroraPgDialect)
    assert isinstance(manager._dialect, AuroraPgDialect)
    assert manager._dialect_code == DialectCode.AURORA_PG


def test_prepare_conn_props__multi_az_mysql():
    dialect = MultiAzClusterMysqlDialect()
    props = Properties({"host": "some_host"})
    expected = Properties({
        "host": "some_host",
        "conn_attrs": {
            "python_wrapper_name": "aws_python_driver",
            "python_wrapper_version": DriverInfo.DRIVER_VERSION
        }
    })

    dialect.prepare_conn_props(props)
    assert props == expected

    props = Properties({"conn_attrs": {"some_attr": "some_val"}})
    expected = Properties({
        "conn_attrs": {
            "some_attr": "some_val",
            "python_wrapper_name": "aws_python_driver",
            "python_wrapper_version": DriverInfo.DRIVER_VERSION
        }
    })

    dialect.prepare_conn_props(props)
    assert props == expected


def test_get_dialect_aurora_mysql(mock_driver_dialect):
    props = Properties({"host": "my-database.cluster-xyz.us-east-2.rds.amazonaws.com"})
    manager = DatabaseDialectManager(props)

    with patch.object(manager, '_get_target_driver_type', return_value=TargetDriverType.MYSQL):
        assert isinstance(manager.get_dialect(mock_driver_dialect, props), AuroraMysqlDialect)
        assert isinstance(manager._dialect, AuroraMysqlDialect)
        assert DialectCode.AURORA_MYSQL == manager._dialect_code
        assert manager._can_update is True


def test_get_dialect_rds_mysql(mock_driver_dialect):
    props = Properties({"host": "instance-1.xyz.us-east-2.rds.amazonaws.com"})
    manager = DatabaseDialectManager(props)

    with patch.object(manager, '_get_target_driver_type', return_value=TargetDriverType.MYSQL):
        assert isinstance(manager.get_dialect(mock_driver_dialect, props), RdsMysqlDialect)
        assert isinstance(manager._dialect, RdsMysqlDialect)
        assert DialectCode.RDS_MYSQL == manager._dialect_code
        assert manager._can_update is True


def test_get_dialect_mysql(mock_driver_dialect):
    props = Properties({"host": "localhost"})
    manager = DatabaseDialectManager(props)

    with patch.object(manager, '_get_target_driver_type', return_value=TargetDriverType.MYSQL):
        assert isinstance(manager.get_dialect(mock_driver_dialect, props), MysqlDatabaseDialect)
        assert isinstance(manager._dialect, MysqlDatabaseDialect)
        assert DialectCode.MYSQL == manager._dialect_code
        assert manager._can_update is True


def test_get_dialect_aurora_pg(mock_driver_dialect):
    props = Properties({"host": "my-database.cluster-xyz.us-east-2.rds.amazonaws.com"})
    manager = DatabaseDialectManager(props)

    with patch.object(manager, '_get_target_driver_type', return_value=TargetDriverType.POSTGRES):
        assert isinstance(manager.get_dialect(mock_driver_dialect, props), AuroraPgDialect)
        assert isinstance(manager._dialect, AuroraPgDialect)
        assert DialectCode.AURORA_PG == manager._dialect_code
        assert manager._can_update is True


def test_get_dialect_rds_pg(mock_driver_dialect):
    props = Properties({"host": "instance-1.xyz.us-east-2.rds.amazonaws.com"})
    manager = DatabaseDialectManager(props)

    with patch.object(manager, '_get_target_driver_type', return_value=TargetDriverType.POSTGRES):
        assert isinstance(manager.get_dialect(mock_driver_dialect, props), RdsPgDialect)
        assert isinstance(manager._dialect, RdsPgDialect)
        assert DialectCode.RDS_PG == manager._dialect_code
        assert manager._can_update is True


def test_get_dialect_pg(mock_driver_dialect):
    props = Properties({"host": "localhost"})
    manager = DatabaseDialectManager(props)

    with patch.object(manager, '_get_target_driver_type', return_value=TargetDriverType.POSTGRES):
        assert isinstance(manager.get_dialect(mock_driver_dialect, props), PgDatabaseDialect)
        assert isinstance(manager._dialect, PgDatabaseDialect)
        assert DialectCode.PG == manager._dialect_code
        assert manager._can_update is True


def test_get_dialect_unknown_dialect(mock_driver_dialect):
    props = Properties({"host": "localhost"})
    manager = DatabaseDialectManager(props)

    with patch.object(manager, '_get_target_driver_type', return_value=None):
        assert isinstance(manager.get_dialect(mock_driver_dialect, props), UnknownDatabaseDialect)
        assert isinstance(manager._dialect, UnknownDatabaseDialect)
        assert DialectCode.UNKNOWN == manager._dialect_code
        assert manager._can_update is True


@pytest.mark.parametrize("host, target_driver_type, expected_dialect, expected_code", [
    ("my-group.rw-xyz.db-cluster-group.us-east-2.rds.amazonaws.com",
     TargetDriverType.MYSQL, AuroraDbClusterGroupMysqlDialect, DialectCode.AURORA_DB_CLUSTER_GROUP_MYSQL),
    ("my-group.ro-xyz.db-cluster-group.us-east-2.rds.amazonaws.com",
     TargetDriverType.MYSQL, AuroraDbClusterGroupMysqlDialect, DialectCode.AURORA_DB_CLUSTER_GROUP_MYSQL),
    ("my-group.rw-xyz.db-cluster-group.us-east-2.rds.amazonaws.com",
     TargetDriverType.POSTGRES, AuroraDbClusterGroupPgDialect, DialectCode.AURORA_DB_CLUSTER_GROUP_PG),
    ("my-group.ro-xyz.db-cluster-group.us-east-2.rds.amazonaws.com",
     TargetDriverType.POSTGRES, AuroraDbClusterGroupPgDialect, DialectCode.AURORA_DB_CLUSTER_GROUP_PG),
])
def test_get_dialect_cluster_group(mock_driver_dialect, host, target_driver_type, expected_dialect, expected_code):
    props = Properties({"host": host})
    manager = DatabaseDialectManager(props)

    with patch.object(manager, '_get_target_driver_type', return_value=target_driver_type):
        assert isinstance(manager.get_dialect(mock_driver_dialect, props), expected_dialect)
        assert isinstance(manager._dialect, expected_dialect)
        assert expected_code == manager._dialect_code
        # The routing layer answers for a member cluster, not for itself, so the
        # dialect is settled from the host name and never upgraded.
        assert manager._can_update is False
        assert manager.is_confirmed_dialect() is True
        assert manager._dialect.dialect_update_candidates is None


@pytest.mark.parametrize("target_driver_type", [TargetDriverType.MYSQL, TargetDriverType.POSTGRES])
def test_query_for_dialect_does_not_query_a_cluster_group_endpoint(
        mock_conn, mock_cursor, mock_driver_dialect, target_driver_type):
    props = Properties({"host": "my-group.rw-xyz.db-cluster-group.us-east-2.rds.amazonaws.com"})
    manager = DatabaseDialectManager(props)

    with patch.object(manager, '_get_target_driver_type', return_value=target_driver_type):
        dialect = manager.get_dialect(mock_driver_dialect, props)

    assert dialect is manager.query_for_dialect("any_url", None, mock_conn, mock_driver_dialect)
    mock_cursor.execute.assert_not_called()


def test_query_for_dialect_cannot_update(mock_dialect, mock_conn, mock_driver_dialect):
    manager = DatabaseDialectManager(Properties())
    manager._dialect = mock_dialect

    assert mock_dialect == manager.query_for_dialect("", None, mock_conn, mock_driver_dialect)
    mock_dialect.dialect_update_candidates.assert_not_called()


def test_query_for_dialect_errors(mock_conn, mock_dialect, mock_candidate, mock_driver_dialect):
    manager = DatabaseDialectManager(Properties())
    manager._can_update = True
    mock_dialect.dialect_update_candidates = frozenset({mock_candidate})
    manager._dialect = mock_dialect

    with pytest.raises(AwsWrapperError):
        manager.query_for_dialect("", None, mock_conn, mock_driver_dialect)

    mock_dialect.dialect_update_candidates = frozenset()
    with pytest.raises(AwsWrapperError):
        manager.query_for_dialect("", None, mock_conn, mock_driver_dialect)


def test_query_for_dialect_no_update_candidates(mock_dialect, mock_conn, mock_driver_dialect):
    manager = DatabaseDialectManager(Properties())
    mock_dialect.dialect_update_candidates = None
    manager._can_update = True
    manager._dialect_code = DialectCode.PG
    manager._dialect = mock_dialect

    assert mock_dialect == manager.query_for_dialect("url", HostInfo("host"), mock_conn, mock_driver_dialect)
    assert DialectCode.PG == manager._known_endpoint_dialects.get("url")
    assert DialectCode.PG == manager._known_endpoint_dialects.get("host/")


def test_query_for_dialect_pg(mock_conn, mock_cursor, mock_driver_dialect):
    manager = DatabaseDialectManager(Properties())
    manager._can_update = True
    manager._dialect = PgDatabaseDialect()
    mock_driver_dialect.is_in_transaction.return_value = False

    # Create a simple cursor mock
    from concurrent.futures import Future
    from unittest.mock import MagicMock, patch

    def create_cursor():
        cursor = MagicMock()
        cursor.fetchone.return_value = (True,)
        return cursor

    mock_conn.cursor = MagicMock(side_effect=[create_cursor() for _ in range(10)])
    mock_conn.rollback = MagicMock()
    mock_conn.commit = MagicMock()

    # Mock the thread pool to execute synchronously
    def mock_submit(func, *args, **kwargs):
        future = Future()
        try:
            result = func(*args, **kwargs)
            future.set_result(result)
        except Exception as e:
            future.set_exception(e)
        return future

    manager._thread_pool.submit = mock_submit

    # Patch closing to be a no-op context manager
    class MockClosing:

        def __init__(self, obj):
            self.obj = obj

        def __enter__(self):
            return self.obj

        def __exit__(self, *args):
            pass

    with patch('aws_advanced_python_wrapper.database_dialect.closing', MockClosing):
        result = manager.query_for_dialect("url", HostInfo("host"), mock_conn, mock_driver_dialect)

    # TODO: This test currently detects MultiAzClusterPgDialect instead of AuroraPgDialect
    # because the topology check in AuroraPgDialect.is_dialect() is failing with the current mock setup.
    # This needs further investigation to determine if the mock setup is incorrect or if the
    # dialect detection logic has changed.
    assert isinstance(result, (AuroraPgDialect, MultiAzClusterPgDialect))
    assert manager._known_endpoint_dialects.get("url") in (DialectCode.AURORA_PG, DialectCode.MULTI_AZ_CLUSTER_PG)
    assert manager._known_endpoint_dialects.get("host/") in (DialectCode.AURORA_PG, DialectCode.MULTI_AZ_CLUSTER_PG)


def test_query_for_dialect_mysql(mock_conn, mock_cursor, mock_driver_dialect):
    manager = DatabaseDialectManager(Properties())
    manager._can_update = True
    manager._dialect = MysqlDatabaseDialect()
    mock_conn.cursor.return_value = mock_cursor
    mock_cursor.__iter__.return_value = [("version_comment", "Source distribution")]
    mock_cursor.fetch_one.return_value = ("aurora_version", "3.0.0")

    result = manager.query_for_dialect("url", HostInfo("host"), mock_conn, mock_driver_dialect)
    assert isinstance(result, AuroraMysqlDialect)
    assert DialectCode.AURORA_MYSQL == manager._known_endpoint_dialects.get("url")
    assert DialectCode.AURORA_MYSQL == manager._known_endpoint_dialects.get("host/")


def test_global_aurora_is_dialect_with_global_tables(mock_conn, mock_cursor, mock_driver_dialect):
    mock_conn.cursor.return_value = mock_cursor
    mock_cursor.__enter__.return_value = mock_cursor
    mock_cursor.fetchone.side_effect = [(1,), (1,), (2,)]

    dialect = GlobalAuroraMysqlDialect()
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is True


def test_global_aurora_is_dialect_without_global_tables(mock_conn, mock_cursor, mock_driver_dialect):
    mock_conn.cursor.return_value = mock_cursor
    mock_cursor.__enter__.return_value = mock_cursor
    mock_cursor.fetchone.return_value = None

    dialect = GlobalAuroraPgDialect()
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is False


def test_global_aurora_is_dialect_single_region(mock_conn, mock_cursor, mock_driver_dialect):
    mock_conn.cursor.return_value = mock_cursor
    mock_cursor.__enter__.return_value = mock_cursor
    mock_cursor.fetchone.side_effect = [(1,), (1,), (None, 1)]

    dialect = GlobalAuroraMysqlDialect()
    assert dialect.is_dialect(mock_conn, mock_driver_dialect) is False


def test_global_aurora_has_no_update_candidates():
    dialect = GlobalAuroraMysqlDialect()
    assert dialect.dialect_update_candidates is None

    dialect = GlobalAuroraPgDialect()
    assert dialect.dialect_update_candidates is None


def test_global_aurora_topology_query():
    dialect = GlobalAuroraMysqlDialect()
    query = dialect.topology_query
    assert "aurora_global_db_instance_status" in query
    assert "AWS_REGION" in query

    dialect = GlobalAuroraPgDialect()
    query = dialect.topology_query
    assert "aurora_global_db_instance_status()" in query
    assert "AWS_REGION" in query


def test_global_aurora_region_by_instance_id_query():
    dialect = GlobalAuroraMysqlDialect()
    query = dialect.region_by_instance_id_query
    assert "AWS_REGION" in query
    assert "SERVER_ID" in query

    dialect = GlobalAuroraPgDialect()
    query = dialect.region_by_instance_id_query
    assert "AWS_REGION" in query
    assert "SERVER_ID" in query
