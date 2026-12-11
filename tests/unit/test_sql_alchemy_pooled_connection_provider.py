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

import sqlite3

import psycopg
import pytest

from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.hostinfo import HostInfo, HostRole
from aws_advanced_python_wrapper.sql_alchemy_connection_provider import \
    SqlAlchemyPooledConnectionProvider
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.pool_key import PoolKey
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.utils.storage.sliding_expiration_cache import \
    SlidingExpirationCache


@pytest.fixture
def mock_conn(mocker):
    return mocker.MagicMock(spec=psycopg.Connection)


@pytest.fixture
def mock_pool(mocker, mock_conn):
    pool = mocker.MagicMock()
    pool.checkedout.return_value = 1
    pool.connect.return_value = mock_conn
    return pool


@pytest.fixture
def mock_pool_1_connections(mocker):
    pool = mocker.MagicMock()
    pool.checkedout.return_value = 1
    return pool


@pytest.fixture
def provider(mocker, mock_pool):
    provider = SqlAlchemyPooledConnectionProvider()
    create_pool_patch = mocker.patch.object(provider, "_create_sql_alchemy_pool")
    create_pool_patch.return_value = mock_pool
    return provider


@pytest.fixture
def host_info():
    return HostInfo("url")


@pytest.fixture(autouse=True)
def clear_cache():
    SqlAlchemyPooledConnectionProvider._database_pools.clear()


@pytest.fixture
def mock_dialects(mocker):
    mock_driver_dialect = mocker.MagicMock()
    mock_database_dialect = mocker.MagicMock()
    mock_driver_dialect.prepare_connect_info.side_effect = lambda host, props: Properties(props.copy())
    mock_database_dialect.prepare_conn_props.return_value = None
    return mock_driver_dialect, mock_database_dialect


def test_connect__default_mapping__default_pool_configuration(provider, host_info, mocker, mock_conn, mock_pool):
    expected_urls = {host_info.url}
    expected_keys = [PoolKey(host_info.url, "user1")]
    props = Properties({WrapperProperties.USER.name: "user1", WrapperProperties.PASSWORD.name: "password"})

    conn = provider.connect(mocker.MagicMock(), mocker.MagicMock(), mocker.MagicMock(), host_info, props)
    assert conn is mock_conn
    assert 1 == provider.num_pools
    assert expected_urls == provider.pool_urls
    assert expected_keys == provider.keys()


def test_connect__custom_configuration_and_mapping(host_info, mocker, mock_conn, mock_pool):
    expected_keys = [PoolKey(host_info.url, f"{host_info.url}+some_unique_key")]
    props = Properties({WrapperProperties.USER.name: "user1", WrapperProperties.PASSWORD.name: "password"})
    attempt_creator_override_func = mocker.MagicMock()

    provider = SqlAlchemyPooledConnectionProvider(
        pool_configurator=lambda _, __: {"creator": attempt_creator_override_func, "pool_size": 10},
        pool_mapping=lambda host, _: f"{host.url}+some_unique_key")
    mock_driver_dialect = mocker.MagicMock()
    mock_driver_dialect.prepare_connect_info.return_value = props
    mock_pool_connection_func = mocker.MagicMock()
    get_connection_func_patch = mocker.patch.object(provider, "_get_connection_func")
    get_connection_func_patch.return_value = mock_pool_connection_func
    mock_pool_initializer_func = mocker.patch.object(provider, "_create_sql_alchemy_pool")
    mock_pool_initializer_func.return_value = mock_pool

    mock_target_driver_connect_func = mocker.MagicMock()
    conn = provider.connect(mock_target_driver_connect_func, mock_driver_dialect, mocker.MagicMock(), host_info, props)
    assert conn is mock_conn
    assert 1 == provider.num_pools
    assert expected_keys == provider.keys()
    get_connection_func_patch.assert_called_with(mock_target_driver_connect_func, props)
    mock_pool_initializer_func.assert_called_with(creator=mock_pool_connection_func, pool_size=10)


def test_connect__updates_password_in_cached_pool_creator_props(host_info, mocker, mock_dialects):
    captured_password: list = []
    props = Properties({WrapperProperties.USER.name: "user1", WrapperProperties.PASSWORD.name: "TOKEN_1"})

    def fake_target_connect(**kwargs):
        captured_password.append(kwargs.get("password"))
        return mocker.MagicMock(spec=psycopg.Connection)

    provider = SqlAlchemyPooledConnectionProvider(
        pool_configurator=lambda _, __: {"pool_size": 0, "max_overflow": 2}
    )
    mock_driver_dialect, mock_database_dialect = mock_dialects

    # Create a cached pool
    conn_1 = provider.connect(fake_target_connect, mock_driver_dialect, mock_database_dialect, host_info, props)
    assert conn_1 is not None

    # Rotate password
    props[WrapperProperties.PASSWORD.name] = "TOKEN_2"

    conn_2 = provider.connect(fake_target_connect, mock_driver_dialect, mock_database_dialect, host_info, props)
    assert conn_2 is not None

    assert captured_password == ["TOKEN_1", "TOKEN_2"]


def test_connect__password_update_different_pool_keys(host_info, mocker, mock_dialects):
    captured_password_user1: list = []
    captured_password_user2: list = []
    props_user1 = Properties({WrapperProperties.USER.name: "user1", WrapperProperties.PASSWORD.name: "TOKEN_1"})
    props_user2 = Properties({WrapperProperties.USER.name: "user2", WrapperProperties.PASSWORD.name: "TOKEN_2"})

    def fake_target_connect(**kwargs):
        user = kwargs.get("user")
        pwd = kwargs.get("password")
        if user == "user1":
            captured_password_user1.append(pwd)
        else:
            captured_password_user2.append(pwd)
        return mocker.MagicMock(spec=psycopg.Connection)

    provider = SqlAlchemyPooledConnectionProvider(
        pool_configurator=lambda _, __: {"pool_size": 0, "max_overflow": 3}
    )
    mock_driver_dialect, mock_database_dialect = mock_dialects

    conn1 = provider.connect(fake_target_connect, mock_driver_dialect, mock_database_dialect, host_info, props_user1)
    conn2 = provider.connect(fake_target_connect, mock_driver_dialect, mock_database_dialect, host_info, props_user2)
    assert conn1 is not None
    assert conn2 is not None

    assert captured_password_user1 == ["TOKEN_1"]
    assert captured_password_user2 == ["TOKEN_2"]

    # Rotate password for user 1
    props_user1[WrapperProperties.PASSWORD.name] = "TOKEN_3"
    conn3 = provider.connect(fake_target_connect, mock_driver_dialect, mock_database_dialect, host_info, props_user1)
    assert conn3 is not None

    assert captured_password_user1 == ["TOKEN_1", "TOKEN_3"]
    assert captured_password_user2 == ["TOKEN_2"]


def test_accepts_host_info(provider):
    instance_url = "instance-1.XYZ.us-east-2.rds.amazonaws.com"
    instance_host_info = HostInfo(instance_url)
    cluster_url = "my-cluster.cluster-XYZ.us-east-2.rds.amazonaws.com"
    cluster_host_info = HostInfo(cluster_url)
    props = Properties({WrapperProperties.USER.name: "user1", WrapperProperties.PASSWORD.name: "password"})

    assert provider.accepts_host_info(instance_host_info, props) is True
    assert provider.accepts_host_info(cluster_host_info, props) is False


def test_least_connections_strategy(provider, mock_pool):
    writer = HostInfo("writer.XYZ.us-east-2.rds.amazonaws.com")
    reader_1 = HostInfo("reader-1.XYZ.us-east-2.rds.amazonaws.com", role=HostRole.READER)
    reader_2 = HostInfo("reader-2.XYZ.us-east-2.rds.amazonaws.com", role=HostRole.READER)
    hosts = (writer, reader_1, reader_2)
    props = Properties({WrapperProperties.USER.name: "user1", WrapperProperties.PASSWORD.name: "password"})

    # Create cache with 1 pool to reader_url_1_connection and 2 pools to reader_url_2_connections.
    # Each pool holds 1 connection.
    test_database_pools = SlidingExpirationCache()
    test_database_pools.compute_if_absent(
        PoolKey(reader_1.url, "user1"),
        lambda _: (mock_pool, Properties()),
        10 * 60_000_000_000)
    test_database_pools.compute_if_absent(
        PoolKey(reader_2.url, "user1"),
        lambda _: (mock_pool, Properties()),
        10 * 60_000_000_000)
    test_database_pools.compute_if_absent(
        PoolKey(reader_2.url, "user2"),
        lambda _: (mock_pool, Properties()),
        10 * 60_000_000_000)

    result = provider.get_host_info_by_strategy(hosts, HostRole.READER, "least_connections", props)
    assert reader_1 == result


def test_least_connections_strategy__no_hosts_matching_role(provider):
    props = Properties()
    with pytest.raises(AwsWrapperError):
        provider.get_host_info_by_strategy((HostInfo("writer"),), HostRole.READER, "least_connections", props)


def test_release_resources(provider, mocker):
    pool1 = mocker.MagicMock()
    pool2 = mocker.MagicMock()
    test_database_pools = SlidingExpirationCache()
    test_database_pools.compute_if_absent(
        PoolKey("url1", "user1"),
        lambda _: (pool1, Properties()),
        60_000_000_000)
    test_database_pools.compute_if_absent(
        PoolKey("url1", "user2"),
        lambda _: (pool2, Properties()),
        60_000_000_000)
    SqlAlchemyPooledConnectionProvider._database_pools = test_database_pools

    provider.release_resources()
    pool1.dispose.assert_called_once()
    pool2.dispose.assert_called_once()
    assert 0 == len(SqlAlchemyPooledConnectionProvider._database_pools)


@pytest.fixture
def sqlite_pool_connect(host_info, mock_dialects):
    # A real SQLAlchemy QueuePool over sqlite3, so eviction is checked against the pool itself.
    provider = SqlAlchemyPooledConnectionProvider(pool_configurator=lambda _, __: {"pool_size": 1, "max_overflow": 0})
    physical_connections: list = []

    def target_connect(**kwargs):
        physical_connections.append(sqlite3.connect(":memory:"))
        return physical_connections[-1]

    def connect():
        driver_dialect, database_dialect = mock_dialects
        props = Properties({WrapperProperties.USER.name: "user1"})
        return provider.connect(target_connect, driver_dialect, database_dialect, host_info, props)

    yield provider, connect, physical_connections
    provider.release_resources()


def is_open(physical_connection) -> bool:
    try:
        physical_connection.execute("SELECT 1")
        return True
    except sqlite3.ProgrammingError:
        return False


def test_closed_connection_is_reused_without_eviction(sqlite_pool_connect):
    _, connect, physical_connections = sqlite_pool_connect

    connect().close()
    connect().close()

    assert len(physical_connections) == 1


def test_evicted_connection_is_closed_instead_of_reused(sqlite_pool_connect):
    provider, connect, physical_connections = sqlite_pool_connect

    conn = connect()
    assert provider.evict_connection(conn)
    conn.close()
    assert not is_open(physical_connections[0])

    connect().close()
    assert len(physical_connections) == 2
    assert is_open(physical_connections[1])


def test_evicted_connection_stays_usable_until_closed(sqlite_pool_connect):
    provider, connect, physical_connections = sqlite_pool_connect

    conn = connect()
    assert provider.evict_connection(conn)

    assert conn.cursor().execute("SELECT 1").fetchone() == (1,)
    conn.close()
    assert not is_open(physical_connections[0])


def test_evict_connection_rejects_connections_it_cannot_evict(sqlite_pool_connect, mock_conn):
    provider, connect, _ = sqlite_pool_connect

    conn = connect()
    conn.close()

    assert not provider.evict_connection(conn)
    assert not provider.evict_connection(mock_conn)


def test_evicting_a_connection_leaves_other_connections_and_pools_untouched(host_info, mock_dialects):
    provider = SqlAlchemyPooledConnectionProvider(pool_configurator=lambda _, __: {"pool_size": 2, "max_overflow": 0})
    driver_dialect, database_dialect = mock_dialects
    physical_connections: list = []

    def target_connect(**kwargs):
        physical_connections.append(sqlite3.connect(":memory:"))
        return physical_connections[-1]

    def connect(user: str):
        props = Properties({WrapperProperties.USER.name: user})
        return provider.connect(target_connect, driver_dialect, database_dialect, host_info, props)

    try:
        evicted, same_pool, other_pool = connect("user1"), connect("user1"), connect("user2")
        evicted_raw, same_pool_raw, other_pool_raw = physical_connections
        assert provider.num_pools == 2

        assert provider.evict_connection(evicted)
        assert same_pool.cursor().execute("SELECT 1").fetchone() == (1,)
        assert other_pool.cursor().execute("SELECT 1").fetchone() == (1,)
        for conn in (evicted, same_pool, other_pool):
            conn.close()

        assert not is_open(evicted_raw)
        assert is_open(same_pool_raw)
        assert is_open(other_pool_raw)

        # Both pools still hand out their kept connections; only the evicted one is replaced.
        user1_connections = [connect("user1"), connect("user1")]
        reused_other = connect("user2")
        user1_raws = [conn.driver_connection for conn in user1_connections]
        assert same_pool_raw in user1_raws
        assert evicted_raw not in user1_raws
        assert reused_other.driver_connection is other_pool_raw
        assert len(physical_connections) == 4
        assert provider.num_pools == 2
        for conn in (*user1_connections, reused_other):
            conn.close()
    finally:
        provider.release_resources()


def test_reset_after_fork_creates_new_pools_without_disposing_inherited_ones(provider, host_info, mocker, mock_pool):
    props = Properties({WrapperProperties.USER.name: "user1", WrapperProperties.PASSWORD.name: "password"})
    provider.connect(mocker.MagicMock(), mocker.MagicMock(), mocker.MagicMock(), host_info, props)
    new_pool = mocker.MagicMock()
    provider._create_sql_alchemy_pool.return_value = new_pool

    SqlAlchemyPooledConnectionProvider._reset_after_fork()
    provider.connect(mocker.MagicMock(), mocker.MagicMock(), mocker.MagicMock(), host_info, props)
    SqlAlchemyPooledConnectionProvider._database_pools.clear()

    new_pool.connect.assert_called_once()
    mock_pool.dispose.assert_not_called()
    services_container._kept_after_fork.clear()


def test_reset_after_fork_keeps_pool_cleanup_interval():
    default_interval_ns = SqlAlchemyPooledConnectionProvider._database_pools._cleanup_interval_ns
    SqlAlchemyPooledConnectionProvider(pool_cleanup_interval_ns=1_000)
    try:
        SqlAlchemyPooledConnectionProvider._reset_after_fork()

        assert SqlAlchemyPooledConnectionProvider._database_pools._cleanup_interval_ns == 1_000
    finally:
        SqlAlchemyPooledConnectionProvider._database_pools.set_cleanup_interval_ns(default_interval_ns)
        services_container._kept_after_fork.clear()
