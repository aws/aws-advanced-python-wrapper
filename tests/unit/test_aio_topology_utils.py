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

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, MagicMock

import psycopg
import pytest

from aws_advanced_python_wrapper.aio import topology_store
from aws_advanced_python_wrapper.aio.cluster_topology_monitor import (
    AsyncClusterTopologyMonitor, build_probe_host)
from aws_advanced_python_wrapper.aio.driver_dialect.aiomysql import \
    AsyncAiomysqlDriverDialect
from aws_advanced_python_wrapper.aio.driver_dialect.psycopg import \
    AsyncPsycopgDriverDialect
from aws_advanced_python_wrapper.aio.host_list_provider import \
    build_monitor_connection_factory
from aws_advanced_python_wrapper.aio.topology_utils import (
    AsyncAuroraTopologyUtils, AsyncMultiAzTopologyUtils, AsyncTopologyUtils)
from aws_advanced_python_wrapper.hostinfo import HostInfo, HostRole, Topology
from aws_advanced_python_wrapper.utils.properties import Properties

if TYPE_CHECKING:
    from aws_advanced_python_wrapper.aio.driver_dialect.base import \
        AsyncDriverDialect

TOPOLOGY_QUERY = "SELECT topology"
WRITER_HOST_QUERY = "SELECT writer"
HOST_ID_QUERY = "SELECT host id"
AURORA_ROWS: Dict[str, List[tuple]] = {
    TOPOLOGY_QUERY: [("instance-1", True), ("instance-2", False)]}
MULTI_AZ_ROWS: Dict[str, List[tuple]] = {
    WRITER_HOST_QUERY: [],
    HOST_ID_QUERY: [("1",)],
    TOPOLOGY_QUERY: [("1", "instance-1.xyz.us-east-1.rds.amazonaws.com", 5432),
                     ("2", "instance-2.xyz.us-east-1.rds.amazonaws.com", 5432)]}
NEW_READER_ROW = ("instance-3", False)


class _FakeCursor:
    def __init__(self, conn: _FakeConnection) -> None:
        self._conn = conn
        self._rows: List[tuple] = []

    async def __aenter__(self) -> _FakeCursor:
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        return None

    async def execute(self, query: str) -> None:
        self._rows = self._conn.read(query)

    async def fetchone(self) -> Optional[tuple]:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> List[tuple]:
        return list(self._rows)


class _FakeConnection:
    """READ COMMITTED reads; with autocommit off, the first read opens a transaction."""

    def __init__(self, server_rows: Dict[str, List[tuple]], autocommit: bool = False) -> None:
        self.server_rows = server_rows
        self.autocommit = autocommit
        self.in_transaction = False
        self.closed = False

    def read(self, query: str) -> List[tuple]:
        if not self.autocommit:
            self.in_transaction = True
        return list(self.server_rows[query])

    async def begin(self) -> None:
        self.in_transaction = True

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    async def commit(self) -> None:
        self.in_transaction = False

    async def close(self) -> None:
        self.closed = True


class _FakePsycopgConnection(_FakeConnection):
    @property
    def info(self) -> Any:
        status = (psycopg.pq.TransactionStatus.INTRANS if self.in_transaction
                  else psycopg.pq.TransactionStatus.IDLE)
        return SimpleNamespace(transaction_status=status)


class _FakeAiomysqlConnection(_FakeConnection):
    """InnoDB's REPEATABLE READ: a transaction reads the snapshot its first read took."""

    def __init__(self, server_rows: Dict[str, List[tuple]], autocommit: bool = False) -> None:
        super().__init__(server_rows, autocommit)
        self._snapshot: Optional[Dict[str, List[tuple]]] = None
        self._server_status_in_trans = False

    def read(self, query: str) -> List[tuple]:
        if self.autocommit:
            return list(self.server_rows[query])
        if self._snapshot is None:
            self._snapshot = {q: list(rows) for q, rows in self.server_rows.items()}
        self.in_transaction = True
        return list(self._snapshot[query])

    async def begin(self) -> None:
        await super().begin()
        self._server_status_in_trans = True

    # aiomysql takes this flag from OK packets only. A result set ends with an
    # EOF packet, so a SELECT never turns it on, even when it opens a transaction.
    def get_transaction_status(self) -> bool:
        return self._server_status_in_trans

    async def commit(self) -> None:
        await super().commit()
        self._snapshot = None
        self._server_status_in_trans = False


DRIVERS = [
    pytest.param(AsyncPsycopgDriverDialect, _FakePsycopgConnection, id="psycopg"),
    pytest.param(AsyncAiomysqlDriverDialect, _FakeAiomysqlConnection, id="aiomysql")]


def _props() -> Properties:
    return Properties({"host": "cluster-xyz.us-east-1.rds.amazonaws.com", "port": "5432"})


def _aurora_utils(driver_dialect: AsyncDriverDialect) -> AsyncAuroraTopologyUtils:
    return AsyncAuroraTopologyUtils(_props(), driver_dialect, TOPOLOGY_QUERY, 5432)


def _multi_az_utils(driver_dialect: AsyncDriverDialect) -> AsyncMultiAzTopologyUtils:
    return AsyncMultiAzTopologyUtils(
        _props(), driver_dialect, TOPOLOGY_QUERY, 5432,
        writer_host_query=WRITER_HOST_QUERY, host_id_query=HOST_ID_QUERY)


def _aurora_server_rows() -> Dict[str, List[tuple]]:
    return {TOPOLOGY_QUERY: list(AURORA_ROWS[TOPOLOGY_QUERY])}


@pytest.mark.parametrize("make_utils, rows", [
    pytest.param(_aurora_utils, AURORA_ROWS, id="aurora"),
    pytest.param(_multi_az_utils, MULTI_AZ_ROWS, id="multi_az")])
def test_query_for_topology_commits_opened_transaction(make_utils, rows):
    utils: AsyncTopologyUtils = make_utils(AsyncPsycopgDriverDialect())
    conn = _FakePsycopgConnection(rows)

    topology = asyncio.run(utils.query_for_topology(conn))

    assert [h.role for h in topology] == [HostRole.WRITER, HostRole.READER]
    assert conn.in_transaction is False


@pytest.mark.parametrize("dialect_class, conn_class", DRIVERS)
def test_query_for_topology_keeps_caller_transaction(dialect_class, conn_class):
    conn = conn_class(_aurora_server_rows())

    async def _query_in_transaction() -> Topology:
        await conn.begin()
        return await _aurora_utils(dialect_class()).query_for_topology(conn)

    topology = asyncio.run(_query_in_transaction())

    assert len(topology) == 2
    assert conn.in_transaction is True


def test_monitor_connection_is_idle_between_ticks():
    key = ("idle-between-ticks", "token")
    conn = _FakePsycopgConnection(_aurora_server_rows())

    async def _connect() -> _FakeConnection:
        return conn

    async def _refresh_then_close() -> Topology:
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=_aurora_utils(AsyncPsycopgDriverDialect()),
            cluster_id=key[0],
            key=key,
            connection_getter=lambda: None,
            refresh_interval_sec=60,
            connection_factory=_connect)
        try:
            return await monitor.force_monitoring_refresh(False, 1.0)
        finally:
            await monitor.aclose()
            topology_store.remove_topology(key)

    topology = asyncio.run(_refresh_then_close())

    assert len(topology) == 2
    assert conn.in_transaction is False
    assert conn.closed is True


@pytest.mark.parametrize("dialect_class, conn_class", DRIVERS)
def test_monitor_tick_reads_latest_topology(dialect_class, conn_class):
    key = ("reader-added-between-ticks", "token")
    server_rows = _aurora_server_rows()
    opened: List[_FakeConnection] = []

    async def _driver_connect(**kwargs: Any) -> _FakeConnection:
        conn = conn_class(server_rows, autocommit=kwargs.get("autocommit", False))
        opened.append(conn)
        return conn

    provider_service = MagicMock(
        driver_dialect=dialect_class(),
        initial_connection_host_info=HostInfo("instance-1", 5432))
    provider_service.get_target_driver_func.return_value = _driver_connect

    async def _refresh_twice() -> Topology:
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=_aurora_utils(provider_service.driver_dialect),
            cluster_id=key[0],
            key=key,
            connection_getter=lambda: None,
            refresh_interval_sec=60,
            connection_factory=build_monitor_connection_factory(provider_service, _props()))
        try:
            await monitor.force_monitoring_refresh(False, 1.0)
            server_rows[TOPOLOGY_QUERY].append(NEW_READER_ROW)
            return await monitor.force_monitoring_refresh(False, 1.0)
        finally:
            await monitor.aclose()
            topology_store.remove_topology(key)

    topology = asyncio.run(_refresh_twice())

    assert len(topology) == 3
    assert len(opened) == 1
    assert opened[0].in_transaction is False


@pytest.mark.parametrize("dialect_class, conn_class", DRIVERS)
def test_probe_connection_reads_latest_topology(dialect_class, conn_class):
    server_rows = _aurora_server_rows()
    plugin_service = MagicMock()
    plugin_service.force_connect = AsyncMock(
        side_effect=lambda host_info, props: conn_class(
            server_rows, autocommit=props.get("autocommit", False)))
    plugin_service.get_host_role = AsyncMock(return_value=HostRole.WRITER)
    utils = _aurora_utils(dialect_class())

    async def _probe_then_query_twice() -> Tuple[_FakeConnection, Topology, Topology]:
        conn, _ = await build_probe_host(plugin_service, _props())(HostInfo("instance-1", 5432))
        try:
            first = await utils.query_for_topology(conn)
            server_rows[TOPOLOGY_QUERY].append(NEW_READER_ROW)
            second = await utils.query_for_topology(conn)
        finally:
            await conn.close()
        return conn, first, second

    conn, first, second = asyncio.run(_probe_then_query_twice())

    assert len(first) == 2
    assert len(second) == 3
    assert conn.in_transaction is False


def test_monitor_reopens_connection_after_commit_fails():
    key = ("commit-fails", "token")
    server_rows = _aurora_server_rows()
    failing = _FakePsycopgConnection(server_rows)
    replacement = _FakePsycopgConnection(server_rows)
    connections = iter([failing, replacement])

    async def _connect() -> _FakeConnection:
        return next(connections)

    async def _body() -> Tuple[Topology, Optional[Topology], Topology]:
        failing_closed = asyncio.Event()
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=_aurora_utils(AsyncPsycopgDriverDialect()),
            cluster_id=key[0],
            key=key,
            connection_getter=lambda: None,
            refresh_interval_sec=60,
            connection_factory=_connect)
        try:
            await monitor.force_monitoring_refresh(False, 1.0)
            failing.commit = AsyncMock(
                side_effect=psycopg.OperationalError("server closed the connection"))
            failing.close = AsyncMock(side_effect=failing_closed.set)
            server_rows[TOPOLOGY_QUERY].append(NEW_READER_ROW)
            failed_refresh = asyncio.create_task(monitor.force_monitoring_refresh(False, 1.0))
            await asyncio.wait_for(failing_closed.wait(), 1.0)
            cached = monitor.last_topology
            stored = topology_store.get_topology(key)
            recovered = await monitor.force_monitoring_refresh(False, 1.0)
            await failed_refresh
            return cached, stored, recovered
        finally:
            await monitor.aclose()
            topology_store.remove_topology(key)

    cached, stored, recovered = asyncio.run(_body())

    assert len(cached) == 2
    assert stored is not None
    assert len(stored) == 2
    assert len(recovered) == 3
    assert replacement.in_transaction is False
    assert replacement.closed is True
