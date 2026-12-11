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
from typing import TYPE_CHECKING, Any, Dict, List, Optional

import psycopg
import pytest

from aws_advanced_python_wrapper.aio import topology_store
from aws_advanced_python_wrapper.aio.cluster_topology_monitor import \
    AsyncClusterTopologyMonitor
from aws_advanced_python_wrapper.aio.driver_dialect.aiomysql import \
    AsyncAiomysqlDriverDialect
from aws_advanced_python_wrapper.aio.driver_dialect.psycopg import \
    AsyncPsycopgDriverDialect
from aws_advanced_python_wrapper.aio.topology_utils import (
    AsyncAuroraTopologyUtils, AsyncMultiAzTopologyUtils, AsyncTopologyUtils)
from aws_advanced_python_wrapper.hostinfo import HostRole, Topology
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
DRIVER_DIALECTS = [
    pytest.param(AsyncPsycopgDriverDialect(), id="psycopg"),
    pytest.param(AsyncAiomysqlDriverDialect(), id="aiomysql")]


class _FakeCursor:
    def __init__(self, conn: _FakeConnection) -> None:
        self._conn = conn
        self._rows: List[tuple] = []

    async def __aenter__(self) -> _FakeCursor:
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        return None

    async def execute(self, query: str) -> None:
        self._conn.in_transaction = True
        self._rows = self._conn.rows_by_query[query]

    async def fetchone(self) -> Optional[tuple]:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> List[tuple]:
        return list(self._rows)


class _FakeConnection:
    """A connection with autocommit off: the first statement opens a transaction."""

    def __init__(self, rows_by_query: Dict[str, List[tuple]], in_transaction: bool = False) -> None:
        self.rows_by_query = rows_by_query
        self.in_transaction = in_transaction
        self.closed = False

    @property
    def info(self) -> Any:
        status = (psycopg.pq.TransactionStatus.INTRANS if self.in_transaction
                  else psycopg.pq.TransactionStatus.IDLE)
        return SimpleNamespace(transaction_status=status)

    def get_transaction_status(self) -> bool:
        return self.in_transaction

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)

    async def commit(self) -> None:
        self.in_transaction = False

    async def close(self) -> None:
        self.closed = True


def _props() -> Properties:
    return Properties({"host": "cluster-xyz.us-east-1.rds.amazonaws.com", "port": "5432"})


def _aurora_utils(driver_dialect: AsyncDriverDialect) -> AsyncAuroraTopologyUtils:
    return AsyncAuroraTopologyUtils(_props(), driver_dialect, TOPOLOGY_QUERY, 5432)


def _multi_az_utils(driver_dialect: AsyncDriverDialect) -> AsyncMultiAzTopologyUtils:
    return AsyncMultiAzTopologyUtils(
        _props(), driver_dialect, TOPOLOGY_QUERY, 5432,
        writer_host_query=WRITER_HOST_QUERY, host_id_query=HOST_ID_QUERY)


@pytest.mark.parametrize("driver_dialect", DRIVER_DIALECTS)
@pytest.mark.parametrize("make_utils, rows", [
    pytest.param(_aurora_utils, AURORA_ROWS, id="aurora"),
    pytest.param(_multi_az_utils, MULTI_AZ_ROWS, id="multi_az")])
def test_query_for_topology_commits_opened_transaction(driver_dialect, make_utils, rows):
    utils: AsyncTopologyUtils = make_utils(driver_dialect)
    conn = _FakeConnection(rows)

    topology = asyncio.run(utils.query_for_topology(conn))

    assert [h.role for h in topology] == [HostRole.WRITER, HostRole.READER]
    assert conn.in_transaction is False


@pytest.mark.parametrize("driver_dialect", DRIVER_DIALECTS)
def test_query_for_topology_keeps_caller_transaction(driver_dialect):
    conn = _FakeConnection(AURORA_ROWS, in_transaction=True)

    topology = asyncio.run(_aurora_utils(driver_dialect).query_for_topology(conn))

    assert len(topology) == 2
    assert conn.in_transaction is True


@pytest.mark.parametrize("driver_dialect", DRIVER_DIALECTS)
def test_monitor_connection_is_idle_between_ticks(driver_dialect):
    key = ("idle-between-ticks", "token")
    conn = _FakeConnection(AURORA_ROWS)

    async def _connect() -> _FakeConnection:
        return conn

    async def _refresh_then_close() -> Topology:
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=_aurora_utils(driver_dialect),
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
