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
from typing import Any, List, Optional
from unittest.mock import MagicMock

import pytest

from aws_advanced_python_wrapper.aio.connection_lifetime_plugin import \
    AsyncConnectionLifetimePlugin
from aws_advanced_python_wrapper.aio.driver_dialect.aiomysql import \
    AsyncAiomysqlDriverDialect
from aws_advanced_python_wrapper.aio.plugin_factory import (
    PLUGIN_FACTORY_WEIGHTS, WEIGHT_RELATIVE_TO_PRIOR_PLUGIN,
    _ConnectionLifetimeFactory)
from aws_advanced_python_wrapper.connection_lifetime_plugin import \
    LIFECYCLE_METHODS
from aws_advanced_python_wrapper.errors import (ConnectionLifetimeError,
                                                ConnectionLifetimeExpiredError,
                                                ConnectionLifetimeFailedError,
                                                ConnectionLifetimeSuccessError)
from aws_advanced_python_wrapper.hostinfo import HostInfo
from aws_advanced_python_wrapper.pep249_methods import DbApiMethod
from aws_advanced_python_wrapper.utils.properties import Properties

EXECUTE = DbApiMethod.CURSOR_EXECUTE.method_name
LIFETIME_MS = 1000
MS = 1_000_000
HOST = HostInfo("instance-1.xyz.us-east-1.rds.amazonaws.com")


class AiomysqlLikeConnection:
    """close() is synchronous; ensure_closed() is the graceful coroutine."""

    def __init__(self, ensure_closed_error: Optional[Exception] = None) -> None:
        self.closed = False
        self.ensure_closed_calls = 0
        self._ensure_closed_error = ensure_closed_error

    def close(self) -> None:
        self.closed = True

    async def ensure_closed(self) -> None:
        self.ensure_closed_calls += 1
        if self._ensure_closed_error is not None:
            raise self._ensure_closed_error
        self.close()


class FailingAiomysqlLikeConnection:
    """Both ensure_closed() and close() raise, as on a socket that is already gone."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.closed = False
        self.ensure_closed_calls = 0
        self.close_calls = 0

    def close(self) -> None:
        self.close_calls += 1
        raise RuntimeError(f"{self.name} close failed")

    async def ensure_closed(self) -> None:
        self.ensure_closed_calls += 1
        raise ConnectionResetError(f"{self.name} peer reset while sending COM_QUIT")


class PsycopgLikeConnection:
    """close() is a coroutine."""

    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class FailingPsycopgLikeConnection(PsycopgLikeConnection):
    def __init__(self) -> None:
        super().__init__()
        self.close_calls = 0

    async def close(self) -> None:
        self.close_calls += 1
        raise RuntimeError("close failed")


class FakeClock:
    def __init__(self) -> None:
        self.now_ns = 0

    def __call__(self) -> int:
        return self.now_ns

    def advance_ms(self, ms: int) -> None:
        self.now_ns += ms * MS


class FakeDriverDialect:
    # Closing goes through the real aiomysql dialect, which takes the graceful
    # ensure_closed() path for aiomysql-like connections and close() otherwise.
    _closer = AsyncAiomysqlDriverDialect()

    async def is_closed(self, connection: Any) -> bool:
        return bool(connection.closed)

    async def close_connection(self, connection: Any) -> None:
        await self._closer.close_connection(connection)


class FakeAsyncPluginService:
    def __init__(self) -> None:
        self.network_bound_methods = {EXECUTE, DbApiMethod.CONNECTION_CLOSE.method_name}
        self.current_connection: Optional[Any] = None
        self.is_in_transaction = False
        self.initial_connection_host_info: Optional[HostInfo] = None
        self.replacements: List[Any] = []
        self.connect_hosts: List[HostInfo] = []
        self.connect_props: List[Properties] = []
        self.connect_error: Optional[Exception] = None
        self.driver_dialect = FakeDriverDialect()
        self.preserve_previous = False
        self.install_error: Optional[Exception] = None
        # Each evicted connection with whether it was already closed at the time.
        self.evicted: List[Any] = []
        self.connection_provider_manager = MagicMock()
        self.connection_provider_manager.evict_connection.side_effect = \
            lambda conn: self.evicted.append((conn, bool(conn.closed)))

    def get_connection_provider_manager(self) -> Any:
        return self.connection_provider_manager

    def is_network_bound_method(self, method_name: str) -> bool:
        return method_name in self.network_bound_methods

    async def connect(self, host_info: HostInfo, props: Properties, plugin_to_skip: Any) -> Any:
        self.connect_hosts.append(host_info)
        self.connect_props.append(props)
        if self.connect_error is not None:
            raise self.connect_error
        return self.replacements.pop(0)

    async def set_current_connection(self, connection: Any, host_info: HostInfo) -> None:
        previous = self.current_connection
        self.current_connection = connection
        if previous is not None and previous is not connection and not self.preserve_previous:
            result = previous.close()
            if asyncio.iscoroutine(result):
                await result
        if self.install_error is not None:
            raise self.install_error


def make_props(action: str = "reconnect") -> Properties:
    return Properties({
        "connection_lifetime_ms": str(LIFETIME_MS),
        "connection_lifetime_action": action,
    })


def make_plugin(
        plugin_service, clock, action: str = "reconnect", props: Optional[Properties] = None) -> AsyncConnectionLifetimePlugin:
    return AsyncConnectionLifetimePlugin(plugin_service, props if props is not None else make_props(action), clock_ns=clock)


async def open_connection(plugin, plugin_service, connection) -> None:
    async def connect_func() -> Any:
        return connection

    await plugin.connect(None, None, HOST, Properties(), True, connect_func)
    plugin_service.current_connection = connection
    plugin.notify_connection_changed(set())


async def execute(plugin, result: str = "rows") -> Any:
    async def execute_func() -> str:
        return result

    return await plugin.execute(None, EXECUTE, execute_func)


def test_subscribed_methods_are_network_bound_methods_and_connect_hooks():
    plugin = make_plugin(FakeAsyncPluginService(), FakeClock())

    assert plugin.subscribed_methods == {
        EXECUTE,
        DbApiMethod.CONNECTION_CLOSE.method_name,
        DbApiMethod.CONNECT.method_name,
        DbApiMethod.FORCE_CONNECT.method_name,
        DbApiMethod.NOTIFY_CONNECTION_CHANGED.method_name,
    }


def test_plugin_has_the_lowest_weight():
    # Relative-weight entries are a sentinel placed after the prior plugin, not a position.
    weights = {
        factory: weight for factory, weight in PLUGIN_FACTORY_WEIGHTS.items()
        if weight != WEIGHT_RELATIVE_TO_PRIOR_PLUGIN}
    lifetime_weight = weights.pop(_ConnectionLifetimeFactory)

    assert all(lifetime_weight < weight for weight in weights.values())


def test_connection_before_lifetime_is_used():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        connection = PsycopgLikeConnection()
        await open_connection(plugin, plugin_service, connection)

        clock.advance_ms(LIFETIME_MS - 1)

        assert await execute(plugin) == "rows"
        assert not connection.closed

    asyncio.run(_body())


def test_lifetime_boundary_is_inclusive():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        await open_connection(plugin, plugin_service, PsycopgLikeConnection())

        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeExpiredError):
            await execute(plugin)

    asyncio.run(_body())


def test_non_network_bound_method_is_not_checked():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        connection = PsycopgLikeConnection()
        await open_connection(plugin, plugin_service, connection)
        clock.advance_ms(LIFETIME_MS)

        async def local() -> str:
            return "local"

        assert await plugin.execute(None, DbApiMethod.CONNECTION_COMMIT.method_name, local) == "local"
        assert not connection.closed

    asyncio.run(_body())


@pytest.mark.parametrize("action", ["close", "reconnect"])
@pytest.mark.parametrize("method_name", sorted(LIFECYCLE_METHODS))
def test_teardown_methods_never_trigger_action_on_expired_connection(action, method_name):
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin_service.network_bound_methods = {EXECUTE, *LIFECYCLE_METHODS}
        plugin = make_plugin(plugin_service, clock, action)
        connection = PsycopgLikeConnection()
        await open_connection(plugin, plugin_service, connection)
        clock.advance_ms(LIFETIME_MS)

        async def teardown() -> str:
            return "teardown"

        assert await plugin.execute(None, method_name, teardown) == "teardown"

        assert not connection.closed
        assert plugin_service.connect_hosts == []
        assert plugin_service.evicted == []
        # The connection is still expired, so the next network-bound call runs the action.
        plugin_service.replacements.append(PsycopgLikeConnection())
        with pytest.raises(ConnectionLifetimeError):
            await execute(plugin)

    asyncio.run(_body())


def test_close_action_uses_ensure_closed_for_aiomysql():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        connection = AiomysqlLikeConnection()
        await open_connection(plugin, plugin_service, connection)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeExpiredError):
            await execute(plugin)

        assert connection.ensure_closed_calls == 1
        assert connection.closed

    asyncio.run(_body())


def test_close_action_closes_socket_when_ensure_closed_fails():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        quit_error = ConnectionResetError("peer reset while sending COM_QUIT")
        connection = AiomysqlLikeConnection(ensure_closed_error=quit_error)
        await open_connection(plugin, plugin_service, connection)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeExpiredError) as raised:
            await execute(plugin)

        assert raised.value.__cause__ is quit_error
        assert connection.closed

    asyncio.run(_body())


def test_close_action_awaits_psycopg_close():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        connection = PsycopgLikeConnection()
        await open_connection(plugin, plugin_service, connection)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeExpiredError):
            await execute(plugin)

        assert connection.closed

    asyncio.run(_body())


def test_close_action_evicts_before_closing():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        connection = PsycopgLikeConnection()
        await open_connection(plugin, plugin_service, connection)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeExpiredError):
            await execute(plugin)

        assert plugin_service.evicted == [(connection, False)]
        assert connection.closed

    asyncio.run(_body())


def test_close_action_on_mock_connection_calls_close():
    # A MagicMock answers every attribute, including ensure_closed; the plugin
    # must not mistake that for aiomysql's coroutine.
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        connection = MagicMock()
        await open_connection(plugin, plugin_service, connection)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeExpiredError):
            await execute(plugin)

        connection.close.assert_called_once()
        connection.ensure_closed.assert_not_called()

    asyncio.run(_body())


def test_closed_wrapper_connection_stays_closed():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        await open_connection(plugin, plugin_service, PsycopgLikeConnection())
        clock.advance_ms(LIFETIME_MS)
        with pytest.raises(ConnectionLifetimeExpiredError):
            await execute(plugin)

        async def must_not_run() -> None:
            raise AssertionError("execute_func ran on a closed wrapper connection")

        with pytest.raises(ConnectionLifetimeExpiredError):
            await plugin.execute(None, EXECUTE, must_not_run)

    asyncio.run(_body())


def test_action_waits_for_open_transaction():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock, "close")
        connection = PsycopgLikeConnection()
        await open_connection(plugin, plugin_service, connection)
        clock.advance_ms(LIFETIME_MS)

        plugin_service.is_in_transaction = True
        assert await execute(plugin) == "rows"
        assert not connection.closed

        plugin_service.is_in_transaction = False
        with pytest.raises(ConnectionLifetimeExpiredError):
            await execute(plugin)

    asyncio.run(_body())


def test_reconnect_action_replaces_connection_on_original_host():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = PsycopgLikeConnection()
        replacement = PsycopgLikeConnection()
        plugin_service.replacements.append(replacement)
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeSuccessError):
            await execute(plugin)

        assert plugin_service.connect_hosts == [HOST]
        assert plugin_service.current_connection is replacement
        assert first.closed

        clock.advance_ms(LIFETIME_MS - 1)
        assert await execute(plugin) == "rows"

    asyncio.run(_body())


def test_reconnect_action_waits_for_open_transaction():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = PsycopgLikeConnection()
        replacement = PsycopgLikeConnection()
        plugin_service.replacements.append(replacement)
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        plugin_service.is_in_transaction = True
        assert await execute(plugin) == "rows"
        assert plugin_service.connect_hosts == []
        assert plugin_service.current_connection is first

        plugin_service.is_in_transaction = False
        with pytest.raises(ConnectionLifetimeSuccessError):
            await execute(plugin)
        assert plugin_service.current_connection is replacement

    asyncio.run(_body())


def test_reconnect_passes_the_plugin_properties():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        props = make_props()
        plugin = make_plugin(plugin_service, clock, props=props)
        plugin_service.replacements.append(PsycopgLikeConnection())
        await open_connection(plugin, plugin_service, PsycopgLikeConnection())
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeSuccessError):
            await execute(plugin)

        assert len(plugin_service.connect_props) == 1
        assert plugin_service.connect_props[0] is props
        assert plugin_service.connect_props[0] == {
            "connection_lifetime_ms": str(LIFETIME_MS),
            "connection_lifetime_action": "reconnect",
        }

    asyncio.run(_body())


def test_reconnect_returning_the_current_connection_keeps_it():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = PsycopgLikeConnection()
        plugin_service.replacements.append(first)
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeSuccessError):
            await execute(plugin)

        assert plugin_service.current_connection is first
        assert plugin_service.evicted == []
        assert not first.closed
        # The timer restarts from the reconnect.
        clock.advance_ms(LIFETIME_MS - 1)
        assert await execute(plugin) == "rows"

    asyncio.run(_body())


def test_failed_install_of_the_current_connection_leaves_it_open():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = PsycopgLikeConnection()
        install_error = RuntimeError("session state could not be applied")
        plugin_service.replacements.append(first)
        plugin_service.install_error = install_error
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeFailedError) as raised:
            await execute(plugin)

        assert raised.value.__cause__ is install_error
        assert plugin_service.current_connection is first
        assert plugin_service.evicted == []
        assert not first.closed

    asyncio.run(_body())


def test_reconnect_evicts_superseded_connection_before_closing():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = PsycopgLikeConnection()
        plugin_service.replacements.append(PsycopgLikeConnection())
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeSuccessError):
            await execute(plugin)

        assert plugin_service.evicted == [(first, False)]
        assert first.closed

    asyncio.run(_body())


def test_reconnect_leaves_preserved_connection_open():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = PsycopgLikeConnection()
        plugin_service.replacements.append(PsycopgLikeConnection())
        plugin_service.preserve_previous = True
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeSuccessError):
            await execute(plugin)

        # Eviction only marks the connection; the plugin that preserved it can keep using it.
        assert plugin_service.evicted == [(first, False)]
        assert not first.closed

    asyncio.run(_body())


def test_terminal_reconnect_failure_evicts_only_previous_connection():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = PsycopgLikeConnection()
        replacement = PsycopgLikeConnection()
        plugin_service.replacements.append(replacement)
        plugin_service.install_error = RuntimeError("session state could not be applied")
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeFailedError):
            await execute(plugin)

        assert plugin_service.evicted == [(first, False)]
        assert first.closed
        assert replacement.closed
        with pytest.raises(ConnectionLifetimeExpiredError):
            await execute(plugin)

    asyncio.run(_body())


def test_failed_close_of_both_connections_keeps_reconnect_failure_as_cause():
    # ensure_closed() and the close() fallback both fail on each connection.
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = FailingAiomysqlLikeConnection("first")
        replacement = FailingAiomysqlLikeConnection("replacement")
        install_error = RuntimeError("session state could not be applied")
        plugin_service.replacements.append(replacement)
        # The plugin service keeps the previous connection, so only the plugin's cleanup closes it.
        plugin_service.preserve_previous = True
        plugin_service.install_error = install_error
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeFailedError) as raised:
            await execute(plugin)

        assert raised.value.__cause__ is install_error
        for connection in (first, replacement):
            assert connection.ensure_closed_calls == 1
            assert connection.close_calls == 1
        with pytest.raises(ConnectionLifetimeExpiredError):
            await execute(plugin)

    asyncio.run(_body())


def test_failed_close_of_unattached_replacement_keeps_reconnect_failure_as_cause():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = PsycopgLikeConnection()
        replacement = FailingPsycopgLikeConnection()
        install_error = RuntimeError("replacement rejected before install")
        plugin_service.replacements.append(replacement)

        async def reject(connection: Any, host_info: HostInfo) -> None:
            raise install_error

        plugin_service.set_current_connection = reject  # type: ignore[method-assign]
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeFailedError) as raised:
            await execute(plugin)

        assert raised.value.__cause__ is install_error
        assert replacement.close_calls == 1
        assert plugin_service.current_connection is first
        assert not first.closed

    asyncio.run(_body())


def test_failed_reconnect_keeps_previous_connection():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = PsycopgLikeConnection()
        connect_error = RuntimeError("host unreachable")
        plugin_service.connect_error = connect_error
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeFailedError) as raised:
            await execute(plugin)

        assert raised.value.__cause__ is connect_error
        assert plugin_service.current_connection is first
        assert not first.closed
        assert plugin_service.evicted == []

    asyncio.run(_body())


def test_failed_reconnect_is_retried_on_next_call():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        replacement = PsycopgLikeConnection()
        plugin_service.connect_error = RuntimeError("host unreachable")
        await open_connection(plugin, plugin_service, PsycopgLikeConnection())
        clock.advance_ms(LIFETIME_MS)
        with pytest.raises(ConnectionLifetimeFailedError):
            await execute(plugin)

        plugin_service.connect_error = None
        plugin_service.replacements.append(replacement)
        with pytest.raises(ConnectionLifetimeSuccessError):
            await execute(plugin)

        assert plugin_service.connect_hosts == [HOST, HOST]
        assert plugin_service.current_connection is replacement

    asyncio.run(_body())


def test_reconnect_closes_unattached_aiomysql_replacement_with_ensure_closed():
    async def _body() -> None:
        plugin_service, clock = FakeAsyncPluginService(), FakeClock()
        plugin = make_plugin(plugin_service, clock)
        first = AiomysqlLikeConnection()
        replacement = AiomysqlLikeConnection()
        install_error = RuntimeError("replacement rejected before install")
        plugin_service.replacements.append(replacement)

        async def reject(connection: Any, host_info: HostInfo) -> None:
            raise install_error

        plugin_service.set_current_connection = reject  # type: ignore[method-assign]
        await open_connection(plugin, plugin_service, first)
        clock.advance_ms(LIFETIME_MS)

        with pytest.raises(ConnectionLifetimeFailedError) as raised:
            await execute(plugin)

        assert raised.value.__cause__ is install_error
        assert replacement.ensure_closed_calls == 1
        assert replacement.closed
        assert first.ensure_closed_calls == 0
        assert not first.closed

    asyncio.run(_body())
