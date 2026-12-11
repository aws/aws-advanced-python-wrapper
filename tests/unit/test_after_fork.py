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

import gc
import json
import os
import threading
import warnings
from threading import RLock
from time import perf_counter_ns
from typing import Callable
from unittest.mock import MagicMock
from weakref import WeakSet, ref

import pytest

from aws_advanced_python_wrapper.aio import cleanup as aio_cleanup
from aws_advanced_python_wrapper.aio import \
    host_monitoring_plugin as aio_host_monitoring
from aws_advanced_python_wrapper.aurora_connection_tracker_plugin import (
    AuroraConnectionTrackerPlugin, OpenedConnectionTracker)
from aws_advanced_python_wrapper.aws_credentials_manager import \
    AwsCredentialsManager
from aws_advanced_python_wrapper.blue_green_plugin import BlueGreenPlugin
from aws_advanced_python_wrapper.connection_provider import \
    ConnectionProviderManager
from aws_advanced_python_wrapper.custom_endpoint_plugin import \
    CustomEndpointMonitor
from aws_advanced_python_wrapper.database_dialect import DatabaseDialectManager
from aws_advanced_python_wrapper.encryption import key_manager
from aws_advanced_python_wrapper.fastest_response_strategy_plugin import \
    HostResponseTimeService
from aws_advanced_python_wrapper.host_selector import RoundRobinHostSelector
from aws_advanced_python_wrapper.limitless_plugin import LimitlessRouterService
from aws_advanced_python_wrapper.plugin_service import PluginServiceImpl
from aws_advanced_python_wrapper.sql_alchemy_connection_provider import \
    SqlAlchemyPooledConnectionProvider
from aws_advanced_python_wrapper.utils import (after_fork, decorators,
                                               services_container)


class _FakeMonitor:
    def __init__(self) -> None:
        self.pid = os.getpid()

    def stop(self) -> None:
        pass

    def close(self) -> None:
        pass

    @property
    def can_dispose(self) -> bool:
        return True

    @property
    def last_activity_ns(self) -> int:
        return perf_counter_ns()


@pytest.fixture
def parent_state():
    tracked_connection = MagicMock()

    async def shutdown_hook() -> None:
        pass

    services_container.get_monitor_service().run_if_absent(_FakeMonitor, "cluster-1", _FakeMonitor)
    BlueGreenPlugin._status_providers.put("1", MagicMock())
    OpenedConnectionTracker._opened_connections["instance-1:5432"] = WeakSet([tracked_connection])
    AwsCredentialsManager._clients["secretsmanager"] = MagicMock()
    aio_cleanup.register_shutdown_hook(shutdown_hook)
    yield
    aio_cleanup.clear_shutdown_hooks()
    AwsCredentialsManager.release_resources()
    OpenedConnectionTracker._opened_connections.clear()
    BlueGreenPlugin._status_providers.clear()
    services_container.release_resources()


def _child_state() -> dict:
    monitor = services_container.get_monitor_service().run_if_absent(_FakeMonitor, "cluster-1", _FakeMonitor)
    state = {
        "monitor_created_in_child": monitor.pid == os.getpid(),
        "status_providers": len(BlueGreenPlugin._status_providers),
        "tracked_hosts": len(OpenedConnectionTracker._opened_connections),
        "aws_clients": len(AwsCredentialsManager._clients),
        "shutdown_hooks": len(aio_cleanup._registered_shutdown_hooks),
        "thread_names": [thread.name for thread in threading.enumerate()],
    }
    services_container.release_resources()
    return state


def _run_in_forked_child(get_state: Callable[[], dict]) -> dict:
    read_fd, write_fd = os.pipe()
    with warnings.catch_warnings():
        # Python 3.12+ warns when a process with threads forks, which is the case these tests cover.
        warnings.filterwarnings("ignore", message="This process .* is multi-threaded", category=DeprecationWarning)
        pid = os.fork()
    if pid == 0:
        try:
            os.close(read_fd)
            os.write(write_fd, json.dumps(get_state()).encode())
        except BaseException:
            os._exit(1)
        os._exit(0)

    os.close(write_fd)
    with os.fdopen(read_fd, "rb") as reader:
        output = reader.read()
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    return json.loads(output)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_forked_child_drops_parent_wrapper_state(parent_state):
    state = _run_in_forked_child(_child_state)

    assert state["monitor_created_in_child"] is True
    assert state["status_providers"] == 0
    assert state["tracked_hosts"] == 0
    assert state["aws_clients"] == 0
    assert state["shutdown_hooks"] == 0
    assert "MonitorService-Cleanup" in state["thread_names"]
    assert "BatchingEventPublisher" in state["thread_names"]


def _hold_in_another_thread(lock):
    acquired = threading.Event()
    release = threading.Event()

    def hold():
        with lock:
            acquired.set()
            release.wait()

    holder = threading.Thread(target=hold, name="ParentLockHolder")
    holder.start()
    acquired.wait()
    return release, holder


@pytest.mark.parametrize("reset_after_fork, get_lock", [
    pytest.param(AuroraConnectionTrackerPlugin._reset_after_fork, lambda: AuroraConnectionTrackerPlugin._refresh_lock,
                 id="tracker_refresh_lock"),
    pytest.param(LimitlessRouterService._reset_after_fork,
                 lambda: LimitlessRouterService._force_get_limitless_routers_lock_map.compute_if_absent("cluster-1", lambda _: RLock()),
                 id="limitless_router_lock"),
    pytest.param(decorators._reset_after_fork, lambda: decorators._abandoned_connections_lock, id="abandoned_connections_lock"),
    pytest.param(ConnectionProviderManager._reset_after_fork, lambda: ConnectionProviderManager._lock, id="connection_provider_lock"),
    pytest.param(HostResponseTimeService._reset_after_fork, lambda: HostResponseTimeService._lock, id="response_time_service_lock"),
    pytest.param(key_manager._reset_after_fork, lambda: key_manager._FILTER_LOCK, id="kms_filter_lock"),
    pytest.param(DatabaseDialectManager._reset_after_fork, lambda: DatabaseDialectManager._known_endpoint_dialects._lock,
                 id="known_endpoint_dialects_lock"),
    pytest.param(PluginServiceImpl._reset_after_fork, lambda: PluginServiceImpl._host_availability_expiring_cache._lock,
                 id="host_availability_lock"),
    pytest.param(RoundRobinHostSelector._reset_after_fork, lambda: RoundRobinHostSelector._round_robin_cache._lock,
                 id="round_robin_lock"),
    pytest.param(CustomEndpointMonitor._reset_after_fork, lambda: CustomEndpointMonitor._custom_endpoint_info_cache._lock,
                 id="custom_endpoint_info_lock"),
])
def test_reset_after_fork_replaces_lock_held_by_parent_thread(reset_after_fork, get_lock):
    release, holder = _hold_in_another_thread(get_lock())
    try:
        reset_after_fork()

        lock = get_lock()
        assert lock.acquire(timeout=1) is True
        lock.release()
    finally:
        release.set()
        holder.join()


def _shared_locks_and_pools() -> dict:
    return {
        "tracker_refresh_lock": AuroraConnectionTrackerPlugin._refresh_lock,
        "limitless_router_locks": LimitlessRouterService._force_get_limitless_routers_lock_map,
        "abandoned_connections_lock": decorators._abandoned_connections_lock,
        "connection_provider_lock": ConnectionProviderManager._lock,
        "response_time_service_lock": HostResponseTimeService._lock,
        "kms_filter_lock": key_manager._FILTER_LOCK,
        "database_pools": SqlAlchemyPooledConnectionProvider._database_pools,
        "known_endpoint_dialects": DatabaseDialectManager._known_endpoint_dialects,
        "host_availability": PluginServiceImpl._host_availability_expiring_cache,
        "round_robin": RoundRobinHostSelector._round_robin_cache,
        "custom_endpoint_info": CustomEndpointMonitor._custom_endpoint_info_cache,
    }


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_forked_child_replaces_shared_locks_and_pools():
    inherited = _shared_locks_and_pools()

    replaced = _run_in_forked_child(
        lambda: {name: value is not inherited[name] for name, value in _shared_locks_and_pools().items()})

    assert replaced == {name: True for name in inherited}


@pytest.mark.parametrize("reset_after_fork, get_inherited", [
    pytest.param(SqlAlchemyPooledConnectionProvider._reset_after_fork, lambda: SqlAlchemyPooledConnectionProvider._database_pools,
                 id="database_pools"),
    pytest.param(BlueGreenPlugin._reset_after_fork, lambda: BlueGreenPlugin._status_providers, id="blue_green_status_providers"),
])
def test_reset_after_fork_keeps_inherited_objects_alive(reset_after_fork, get_inherited):
    inherited = ref(get_inherited())
    try:
        reset_after_fork()
        gc.collect()

        assert inherited() is not None
    finally:
        after_fork._kept_objects.clear()


def _efm_shutdown_hook_after_first_use() -> dict:
    aio_host_monitoring._register_shutdown_hook_once()
    return {"registered": aio_host_monitoring._stop_all_monitors in aio_cleanup._registered_shutdown_hooks}


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_forked_child_registers_efm_shutdown_hook_again():
    aio_host_monitoring._register_shutdown_hook_once()
    try:
        state = _run_in_forked_child(_efm_shutdown_hook_after_first_use)
    finally:
        aio_host_monitoring._reset_monitor_registry()
        aio_cleanup.clear_shutdown_hooks()

    assert state["registered"] is True


def test_register_after_fork_registers_reset_for_child(mocker):
    fake_os = mocker.patch.object(after_fork, "os")
    reset = mocker.MagicMock()

    after_fork.register_after_fork(reset)

    fake_os.register_at_fork.assert_called_once_with(after_in_child=reset)


def test_register_after_fork_skips_platforms_without_register_at_fork(mocker):
    fake_os = mocker.patch.object(after_fork, "os", spec=[])

    after_fork.register_after_fork(mocker.MagicMock())

    assert fake_os.mock_calls == []


def test_keep_after_fork_keeps_objects_alive():
    kept = MagicMock()
    kept_ref = ref(kept)
    try:
        after_fork.keep_after_fork(kept)
        del kept
        gc.collect()

        assert kept_ref() is not None
    finally:
        after_fork._kept_objects.clear()
