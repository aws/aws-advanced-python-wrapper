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

import threading
import time
from datetime import timedelta
from unittest.mock import MagicMock

import pytest

from aws_advanced_python_wrapper.cluster_topology_monitor import \
    ClusterTopologyMonitorImpl
from aws_advanced_python_wrapper.errors import FailoverFailedError
from aws_advanced_python_wrapper.failover_v2_plugin import FailoverV2Plugin
from aws_advanced_python_wrapper.host_list_provider import RdsHostListProvider
from aws_advanced_python_wrapper.hostinfo import HostInfo, HostRole, Topology
from aws_advanced_python_wrapper.plugin_service import PluginServiceImpl
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.events import BatchingEventPublisher
from aws_advanced_python_wrapper.utils.monitor_service import MonitorService
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.utils.storage.storage_service import \
    StorageService

_CLUSTER_ID = "test-cluster"
_MINUTE_NS = 60 * 1_000_000_000


@pytest.fixture
def plugin_service_mock():
    mock = MagicMock()
    mock.force_connect.return_value = MagicMock()
    mock.is_network_exception.return_value = False
    mock.is_login_exception.return_value = False
    mock.get_host_role.return_value = HostRole.WRITER
    return mock


@pytest.fixture
def topology_utils_mock():
    mock = MagicMock()
    # A fresh tuple per query: a refresh waits for the stored topology object to change.
    mock.query_for_topology.side_effect = lambda *_: _topology()
    mock.get_writer_id_if_connected.return_value = "writer.com"
    mock.initial_host_info = HostInfo("writer.com", 5432, HostRole.WRITER)
    mock.instance_template = HostInfo("?.com", 5432)
    return mock


@pytest.fixture
def monitor_properties():
    props = Properties()
    WrapperProperties.TOPOLOGY_REFRESH_MS.set(props, "1000")
    WrapperProperties.CLUSTER_TOPOLOGY_HIGH_REFRESH_RATE_MS.set(props, "100")
    WrapperProperties.CLUSTER_ID.set(props, _CLUSTER_ID)
    return props


def _topology() -> Topology:
    return (HostInfo("writer.com", 5432, HostRole.WRITER),
            HostInfo("reader1.com", 5432, HostRole.READER),
            HostInfo("reader2.com", 5432, HostRole.READER))


@pytest.fixture
def expiration_clock(mocker):
    clock = [time.perf_counter_ns()]
    mocker.patch(
        "aws_advanced_python_wrapper.utils.storage.expiration_tracking_cache.perf_counter_ns",
        side_effect=lambda: clock[0])
    return clock


@pytest.fixture
def event_publisher():
    publisher = BatchingEventPublisher()
    yield publisher
    publisher.release_resources()


@pytest.fixture
def storage_service(mocker, event_publisher):
    storage = StorageService(event_publisher)
    storage.register(Topology, item_expiration_time=timedelta(minutes=5))
    mocker.patch.object(services_container, "get_storage_service", return_value=storage)
    return storage


@pytest.fixture
def monitor_service(mocker, event_publisher):
    service = MonitorService(event_publisher)
    mocker.patch.object(services_container, "get_monitor_service", return_value=service)
    yield service
    service.release_resources()


@pytest.fixture
def provider(plugin_service_mock, topology_utils_mock, monitor_properties, storage_service, monitor_service):
    return RdsHostListProvider(plugin_service_mock, plugin_service_mock, monitor_properties, topology_utils_mock)


def test_idle_monitor_disposed_after_expiration(
        provider, plugin_service_mock, monitor_service, expiration_clock):
    provider.refresh(MagicMock())
    monitor = monitor_service.get(ClusterTopologyMonitorImpl, _CLUSTER_ID)

    expiration_clock[0] += 16 * _MINUTE_NS
    monitor_service._run_cleanup()

    assert monitor_service.count(ClusterTopologyMonitorImpl) == 0
    assert monitor._monitor_thread.is_alive() is False
    plugin_service_mock.force_connect.return_value.close.assert_called()


def test_monitor_with_recent_topology_read_not_disposed(
        provider, event_publisher, monitor_service, expiration_clock):
    connection = MagicMock()
    provider.refresh(connection)
    monitor = monitor_service.get(ClusterTopologyMonitorImpl, _CLUSTER_ID)

    expiration_clock[0] += 10 * _MINUTE_NS
    provider.refresh(connection)
    event_publisher._drain_and_deliver()
    expiration_clock[0] += 6 * _MINUTE_NS
    monitor_service._run_cleanup()

    assert monitor_service.get(ClusterTopologyMonitorImpl, _CLUSTER_ID) is monitor
    assert monitor._monitor_thread.is_alive() is True


def test_monitoring_refresh_after_disposal_starts_new_monitor(
        provider, monitor_service, expiration_clock):
    provider.refresh(MagicMock())
    disposed = monitor_service.get(ClusterTopologyMonitorImpl, _CLUSTER_ID)
    expiration_clock[0] += 16 * _MINUTE_NS
    monitor_service._run_cleanup()

    hosts = provider.force_monitoring_refresh(False, 5)

    monitor = monitor_service.get(ClusterTopologyMonitorImpl, _CLUSTER_ID)
    assert monitor is not None
    assert monitor is not disposed
    assert monitor._monitor_thread.is_alive() is True
    assert hosts == _topology()


def test_monitoring_refresh_during_sweep_keeps_monitor(
        mocker, provider, monitor_service, expiration_clock):
    provider.refresh(MagicMock())
    monitor = monitor_service.get(ClusterTopologyMonitorImpl, _CLUSTER_ID)
    expiration_clock[0] += 16 * _MINUTE_NS
    # Runs a sweep right after each lookup releases the cache lock, which is
    # where a sweep on the cleanup thread can land.
    entries = monitor_service._monitor_caches[ClusterTopologyMonitorImpl].cache._cache

    def sweep_after(lookup):
        def call(*args):
            result = lookup(*args)
            monitor_service._run_cleanup()
            return result
        return call

    for name in ("get", "compute_if_absent", "compute_if_present"):
        mocker.patch.object(entries, name, side_effect=sweep_after(getattr(entries, name)))

    hosts = provider.force_monitoring_refresh(False, 1)

    assert hosts == _topology()
    assert monitor._monitor_thread.is_alive() is True


def test_dispose_closes_host_monitor_connections(
        provider, plugin_service_mock, topology_utils_mock, monitor_service, expiration_clock):
    topology_utils_mock.get_writer_id_if_connected.return_value = None
    connections = []
    host_monitors_connected = threading.Event()

    def connect(*args):
        connection = MagicMock()
        connections.append(connection)
        if len(connections) >= 4:
            host_monitors_connected.set()
        return connection

    plugin_service_mock.force_connect.side_effect = connect
    provider.refresh(MagicMock())
    monitor = monitor_service.get(ClusterTopologyMonitorImpl, _CLUSTER_ID)
    assert host_monitors_connected.wait(5) is True

    expiration_clock[0] += 16 * _MINUTE_NS
    monitor_service._run_cleanup()

    assert [c for c in connections if not c.close.called] == []
    assert [t.name for t in threading.enumerate() if t.name.startswith(_CLUSTER_ID)] == []
    assert monitor._monitor_thread.is_alive() is False


def test_dispose_closes_connections_of_host_monitors_mid_connect(
        provider, plugin_service_mock, topology_utils_mock, monitor_service, expiration_clock):
    topology_utils_mock.get_writer_id_if_connected.return_value = None
    connections = []
    host_monitors_connecting = threading.Event()
    release_host_monitor_connects = threading.Event()

    def connect(*args):
        connection = MagicMock()
        connections.append(connection)
        if len(connections) == 1:
            return connection
        if len(connections) >= 4:
            host_monitors_connecting.set()
        release_host_monitor_connects.wait(5)
        return connection

    plugin_service_mock.force_connect.side_effect = connect
    provider.force_monitoring_refresh(False, 0)
    monitor = monitor_service.get(ClusterTopologyMonitorImpl, _CLUSTER_ID)
    assert host_monitors_connecting.wait(5) is True

    expiration_clock[0] += 16 * _MINUTE_NS
    cleanup = threading.Thread(target=monitor_service._run_cleanup)
    cleanup.start()
    cleanup.join(0.2)
    release_host_monitor_connects.set()
    cleanup.join(5)

    assert cleanup.is_alive() is False
    assert [c for c in connections if not c.close.called] == []
    assert [t.name for t in threading.enumerate() if t.name.startswith(_CLUSTER_ID)] == []
    assert monitor._monitor_thread.is_alive() is False


def test_reader_failover_after_disposal_and_topology_expiry_fails_fast(
        provider, plugin_service_mock, storage_service, monitor_service, expiration_clock, wait_then_return):
    provider.refresh(MagicMock())
    expiration_clock[0] += 16 * _MINUTE_NS
    monitor_service._run_cleanup()
    storage_service.clear(Topology)
    # Holds the new monitor's first connect, as a real one takes longer than
    # the zero-timeout refresh that reader failover makes.
    release_connect = threading.Event()
    plugin_service_mock.force_connect.side_effect = wait_then_return(release_connect, MagicMock())
    plugin_service = PluginServiceImpl(
        MagicMock(), Properties({"host": "writer.com"}), lambda: None, MagicMock(), MagicMock())
    plugin_service._all_hosts = _topology()
    plugin_service.host_list_provider = provider
    props = Properties()
    WrapperProperties.FAILOVER_TIMEOUT_SEC.set(props, 1)
    plugin = FailoverV2Plugin(plugin_service, props)

    start_sec = time.perf_counter()
    with pytest.raises(FailoverFailedError, match="Unable to refresh host list"):
        plugin._failover_reader()
    elapsed_sec = time.perf_counter() - start_sec
    release_connect.set()

    assert elapsed_sec < 0.5
    assert plugin_service.all_hosts == _topology()
