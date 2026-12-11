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

import time

import pytest

from aws_advanced_python_wrapper.custom_endpoint_plugin import (
    CustomEndpointMonitor, CustomEndpointPlugin)
from aws_advanced_python_wrapper.hostinfo import HostInfo
from aws_advanced_python_wrapper.pep249_methods import DbApiMethod
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.monitor_service import MonitorService
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)

_ENDPOINT_HOST = "custom.cluster-custom-xyz.us-east-1.rds.amazonaws.com"
_MINUTE_NS = 60 * 1_000_000_000


@pytest.fixture
def expiration_clock(mocker):
    clock = [time.perf_counter_ns()]
    mocker.patch(
        "aws_advanced_python_wrapper.utils.storage.expiration_tracking_cache.perf_counter_ns",
        side_effect=lambda: clock[0])
    return clock


@pytest.fixture
def monitor_service(mocker):
    service = MonitorService(mocker.MagicMock())
    mocker.patch.object(services_container, "get_monitor_service", return_value=service)
    yield service
    service.release_resources()


@pytest.fixture
def mock_session(mocker):
    session = mocker.MagicMock()
    session.client.return_value.describe_db_cluster_endpoints.return_value = {
        "DBClusterEndpoints": [{
            "DBClusterEndpointIdentifier": "custom",
            "DBClusterIdentifier": "cluster",
            "Endpoint": _ENDPOINT_HOST,
            "CustomEndpointType": "ANY",
            "StaticMembers": ["instance-1"],
            "ExcludedMembers": []}]}
    mocker.patch("aws_advanced_python_wrapper.custom_endpoint_plugin.Session", return_value=session)
    return session


@pytest.fixture
def plugin(mocker, monitor_service, mock_session):
    props = Properties({WrapperProperties.WAIT_FOR_CUSTOM_ENDPOINT_INFO.name: False})
    plugin = CustomEndpointPlugin(mocker.MagicMock(), props)
    plugin.connect(
        mocker.MagicMock(), mocker.MagicMock(), HostInfo(_ENDPOINT_HOST), props, True, mocker.MagicMock())
    return plugin


def test_idle_monitor_disposed_after_expiration(plugin, monitor_service, expiration_clock):
    monitor = monitor_service.get(CustomEndpointMonitor, _ENDPOINT_HOST)

    expiration_clock[0] += 16 * _MINUTE_NS
    monitor_service._run_cleanup()

    assert monitor_service.count(CustomEndpointMonitor) == 0
    monitor._thread.join(5)
    assert monitor._thread.is_alive() is False


def test_monitor_used_by_execute_not_disposed(mocker, plugin, monitor_service, expiration_clock):
    monitor = monitor_service.get(CustomEndpointMonitor, _ENDPOINT_HOST)

    expiration_clock[0] += 10 * _MINUTE_NS
    plugin.execute(mocker.MagicMock(), DbApiMethod.CURSOR_EXECUTE.method_name, mocker.MagicMock())
    expiration_clock[0] += 6 * _MINUTE_NS
    monitor_service._run_cleanup()

    assert monitor_service.get(CustomEndpointMonitor, _ENDPOINT_HOST) is monitor
    assert monitor._thread.is_alive() is True
