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

from threading import Event

import pytest

from aws_advanced_python_wrapper.custom_endpoint_plugin import \
    CustomEndpointMonitor
from aws_advanced_python_wrapper.hostinfo import HostInfo

_ENDPOINT_HOST = "my-endpoint.cluster-custom-xyz.us-east-2.rds.amazonaws.com"
_ENDPOINT = {
    "DBClusterEndpointIdentifier": "my-endpoint",
    "DBClusterIdentifier": "my-cluster",
    "Endpoint": _ENDPOINT_HOST,
    "CustomEndpointType": "READER",
    "StaticMembers": ["instance-1", "instance-2"],
    "ExcludedMembers": [],
}


@pytest.fixture
def session(mocker):
    session = mocker.MagicMock()
    session.client.return_value.describe_db_cluster_endpoints.return_value = {"DBClusterEndpoints": [_ENDPOINT]}
    return session


def _run_monitor_until(event, plugin_service, session):
    monitor = CustomEndpointMonitor(
        plugin_service, HostInfo(_ENDPOINT_HOST), "my-endpoint", "us-east-2", refresh_rate_ns=1_000_000, session=session)
    try:
        assert event.wait(timeout=5) is True
    finally:
        monitor.stop()
        monitor._thread.join(timeout=5)


def test_monitor_unchanged_info_renews_allowed_and_blocked_hosts(mocker, session):
    hosts_renewed = Event()

    def set_hosts(hosts):
        if allowed_and_blocked_hosts.call_count == 2:
            hosts_renewed.set()

    allowed_and_blocked_hosts = mocker.PropertyMock(side_effect=set_hosts)
    plugin_service = mocker.MagicMock()
    type(plugin_service).allowed_and_blocked_hosts = allowed_and_blocked_hosts

    _run_monitor_until(hosts_renewed, plugin_service, session)

    renewed_hosts = allowed_and_blocked_hosts.call_args_list[1].args[0]
    assert renewed_hosts.allowed_host_ids == {"instance-1", "instance-2"}


def test_monitor_unchanged_info_renews_endpoint_info(mocker, session):
    info_renewed = Event()
    info_cache = CustomEndpointMonitor._custom_endpoint_info_cache
    real_put = info_cache.put

    def renew_info(*args):
        real_put(*args)
        if info_put.call_count == 2:
            info_renewed.set()

    info_put = mocker.patch.object(info_cache, "put", side_effect=renew_info)

    _run_monitor_until(info_renewed, mocker.MagicMock(), session)

    assert info_put.call_args_list[1].args[0] == _ENDPOINT_HOST
