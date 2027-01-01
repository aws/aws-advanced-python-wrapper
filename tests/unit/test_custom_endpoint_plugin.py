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


def _run_until_third_poll_starts(mocker, plugin_service):
    session = mocker.MagicMock()
    describe = session.client.return_value.describe_db_cluster_endpoints
    third_poll_started = Event()

    def describe_endpoint(**kwargs):
        if describe.call_count == 3:
            third_poll_started.set()
        return {"DBClusterEndpoints": [_ENDPOINT]}

    describe.side_effect = describe_endpoint
    monitor = CustomEndpointMonitor(
        plugin_service, HostInfo(_ENDPOINT_HOST), "my-endpoint", "us-east-2", refresh_rate_ns=1_000_000, session=session)
    try:
        assert third_poll_started.wait(timeout=5)
    finally:
        monitor.stop()
        monitor._thread.join(timeout=5)


def test_monitor_unchanged_info_renews_allowed_and_blocked_hosts(mocker):
    allowed_and_blocked_hosts = mocker.PropertyMock()
    plugin_service = mocker.MagicMock()
    type(plugin_service).allowed_and_blocked_hosts = allowed_and_blocked_hosts

    _run_until_third_poll_starts(mocker, plugin_service)

    renewed_hosts = allowed_and_blocked_hosts.call_args_list[1].args[0]
    assert renewed_hosts.allowed_host_ids == {"instance-1", "instance-2"}


def test_monitor_unchanged_info_renews_endpoint_info(mocker):
    info_put = mocker.spy(CustomEndpointMonitor._custom_endpoint_info_cache, "put")

    _run_until_third_poll_starts(mocker, mocker.MagicMock())

    assert info_put.call_args_list[1].args[0] == _ENDPOINT_HOST
