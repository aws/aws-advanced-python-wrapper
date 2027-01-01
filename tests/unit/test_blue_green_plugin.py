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

from typing import Any, Optional, Tuple
from unittest.mock import MagicMock, patch

import psycopg
import pytest

from aws_advanced_python_wrapper.blue_green_plugin import (
    BlueGreenPhase, BlueGreenRole, BlueGreenStatus, BlueGreenStatusMonitor,
    BlueGreenStatusProvider, SubstituteConnectRouting,
    SuspendUntilCorrespondingHostFoundConnectRouting)
from aws_advanced_python_wrapper.database_dialect import BlueGreenDialect
from aws_advanced_python_wrapper.errors import AwsConnectError
from aws_advanced_python_wrapper.federated_plugin import FederatedAuthPlugin
from aws_advanced_python_wrapper.hostinfo import HostInfo
from aws_advanced_python_wrapper.iam_plugin import IamAuthPlugin
from aws_advanced_python_wrapper.okta_plugin import OktaAuthPlugin
from aws_advanced_python_wrapper.utils.concurrent import ConcurrentDict
from aws_advanced_python_wrapper.utils.iam_utils import IamAuthUtils
from aws_advanced_python_wrapper.utils.messages import Messages
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.utils.rds_utils import RdsUtils
from aws_advanced_python_wrapper.utils.value_container import ValueContainer

BG_ID = "1"
PORT = 3306
BLUE_HOST = "database-1.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
BLUE_IP = "10.0.1.10"
GREEN_HOST = "database-1-green-abc123.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
GREEN_IP = "10.0.1.20"


def test_blue_green_log_message_keys_resolve():
    """Regression (parity review): both Blue/Green keys referenced by logger
    calls exist in the bundle. The formatted
    WaitConnectUntilCorrespondingHostFound call previously raised
    NotInResourceBundleError whenever DEBUG logging was enabled during a
    switchover (Logger's formatted path has no missing-key guard)."""
    formatted = Messages.get_formatted(
        "SuspendConnectRouting.WaitConnectUntilCorrespondingHostFound", "host-1")
    assert "host-1" in formatted
    assert Messages.get("BlueGreenStatusProvider.AllGreenHostsChangedName")


@pytest.mark.parametrize("auth_plugin", [FederatedAuthPlugin, OktaAuthPlugin])
def test_substitute_connect_routing_to_an_ip_sets_the_iam_host_for_federated_and_okta_auth(auth_plugin):
    """The ADFS and Okta plugins get an IAM token for the host they connect to and reject an IP, so a connect
    substituted by an IP sets the IAM host for them as it does for the IAM plugin."""
    plugin_service = MagicMock()
    plugin_service.is_plugin_in_use.side_effect = lambda plugin_class: plugin_class is auth_plugin
    routing = SubstituteConnectRouting(
        HostInfo(GREEN_IP, PORT), BLUE_HOST, BlueGreenRole.SOURCE, (HostInfo(GREEN_HOST, PORT),))

    routing.apply(MagicMock(), HostInfo(BLUE_HOST, PORT), Properties(), True, MagicMock(), plugin_service)

    rerouted_props = plugin_service.connect.call_args.args[1]
    assert WrapperProperties.IAM_HOST.get(rerouted_props) == GREEN_HOST


def test_status_monitor_reconnect_by_ip_sets_iam_host_to_host_name():
    plugin_service = MagicMock()
    plugin_service.database_dialect = MagicMock(spec=BlueGreenDialect)
    monitor = BlueGreenStatusMonitor(
        BlueGreenRole.SOURCE, BG_ID, HostInfo(BLUE_HOST, PORT), plugin_service, Properties(), {})
    monitor._connection_host_info = HostInfo(BLUE_HOST, PORT)
    monitor._connected_ip_address = BLUE_IP
    monitor.use_ip_address.set()

    monitor._open_connection_task()

    host_info, props = plugin_service.force_connect.call_args.args
    assert host_info.host == BLUE_IP
    assert host_info.dns_name == BLUE_HOST
    assert WrapperProperties.IAM_HOST.get(props) == BLUE_HOST
    assert IamAuthUtils.get_iam_host(props, host_info) == BLUE_HOST


def _corresponding_hosts() -> ConcurrentDict[str, Tuple[HostInfo, Optional[HostInfo]]]:
    corresponding_hosts: ConcurrentDict[str, Tuple[HostInfo, Optional[HostInfo]]] = ConcurrentDict()
    corresponding_hosts.put_all({BLUE_HOST: (HostInfo(BLUE_HOST, PORT), HostInfo(GREEN_HOST, PORT))})
    return corresponding_hosts


def test_suspend_until_corresponding_host_found_does_not_wait_for_a_known_host_given_in_upper_case():
    """The corresponding hosts are keyed by lower-case host name, so a host given in upper case whose
    corresponding host is already known continues at once."""
    plugin_service = MagicMock()
    plugin_service.get_status.return_value = BlueGreenStatus(
        BG_ID, BlueGreenPhase.POST, corresponding_hosts=_corresponding_hosts())
    props = Properties({WrapperProperties.BG_CONNECT_TIMEOUT_MS.name: 500})
    routing = SuspendUntilCorrespondingHostFoundConnectRouting(BLUE_HOST, BlueGreenRole.SOURCE, BG_ID)

    with patch.object(routing, "delay", wraps=routing.delay) as delay:
        assert routing.apply(MagicMock(), HostInfo(BLUE_HOST.upper(), PORT), props, True, MagicMock(), plugin_service) is None
    delay.assert_not_called()


def test_suspend_until_corresponding_host_found_continues_when_a_host_given_in_upper_case_is_found():
    """A host given in upper case continues once a later status has its corresponding host, instead of waiting
    out bg_connect_timeout_ms."""
    found = BlueGreenStatus(BG_ID, BlueGreenPhase.POST, corresponding_hosts=_corresponding_hosts())
    statuses = iter([BlueGreenStatus(BG_ID, BlueGreenPhase.POST)])
    plugin_service = MagicMock()
    plugin_service.get_status.side_effect = lambda *args: next(statuses, found)
    props = Properties({WrapperProperties.BG_CONNECT_TIMEOUT_MS.name: 500})
    routing = SuspendUntilCorrespondingHostFoundConnectRouting(BLUE_HOST, BlueGreenRole.SOURCE, BG_ID)

    assert routing.apply(MagicMock(), HostInfo(BLUE_HOST.upper(), PORT), props, True, MagicMock(), plugin_service) is None


def test_post_status_routings_register_iam_success_for_their_own_green_host():
    blue_reader = "database-1.cluster-ro-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
    green_reader = "database-1-green-abc123.cluster-ro-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
    provider = BlueGreenStatusProvider.__new__(BlueGreenStatusProvider)
    provider._blue_dns_update_completed = False
    provider._all_green_hosts_changed_name = False
    provider._green_dns_removed = True
    provider._rds_utils = RdsUtils()
    provider._host_ip_addresses = {}
    provider._iam_auth_success_hosts = ConcurrentDict()
    provider._interim_statuses = [MagicMock(port=PORT), None]
    provider._roles_by_host = {BLUE_HOST: BlueGreenRole.SOURCE, blue_reader: BlueGreenRole.SOURCE}
    provider._corresponding_hosts = {
        BLUE_HOST: (HostInfo(BLUE_HOST, PORT), HostInfo(GREEN_HOST, PORT)),
        blue_reader: (HostInfo(blue_reader, PORT), HostInfo(green_reader, PORT)),
    }
    provider._register_iam_host = MagicMock()
    registered = {}

    for routing in provider._get_post_status_connect_routings():
        routing._iam_auth_success_handler("iam-host")
        registered[routing._endpoint.split(":")[0]] = provider._register_iam_host.call_args.args[0]

    assert registered == {BLUE_HOST: GREEN_HOST, blue_reader: green_reader}


def _verify_certificate(certificate_host: str, host_info: HostInfo) -> str:
    """Verifies the host name as libpq does with sslmode=verify-full. Returns the verified name as the connection."""
    verified_host = host_info.dns_name or host_info.host
    if verified_host != certificate_host:
        raise psycopg.OperationalError(
            f'connection failed: connection to server at "{host_info.host}", port {PORT} failed: server certificate for '
            f'"{certificate_host}" (and 3 other names) does not match host name "{verified_host}"')
    return verified_host


def _apply_post_routing(plugin_service: MagicMock) -> Any:
    routing = SubstituteConnectRouting(
        HostInfo(GREEN_HOST, PORT).with_ip_address(GREEN_IP), BLUE_HOST, BlueGreenRole.SOURCE,
        (HostInfo(GREEN_HOST, PORT), HostInfo(BLUE_HOST, PORT)))
    return routing.apply(MagicMock(), HostInfo(BLUE_HOST, PORT), Properties(), True, MagicMock(), plugin_service)


@pytest.mark.parametrize("certificate_host, expected_attempts", [
    pytest.param(GREEN_HOST, [GREEN_HOST], id="before the certificate is regenerated"),
    pytest.param(BLUE_HOST, [GREEN_HOST, BLUE_HOST], id="after the certificate is regenerated"),
])
def test_substitute_connect_routing_to_an_ip_verifies_the_certificate_against_a_host_name(certificate_host, expected_attempts):
    plugin_service = MagicMock()
    plugin_service.is_plugin_in_use.return_value = False
    plugin_service.connect.side_effect = lambda host_info, *args: _verify_certificate(certificate_host, host_info)

    assert _apply_post_routing(plugin_service) == certificate_host

    hosts = [call.args[0] for call in plugin_service.connect.call_args_list]
    assert [host.host for host in hosts] == [GREEN_IP] * len(expected_attempts)
    assert [host.dns_name for host in hosts] == expected_attempts


def test_substitute_connect_routing_with_iam_tries_the_requested_host_name_when_the_certificate_was_regenerated():
    """The IAM plugin wraps the driver's error."""
    def connect(host_info, props, *args):
        try:
            return _verify_certificate(BLUE_HOST, host_info)
        except psycopg.OperationalError as e:
            raise AwsConnectError("connect failed") from e

    plugin_service = MagicMock()
    plugin_service.is_plugin_in_use.side_effect = lambda plugin_class: plugin_class is IamAuthPlugin
    plugin_service.connect.side_effect = connect

    assert _apply_post_routing(plugin_service) == BLUE_HOST


def test_substitute_connect_routing_to_an_ip_fails_when_the_certificate_is_for_another_host():
    plugin_service = MagicMock()
    plugin_service.is_plugin_in_use.return_value = False
    plugin_service.connect.side_effect = lambda host_info, *args: _verify_certificate("other.example.com", host_info)

    with pytest.raises(psycopg.OperationalError, match="does not match host name"):
        _apply_post_routing(plugin_service)

    # Only names of the two hosts are tried, never the IP address or no name at all.
    assert [call.args[0].dns_name for call in plugin_service.connect.call_args_list] == [GREEN_HOST, BLUE_HOST]


def test_substitute_connect_routing_to_an_ip_does_not_try_again_after_another_error():
    plugin_service = MagicMock()
    plugin_service.is_plugin_in_use.return_value = False
    plugin_service.connect.side_effect = psycopg.OperationalError("connection failed: Connection refused")

    with pytest.raises(psycopg.OperationalError, match="Connection refused"):
        _apply_post_routing(plugin_service)

    plugin_service.connect.assert_called_once()


def test_routings_to_an_ip_keep_the_name_the_ip_belongs_to():
    provider = BlueGreenStatusProvider.__new__(BlueGreenStatusProvider)
    provider._blue_dns_update_completed = False
    provider._all_green_hosts_changed_name = False
    provider._green_dns_removed = True
    provider._rds_utils = RdsUtils()
    provider._host_ip_addresses = {BLUE_HOST: ValueContainer.of(BLUE_IP), GREEN_HOST: ValueContainer.of(GREEN_IP)}
    provider._iam_auth_success_hosts = ConcurrentDict()
    provider._interim_statuses = [MagicMock(port=PORT), None]
    provider._roles_by_host = {BLUE_HOST: BlueGreenRole.SOURCE}
    provider._corresponding_hosts = _corresponding_hosts()

    for routings, ip_address, host in (
            (provider._get_blue_ip_address_connect_routings(), BLUE_IP, BLUE_HOST),
            (provider._get_post_status_connect_routings(), GREEN_IP, GREEN_HOST)):
        substitutes = [(routing._substitute_host_info.host, routing._substitute_host_info.dns_name) for routing in routings]
        assert substitutes == [(ip_address, host)] * 2
