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

"""Endpoint matching of the sync Blue/Green routings (issue #1352).

The status provider gives a routing an endpoint of the form ``host``,
``host:port``, ``ip`` or ``ip:port``. These tests build the routings with
those endpoints and check that they match the host they name, and that a
connection to that host is then routed by them.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Tuple
from unittest.mock import MagicMock, patch

import pytest

from aws_advanced_python_wrapper.blue_green_plugin import (
    BlueGreenPhase, BlueGreenPlugin, BlueGreenRole, BlueGreenStatus,
    BlueGreenStatusMonitor, BlueGreenStatusProvider, RejectConnectRouting,
    SubstituteConnectRouting, SuspendConnectRouting, SuspendExecuteRouting,
    SuspendUntilCorrespondingHostFoundConnectRouting)
from aws_advanced_python_wrapper.database_dialect import BlueGreenDialect
from aws_advanced_python_wrapper.hostinfo import HostInfo
from aws_advanced_python_wrapper.pep249_methods import DbApiMethod
from aws_advanced_python_wrapper.utils.concurrent import ConcurrentDict
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          PropertiesUtils,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.utils.value_container import ValueContainer

BG_ID = "1"
PORT = 3306
BLUE_HOST = "database-1.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
GREEN_HOST = "database-1-green-abc123.cluster-c1a2b3c4d5e6.us-east-1.rds.amazonaws.com"
BLUE_IP = "10.0.1.10"
GREEN_IP = "10.0.1.20"


@pytest.fixture(autouse=True)
def no_status_monitors(monkeypatch):
    # A real status provider starts monitor threads that query the database; these tests publish the status
    # themselves.
    monkeypatch.setattr(BlueGreenPlugin, "_init_status_provider", lambda self: None)
    yield
    BlueGreenPlugin._status_providers.clear()


def _connect(status: BlueGreenStatus, host_info: HostInfo) -> Any:
    plugin_service = MagicMock()
    plugin_service.network_bound_methods = set()
    plugin_service.get_status.return_value = status
    plugin_service.is_plugin_in_use.return_value = False
    # Each fake connection remembers the host it was opened to: a routing opens the host it is given through the
    # plugin service, and connect_func opens the host the caller asked for.
    plugin_service.connect.side_effect = \
        lambda target_host, props, plugin_to_skip=None: SimpleNamespace(host=target_host.host)
    plugin = BlueGreenPlugin(plugin_service, Properties())

    return plugin.connect(
        target_driver_func=MagicMock(),
        driver_dialect=MagicMock(),
        host_info=host_info,
        props=Properties(),
        is_initial_connection=True,
        connect_func=lambda: SimpleNamespace(host=host_info.host))


def test_routings_match_the_endpoints_the_status_provider_builds():
    """Each routing built with an endpoint of the form the status provider uses matches a host with that name and
    port, so the routing applies to connections and calls on that host."""
    blue = HostInfo(BLUE_HOST, PORT)
    blue_ip = HostInfo(BLUE_IP, PORT)
    cases = [
        (SubstituteConnectRouting(blue_ip, BLUE_HOST, BlueGreenRole.SOURCE, (blue,)), HostInfo(BLUE_HOST)),
        (SubstituteConnectRouting(blue_ip, f"{BLUE_HOST}:{PORT}", BlueGreenRole.SOURCE, (blue,)), blue),
        # A host name given in upper case still has a role, since the role lookup ignores case.
        (SubstituteConnectRouting(blue_ip, f"{BLUE_HOST}:{PORT}", BlueGreenRole.SOURCE, (blue,)),
         HostInfo(BLUE_HOST.upper(), PORT)),
        (SuspendUntilCorrespondingHostFoundConnectRouting(BLUE_HOST, BlueGreenRole.SOURCE, BG_ID), HostInfo(BLUE_HOST)),
        (SuspendUntilCorrespondingHostFoundConnectRouting(f"{BLUE_HOST}:{PORT}", None, BG_ID), blue),
        (SuspendConnectRouting(BLUE_IP, None, BG_ID), HostInfo(BLUE_IP)),
        (SuspendConnectRouting(f"{BLUE_IP}:{PORT}", None, BG_ID), blue_ip),
        (SuspendExecuteRouting(BLUE_IP, None, BG_ID), HostInfo(BLUE_IP)),
        (SuspendExecuteRouting(f"{BLUE_IP}:{PORT}", None, BG_ID), blue_ip),
    ]

    misses = [f"{type(routing).__name__} for {host_info.get_host_and_port()}"
              for routing, host_info in cases if not routing.is_match(host_info, BlueGreenRole.SOURCE)]
    assert misses == [], f"C5: {len(misses)} of {len(cases)} routings did not match the host they name: {misses}"


def test_routings_do_not_match_another_host_port_or_role():
    """A routing with an endpoint doesn't match another host, the same host on another port, a host in the other
    role, or no host; a routing without an endpoint doesn't match the other role."""
    routing = SubstituteConnectRouting(
        HostInfo(GREEN_IP, PORT), f"{BLUE_HOST}:{PORT}", BlueGreenRole.SOURCE, (HostInfo(BLUE_HOST, PORT),))

    assert routing.is_match(HostInfo(GREEN_HOST, PORT), BlueGreenRole.SOURCE) is False
    assert routing.is_match(HostInfo(BLUE_HOST, PORT + 1), BlueGreenRole.SOURCE) is False
    assert routing.is_match(HostInfo(BLUE_HOST, PORT), BlueGreenRole.TARGET) is False
    assert routing.is_match(None, BlueGreenRole.SOURCE) is False
    assert SuspendConnectRouting(BLUE_IP, None, BG_ID).is_match(HostInfo(GREEN_IP), BlueGreenRole.SOURCE) is False
    assert SuspendExecuteRouting(None, BlueGreenRole.SOURCE, BG_ID).is_match(
        HostInfo(GREEN_HOST, PORT), BlueGreenRole.TARGET) is False


# If a routing returns no connection, the connect loop tries again for as long as the status stays the same,
# which here is for ever; the timeout ends such a call.
@pytest.mark.timeout(20)
def test_connect_during_post_goes_to_the_green_ip():
    """During POST, a new connection to the blue host and port is opened to the green host's IP address that the
    substitute routing names, instead of to the blue name, which DNS may still resolve to blue."""
    green_ip = HostInfo(GREEN_IP, PORT)
    iam_hosts = (HostInfo(GREEN_HOST, PORT), HostInfo(BLUE_HOST, PORT))
    status = BlueGreenStatus(
        BG_ID,
        BlueGreenPhase.POST,
        connect_routings=[
            SubstituteConnectRouting(green_ip, BLUE_HOST, BlueGreenRole.SOURCE, iam_hosts),
            SubstituteConnectRouting(green_ip, f"{BLUE_HOST}:{PORT}", BlueGreenRole.SOURCE, iam_hosts),
            RejectConnectRouting(None, BlueGreenRole.TARGET),
        ],
        role_by_host={BLUE_HOST: BlueGreenRole.SOURCE, GREEN_HOST: BlueGreenRole.TARGET})

    conn = _connect(status, HostInfo(BLUE_HOST, PORT))

    assert conn.host == GREEN_IP, f"C7: connect() during POST opened '{conn.host}' instead of the green IP '{GREEN_IP}'"


# If a routing returns no connection, the connect loop tries again for as long as the status stays the same,
# which here is for ever; the timeout ends such a call.
@pytest.mark.timeout(20)
def test_connect_during_preparation_goes_to_the_blue_ip():
    """During PREPARATION, a new connection to the blue host (no port given) is opened to the blue IP address that
    the substitute routing names, so it isn't affected when DNS changes during the switchover."""
    blue_ip = HostInfo(BLUE_IP, PORT)
    iam_hosts = (HostInfo(BLUE_HOST, PORT),)
    status = BlueGreenStatus(
        BG_ID,
        BlueGreenPhase.PREPARATION,
        connect_routings=[
            SubstituteConnectRouting(blue_ip, BLUE_HOST, BlueGreenRole.SOURCE, iam_hosts),
            SubstituteConnectRouting(blue_ip, f"{BLUE_HOST}:{PORT}", BlueGreenRole.SOURCE, iam_hosts),
        ],
        role_by_host={BLUE_HOST: BlueGreenRole.SOURCE, GREEN_HOST: BlueGreenRole.TARGET})

    conn = _connect(status, HostInfo(BLUE_HOST))

    assert conn.host == BLUE_IP, \
        f"C7: connect() during PREPARATION opened '{conn.host}' instead of the blue IP '{BLUE_IP}'"


def _forced_connection_plugin(status: BlueGreenStatus, iam: bool = False) -> Tuple[BlueGreenPlugin, MagicMock]:
    plugin_service = MagicMock()
    plugin_service.network_bound_methods = set()
    plugin_service.get_status.return_value = status
    plugin_service.is_plugin_in_use.return_value = iam
    plugin_service.force_connect.side_effect = \
        lambda target_host, props, plugin_to_skip=None: SimpleNamespace(host=target_host.host)
    return BlueGreenPlugin(plugin_service, Properties()), plugin_service


def _force_connect(plugin: BlueGreenPlugin, host_info: HostInfo, props: Properties) -> Any:
    return plugin.force_connect(
        target_driver_func=MagicMock(),
        driver_dialect=MagicMock(),
        host_info=host_info,
        props=props,
        is_initial_connection=True,
        force_connect_func=lambda: SimpleNamespace(host=host_info.host))


def _post_status() -> BlueGreenStatus:
    role_by_host: ConcurrentDict[str, BlueGreenRole] = ConcurrentDict()
    role_by_host.put(BLUE_HOST, BlueGreenRole.SOURCE)
    return BlueGreenStatus(
        BG_ID,
        BlueGreenPhase.POST,
        connect_routings=[SubstituteConnectRouting(
            HostInfo(GREEN_IP, PORT), BLUE_HOST, BlueGreenRole.SOURCE, (HostInfo(GREEN_HOST, PORT),))],
        role_by_host=role_by_host)


@pytest.mark.timeout(20)
@pytest.mark.parametrize("iam", [False, True])
def test_force_connect_during_post_goes_to_the_green_ip(iam):
    """Failover and the monitors reconnect with force_connect. During POST the blue name may still resolve to the
    old cluster, so a forced connection goes to the green IP too, and stays on the force_connect pipeline."""
    plugin, plugin_service = _forced_connection_plugin(_post_status(), iam)

    assert DbApiMethod.FORCE_CONNECT.method_name in plugin.subscribed_methods
    assert _force_connect(plugin, HostInfo(BLUE_HOST), Properties()).host == GREEN_IP
    plugin_service.connect.assert_not_called()


def test_force_connect_leaves_the_state_of_a_running_call_alone(monkeypatch):
    """A monitor thread can force a connection through the plugin while the application's call is held, so a forced
    connection doesn't change that call's hold time or status, and doesn't start the status provider."""
    init_status_provider = MagicMock()
    monkeypatch.setattr(BlueGreenPlugin, "_init_status_provider", init_status_provider)
    plugin, _ = _forced_connection_plugin(_post_status())
    held_status = BlueGreenStatus(BG_ID, BlueGreenPhase.IN_PROGRESS)
    plugin._bg_status = held_status
    plugin._start_time_ns.set(1)

    _force_connect(plugin, HostInfo(BLUE_HOST), Properties())

    assert (plugin._bg_status, plugin._start_time_ns.get(), plugin._end_time_ns.get()) == (held_status, 1, 0)
    init_status_provider.assert_not_called()


def test_status_monitor_connections_are_not_routed():
    """The status monitors must reach the host they watch in every phase, so their properties carry a marker that
    skips routing. The driver never receives the marker."""
    provider = BlueGreenStatusProvider.__new__(BlueGreenStatusProvider)
    provider._props = Properties({"blue-green-monitoring-connect_timeout": 3})
    props = provider._get_monitoring_props()
    plugin, _ = _forced_connection_plugin(_post_status())

    assert _force_connect(plugin, HostInfo(BLUE_HOST), props).host == BLUE_HOST

    PropertiesUtils.remove_wrapper_props(props)
    assert not props


@pytest.mark.parametrize("host", [BLUE_HOST, GREEN_HOST, BLUE_IP, GREEN_IP])
@pytest.mark.parametrize("suspend_property", ["false", "true"])
def test_in_progress_suspends_every_new_connection(host, suspend_property):
    """While the switchover is in progress the blue writer is read-only, so a new connection to blue waits like one
    to green, by name or by IP, whatever bg_suspend_new_blue_connections is set to."""
    dialect = MagicMock(spec=BlueGreenDialect)
    plugin_service = MagicMock(database_dialect=dialect, current_host_info=HostInfo(BLUE_HOST, PORT))
    with patch.object(BlueGreenStatusMonitor, "start"):
        provider = BlueGreenStatusProvider(
            plugin_service,
            Properties({WrapperProperties.BG_SUSPEND_NEW_BLUE_CONNECTIONS.name: suspend_property}),
            BG_ID)
    for index, (name, ip) in enumerate([(BLUE_HOST, BLUE_IP), (GREEN_HOST, GREEN_IP)]):
        role = BlueGreenRole(index)
        provider._roles_by_host.put(name, role)
        provider._host_ip_addresses.put(name, ValueContainer.of(ip))
        start_ips: ConcurrentDict = ConcurrentDict()
        start_ips.put(name, ValueContainer.of(ip))
        provider._interim_statuses[index] = MagicMock(port=PORT, start_ip_addresses_by_host_map=start_ips)
    provider._corresponding_hosts.put(BLUE_HOST, (HostInfo(BLUE_HOST, PORT), HostInfo(GREEN_HOST, PORT)))

    routings = provider._get_status_of_in_progress().connect_routings
    role = BlueGreenRole.SOURCE if host in (BLUE_HOST, BLUE_IP) else BlueGreenRole.TARGET
    match = next(r for r in routings if r.is_match(HostInfo(host, PORT), role))

    assert isinstance(match, SuspendConnectRouting)
