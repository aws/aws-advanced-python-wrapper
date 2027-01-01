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

"""F3-B SP-3: async host list provider + cluster topology monitor."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime
from itertools import pairwise
from typing import Any, List
from unittest.mock import AsyncMock, MagicMock

import pytest

from aws_advanced_python_wrapper.aio import topology_store
from aws_advanced_python_wrapper.aio.cluster_topology_monitor import \
    AsyncClusterTopologyMonitor
from aws_advanced_python_wrapper.aio.host_list_provider import (
    AsyncAuroraHostListProvider, AsyncHostListProvider,
    AsyncStaticHostListProvider)
from aws_advanced_python_wrapper.aio.topology_utils import \
    AsyncAuroraTopologyUtils
from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.hostinfo import HostInfo, HostRole
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.properties import Properties


def _stub_utils() -> AsyncAuroraTopologyUtils:
    """Topology utils for monitor tests.

    The monitor's only collaborator is query_for_topology, so a real utils
    object with that one method stubbed is all it needs.
    """
    utils = AsyncAuroraTopologyUtils(
        Properties({"host": "cluster-xyz.us-east-1.rds.amazonaws.com", "port": "5432"}),
        "SELECT 1", 5432)
    utils.query_for_topology = AsyncMock(return_value=())  # type: ignore[method-assign]
    return utils


def _build_error_cursor(exc: BaseException) -> MagicMock:
    cur = MagicMock()
    cur.execute = AsyncMock(side_effect=exc)
    cur.fetchall = AsyncMock(return_value=[])
    cur.__aenter__ = AsyncMock(return_value=cur)
    cur.__aexit__ = AsyncMock(return_value=None)
    return cur


def _build_error_conn(exc: BaseException) -> MagicMock:
    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_build_error_cursor(exc))
    return conn


class ProgrammingError(Exception):
    """Stand-in for a driver ProgrammingError (matched by class name)."""


def _aurora(**pattern_kwargs: Any) -> AsyncAuroraHostListProvider:
    kwargs = {"cluster_instance_host_pattern":
              "?.cluster-xyz.us-east-1.rds.amazonaws.com"}
    kwargs.update({k: v for k, v in pattern_kwargs.items()})
    return AsyncAuroraHostListProvider(_props(**kwargs), driver_dialect=MagicMock())

# ---- Helpers ------------------------------------------------------------


def _props(**kwargs: Any) -> Properties:
    base = {"host": "cluster-xyz.us-east-1.rds.amazonaws.com", "port": "5432"}
    base.update({k: str(v) for k, v in kwargs.items()})
    return Properties(base)


def _build_cursor(rows: List[tuple]) -> MagicMock:
    cur = MagicMock()
    cur.execute = AsyncMock()
    cur.fetchall = AsyncMock(return_value=rows)
    cur.close = AsyncMock()
    cur.__aenter__ = AsyncMock(return_value=cur)
    cur.__aexit__ = AsyncMock(return_value=None)
    return cur


def _build_conn(rows: List[tuple]) -> MagicMock:
    conn = MagicMock()
    conn.cursor = MagicMock(return_value=_build_cursor(rows))
    return conn


# ---- Static provider tests ---------------------------------------------


def test_static_provider_returns_single_host_from_props():
    async def _body() -> None:
        prov = AsyncStaticHostListProvider(_props())
        topo = await prov.refresh()
        assert len(topo) == 1
        assert topo[0].host == "cluster-xyz.us-east-1.rds.amazonaws.com"
        assert topo[0].port == 5432
        assert topo[0].role == HostRole.WRITER

    asyncio.run(_body())


def test_static_provider_cluster_id_is_stable():
    prov = AsyncStaticHostListProvider(_props())
    cid1 = prov.get_cluster_id()
    cid2 = prov.get_cluster_id()
    assert cid1 == cid2
    assert "cluster-xyz" in cid1


def test_static_provider_force_refresh_matches_refresh():
    async def _body() -> None:
        prov = AsyncStaticHostListProvider(_props())
        r = await prov.refresh()
        fr = await prov.force_refresh()
        assert r == fr

    asyncio.run(_body())


def test_static_provider_implements_protocol():
    prov = AsyncStaticHostListProvider(_props())
    assert isinstance(prov, AsyncHostListProvider)


# ---- Aurora provider tests ---------------------------------------------


def test_cluster_id_defaults_to_one_whatever_the_endpoint():
    """The property value, defaulting to "1", as sync does. Nothing is
    derived from the endpoint, so every endpoint form gives the same id and an
    application on more than one cluster must set cluster_id per cluster."""
    for host in ("mydb.cluster-abc123.us-east-2.rds.amazonaws.com",
                 "mydb.cluster-ro-abc123.us-east-2.rds.amazonaws.com",
                 "mydb-instance-1.abc123.us-east-2.rds.amazonaws.com",
                 "10.0.0.5"):
        prov = AsyncAuroraHostListProvider(
            _props(host=host), driver_dialect=MagicMock())
        assert prov.get_cluster_id() == "1", host


def test_aurora_provider_cluster_id_uses_explicit_cluster_id_prop():
    prov = AsyncAuroraHostListProvider(
        _props(cluster_id="my-cluster"),
        driver_dialect=MagicMock(),
    )
    assert prov.get_cluster_id() == "my-cluster"


def test_host_from_server_id_auto_derives_instance_fqdn_from_cluster_endpoint():
    # Without an explicit cluster_instance_host_pattern, the instance FQDN must
    # be derived from the connection endpoint -- otherwise hosts are bare
    # server ids, which are not resolvable, and every reader/failover connect
    # to a topology host fails with "failed to resolve host '<server_id>'".
    prov = AsyncAuroraHostListProvider(
        _props(host="mydb.cluster-abc123.us-east-2.rds.amazonaws.com"),
        driver_dialect=MagicMock())
    assert (prov._topology_utils._host_from_host_id("test-pg-x-2")
            == "test-pg-x-2.abc123.us-east-2.rds.amazonaws.com")


def test_host_from_server_id_uses_explicit_pattern_when_set():
    prov = AsyncAuroraHostListProvider(
        _props(cluster_instance_host_pattern="?.custom.example.com"),
        driver_dialect=MagicMock())
    assert prov._topology_utils._host_from_host_id("inst-1") == "inst-1.custom.example.com"


def test_host_from_server_id_strips_port_suffix_from_pattern():
    # Proxied test endpoints set the pattern with an explicit port, e.g.
    # "?.<suffix>:8666". The port must be split out of the pattern: the host
    # must NOT carry ":8666" (it would be an unresolvable hostname), and the
    # parsed port is what topology hosts connect on
    # (test_fail_from_reader_to_writer). Mirrors sync host_list_provider.py:447.
    prov = AsyncAuroraHostListProvider(
        _props(cluster_instance_host_pattern="?.cvqiy8.us-east-2.rds.amazonaws.com.proxied:8666"),
        driver_dialect=MagicMock())
    assert (prov._topology_utils._host_from_host_id("inst-1")
            == "inst-1.cvqiy8.us-east-2.rds.amazonaws.com.proxied")
    template = prov._topology_utils.instance_template
    assert template is not None
    assert template.host == "?.cvqiy8.us-east-2.rds.amazonaws.com.proxied"
    assert template.port == 8666


def test_topology_hosts_use_pattern_port_and_clean_host():
    async def _body() -> None:
        conn = _build_conn([("instance-1", True), ("instance-2", False)])
        prov = AsyncAuroraHostListProvider(
            _props(cluster_instance_host_pattern="?.cluster-xyz.us-east-1.rds.amazonaws.com:8666"),
            driver_dialect=MagicMock())
        topo = await prov.force_refresh(conn)
        assert len(topo) == 2
        # Every topology host carries the pattern's port, not the default 5432,
        # and the ":8666" is NOT baked into the hostname.
        assert all(h.port == 8666 for h in topo)
        assert all(":8666" not in h.host for h in topo)
        assert topo[0].host == "instance-1.cluster-xyz.us-east-1.rds.amazonaws.com"

    asyncio.run(_body())


def test_aurora_provider_force_refresh_queries_and_caches():
    async def _body() -> None:
        conn = _build_conn([
            ("instance-1", True),  # writer
            ("instance-2", False),
            ("instance-3", False),
        ])
        prov = AsyncAuroraHostListProvider(
            _props(cluster_instance_host_pattern="?.cluster-xyz.us-east-1.rds.amazonaws.com"),
            driver_dialect=MagicMock(),
        )
        topo = await prov.force_refresh(conn)
        assert len(topo) == 3
        writer = [h for h in topo if h.role == HostRole.WRITER]
        readers = [h for h in topo if h.role == HostRole.READER]
        assert len(writer) == 1
        assert len(readers) == 2
        # Writer should be first (sorted).
        assert topo[0].role == HostRole.WRITER
        # Pattern substitution applied.
        assert writer[0].host == "instance-1.cluster-xyz.us-east-1.rds.amazonaws.com"

    asyncio.run(_body())


def test_aurora_provider_refresh_returns_cached_when_fresh():
    async def _body() -> None:
        conn = _build_conn([("i1", True)])
        prov = AsyncAuroraHostListProvider(
            _props(topology_refresh_ms="60000"),
            driver_dialect=MagicMock(),
        )
        first = await prov.refresh(conn)
        # Replace the query rows -- if cache is used, we should still see the first result.
        conn.cursor = MagicMock(return_value=_build_cursor([("i2", True)]))
        second = await prov.refresh(conn)
        assert first == second

    asyncio.run(_body())


def test_aurora_provider_force_refresh_bypasses_cache():
    async def _body() -> None:
        conn = _build_conn([("i1", True)])
        prov = AsyncAuroraHostListProvider(
            _props(),
            driver_dialect=MagicMock(),
        )
        first = await prov.force_refresh(conn)
        conn.cursor = MagicMock(return_value=_build_cursor([("i2", True)]))
        second = await prov.force_refresh(conn)
        assert first != second
        assert second[0].host == "i2"

    asyncio.run(_body())


def test_topology_multiple_writers_picks_latest_updated_writer():
    """5-column rows carry LAST_UPDATE_TIMESTAMP; when >1 writer is reported,
    the latest-updated one wins and the rest are ignored (sync parity)."""
    older = datetime(2020, 1, 1, 0, 0, 0)
    newer = datetime(2020, 1, 1, 0, 5, 0)
    rows = [
        ("w-old", True, 0, 0, older),
        ("w-new", True, 0, 0, newer),
        ("r-1", False, 0, 0, newer),
    ]
    prov = _aurora()
    topo = prov._topology_utils._process_query_results(rows)

    writers = [h for h in topo if h.role == HostRole.WRITER]
    readers = [h for h in topo if h.role == HostRole.READER]
    assert len(writers) == 1
    assert writers[0].host == "w-new.cluster-xyz.us-east-1.rds.amazonaws.com"
    assert len(readers) == 1
    # Writer first.
    assert topo[0].role == HostRole.WRITER


def test_topology_multiple_writers_without_timestamps_keeps_one():
    rows = [("w-a", True), ("w-b", True), ("r-1", False)]
    prov = _aurora()
    topo = prov._topology_utils._process_query_results(rows)
    writers = [h for h in topo if h.role == HostRole.WRITER]
    assert len(writers) == 1


def test_topology_rows_carry_host_id():
    """Integration regression (EFM cluster-RO, both Aurora envs): the row
    parser dropped host_id, so identify_connection could never resolve a
    cluster-endpoint connection and host monitoring could not pick a
    monitoring host."""
    rows = [("w-1", True), ("r-1", False)]
    prov = _aurora()
    topo = prov._topology_utils._process_query_results(rows)
    assert {h.host_id for h in topo} == {"w-1", "r-1"}


def test_topology_rows_share_one_availability_strategy():
    """One strategy per provider, matching the synchronous provider, so the
    backoff window is per cluster rather than per host."""
    prov = _aurora()
    topo = prov._topology_utils._process_query_results([("w-1", True), ("r-1", False)])
    strategies = {id(h.host_availability_strategy) for h in topo}
    assert strategies == {id(prov._topology_utils._host_availability_strategy)}


def test_topology_query_programming_error_raises_invalid_query():
    async def _body() -> None:
        prov = _aurora()
        conn = _build_error_conn(ProgrammingError("bad topology sql"))
        with pytest.raises(AwsWrapperError, match="Aurora"):
            await prov._topology_utils.query_for_topology(conn)

    asyncio.run(_body())


def test_topology_query_other_error_returns_empty():
    async def _body() -> None:
        prov = _aurora()
        conn = _build_error_conn(RuntimeError("connection closed"))
        # Non-ProgrammingError failures fall back to an empty topology (cache).
        assert await prov._topology_utils.query_for_topology(conn) == ()

    asyncio.run(_body())


# ---- host pattern validation, at construction as sync does -----------------------------


#
# The pattern is resolved and validated in __init__ (sync parity:
# TopologyUtils.__init__, host_list_provider.py:456-476), so an invalid
# pattern is rejected at construction rather than on the first topology
# refresh -- a misconfiguration fails before the connect instead of
# surfacing later as an empty host list.


def test_validate_rejects_pattern_without_placeholder():
    with pytest.raises(AwsWrapperError, match="must contain"):
        AsyncAuroraHostListProvider(
            _props(cluster_instance_host_pattern="no-placeholder.example.com"),
            driver_dialect=MagicMock())


def test_validate_rejects_rds_proxy_pattern():
    with pytest.raises(AwsWrapperError, match="RDS Proxy"):
        AsyncAuroraHostListProvider(
            _props(cluster_instance_host_pattern="?.proxy-abc123.us-east-1.rds.amazonaws.com"),
            driver_dialect=MagicMock())


def test_validate_rejects_rds_custom_pattern():
    with pytest.raises(AwsWrapperError, match="RDS Custom"):
        AsyncAuroraHostListProvider(
            _props(cluster_instance_host_pattern="?.cluster-custom-abc123.us-east-1.rds.amazonaws.com"),
            driver_dialect=MagicMock())


def test_validate_accepts_normal_cluster_pattern():
    prov = _aurora()
    template = prov._topology_utils.instance_template
    assert template is not None
    assert template.host == "?.cluster-xyz.us-east-1.rds.amazonaws.com"
    assert template.port == HostInfo.NO_PORT


# ---- provider.stop() tears down the monitor ---------------------------


def test_provider_stop_disposes_the_shared_monitor():
    """stop() publishes MonitorStopEvent, as sync stop_monitor does, so the
    monitor service owns disposal. The monitor is shared, so this stops it for
    every provider on the cluster and loop."""
    async def _body() -> None:
        prov = _aurora()
        monitor = prov._get_or_create_monitor()
        assert monitor is not None
        monitor_service = services_container.get_monitor_service()
        assert monitor_service.count(AsyncClusterTopologyMonitor) == 1

        await prov.stop()

        assert monitor_service.count(AsyncClusterTopologyMonitor) == 0
        await monitor.aclose()

    asyncio.run(_body())


def test_aurora_provider_refresh_with_no_connection_returns_empty_or_cache():
    async def _body() -> None:
        prov = AsyncAuroraHostListProvider(_props(), driver_dialect=MagicMock())
        topo = await prov.refresh(None)
        assert topo == ()

    asyncio.run(_body())


def test_aurora_provider_query_failure_yields_empty_topology_without_raising():
    async def _body() -> None:
        conn = MagicMock()
        cur = _build_cursor([])
        cur.execute = AsyncMock(side_effect=RuntimeError("boom"))
        conn.cursor = MagicMock(return_value=cur)
        prov = AsyncAuroraHostListProvider(_props(), driver_dialect=MagicMock())
        topo = await prov.force_refresh(conn)
        assert topo == ()

    asyncio.run(_body())


def test_aurora_provider_cursor_raises_falls_back_to_cache_without_raising():
    # Regression for test_fail_from_reader_to_writer: on a FULLY CLOSED
    # connection psycopg raises OperationalError('the connection is closed')
    # from connection.cursor() itself -- not from execute(). query_for_topology
    # must still swallow it (cursor() lives inside its try), so a failover
    # refresh through the dead current connection returns the CACHED topology
    # instead of raising. If it raises, _do_failover discards the cached
    # [writer, reader] list and is stranded on the lone seed host.
    async def _body() -> None:
        prov = AsyncAuroraHostListProvider(
            _props(cluster_instance_host_pattern="?.cluster-xyz.us-east-1.rds.amazonaws.com"),
            driver_dialect=MagicMock(),
        )
        # 1) Populate the cache from a healthy connection.
        good = _build_conn([("instance-1", True), ("instance-2", False)])
        cached = await prov.force_refresh(good)
        assert len(cached) == 2
        # 2) Refresh through a connection whose cursor() raises (closed conn).
        dead = MagicMock()
        dead.cursor = MagicMock(
            side_effect=Exception("the connection is closed"))
        topo = await prov.force_refresh(dead)
        # Must NOT raise, and must fall back to the cached topology.
        assert topo == cached

    asyncio.run(_body())


# ---- Cluster topology monitor tests ------------------------------------


def test_topology_monitor_starts_and_stops_cleanly():
    async def _body() -> None:
        prov = MagicMock()
        prov._topology_utils.query_for_topology = AsyncMock(return_value=())
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=prov._topology_utils,
            cluster_id="test-cluster",
            key=("test-cluster", "token"),
            connection_getter=lambda: MagicMock(),
            refresh_interval_sec=0.5,
        )
        assert monitor.is_running() is False
        monitor.start()
        assert monitor.is_running() is True
        await monitor.aclose()
        assert monitor.is_running() is False

    asyncio.run(_body())


def test_topology_monitor_queries_topology_at_least_once():
    async def _body() -> None:
        prov = MagicMock()
        query_calls: List[int] = []

        async def _refresh(conn: Any = None) -> tuple:
            query_calls.append(1)
            return ()

        prov._topology_utils.query_for_topology = _refresh
        conn = MagicMock()
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=prov._topology_utils,
            cluster_id="test-cluster",
            key=("test-cluster", "token"),
            connection_getter=lambda: conn,
            refresh_interval_sec=0.5,
        )
        monitor.start()
        # Give the task a moment to run one iteration.
        await asyncio.sleep(0.05)
        await monitor.aclose()
        assert len(query_calls) >= 1

    asyncio.run(_body())


def test_topology_monitor_skips_refresh_when_getter_returns_none():
    async def _body() -> None:
        prov = MagicMock()
        prov._topology_utils.query_for_topology = AsyncMock(return_value=())
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=prov._topology_utils,
            cluster_id="test-cluster",
            key=("test-cluster", "token"),
            connection_getter=lambda: None,
            refresh_interval_sec=0.5,
        )
        monitor.start()
        await asyncio.sleep(0.05)
        await monitor.aclose()
        prov._topology_utils.query_for_topology.assert_not_called()

    asyncio.run(_body())


def test_topology_monitor_survives_provider_exception():
    async def _body() -> None:
        prov = MagicMock()
        prov._topology_utils.query_for_topology = AsyncMock(side_effect=RuntimeError("topology failure"))
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=prov._topology_utils,
            cluster_id="test-cluster",
            key=("test-cluster", "token"),
            connection_getter=lambda: MagicMock(),
            refresh_interval_sec=0.5,
        )
        monitor.start()
        await asyncio.sleep(0.05)
        # Must still be running; exceptions are swallowed.
        assert monitor.is_running() is True
        await monitor.aclose()

    asyncio.run(_body())


def test_topology_monitor_waits_between_reconnects_with_zero_refresh_interval():
    connect_times: List[float] = []

    async def _body() -> None:
        four_connects = asyncio.Event()

        async def connect() -> Any:
            connect_times.append(time.monotonic())
            if len(connect_times) == 4:
                four_connects.set()
            return MagicMock()

        utils = _stub_utils()
        utils.query_for_topology = AsyncMock(side_effect=RuntimeError("topology failure"))  # type: ignore[method-assign]
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=utils,
            cluster_id="test-cluster",
            key=("test-cluster", "token"),
            connection_getter=lambda: None,
            refresh_interval_sec=0,
            high_refresh_rate_sec=0,
            connection_factory=connect,
        )
        monitor.start()
        await asyncio.wait_for(four_connects.wait(), 5)
        await monitor.aclose()

    asyncio.run(_body())

    assert min(later - earlier for earlier, later in pairwise(connect_times[:4])) >= 0.04


def test_topology_monitor_start_is_idempotent():
    async def _body() -> None:
        prov = MagicMock()
        prov._topology_utils.query_for_topology = AsyncMock(return_value=())
        monitor = AsyncClusterTopologyMonitor(
            topology_utils=prov._topology_utils,
            cluster_id="test-cluster",
            key=("test-cluster", "token"),
            connection_getter=lambda: MagicMock(),
            refresh_interval_sec=0.5,
        )
        monitor.start()
        first_task = monitor._task
        monitor.start()  # should be no-op
        assert monitor._task is first_task
        await monitor.aclose()

    asyncio.run(_body())


# ---- G.1: high-freq refresh after writer change --------------------------


def test_topology_monitor_enters_high_freq_mode_on_writer_change():
    """After a writer-change is observed, monitor ticks at high_refresh_rate."""
    # Topology utils whose query returns topologies with
    # different writers on successive calls
    topology_1 = (HostInfo(host="w1", port=5432, role=HostRole.WRITER),
                  HostInfo(host="r1", port=5432, role=HostRole.READER))
    topology_2 = (HostInfo(host="w2", port=5432, role=HostRole.WRITER),
                  HostInfo(host="r1", port=5432, role=HostRole.READER))

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(side_effect=[topology_1, topology_2, topology_2, topology_2])

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: MagicMock(name="conn"),
        refresh_interval_sec=0.05,
        high_refresh_rate_sec=0.01,
    )

    async def _run_briefly():
        monitor.start()
        # Allow enough ticks for writer-change detection
        await asyncio.sleep(1)
        await monitor.aclose()

    asyncio.run(_run_briefly())
    # At least 2 force_refresh calls happened (first one sets writer, second detects change)
    assert provider.query_for_topology.await_count >= 2


def test_topology_monitor_stays_normal_freq_when_no_writer_change():
    """No writer change -> normal refresh rate, NOT high-freq mode."""
    topology = (HostInfo(host="w1", port=5432, role=HostRole.WRITER),)
    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=topology)

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: MagicMock(),
        refresh_interval_sec=0.2,
        high_refresh_rate_sec=0.01,
    )

    async def _run_briefly():
        monitor.start()
        # Only enough time for 1-2 ticks at normal rate
        await asyncio.sleep(0.1)
        await monitor.aclose()

    asyncio.run(_run_briefly())
    # At most 2 refresh calls (initial + maybe one more) -- not spinning at high-freq
    assert provider.query_for_topology.await_count <= 2


def test_topology_monitor_high_freq_expires_after_period():
    """After HIGH_REFRESH_PERIOD_SEC passes, monitor reverts to normal rate."""
    topology_1 = (HostInfo(host="w1", port=5432, role=HostRole.WRITER),)
    topology_2 = (HostInfo(host="w2", port=5432, role=HostRole.WRITER),)
    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(side_effect=[topology_1] + [topology_2] * 100)

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: MagicMock(),
        refresh_interval_sec=0.2,
        high_refresh_rate_sec=0.01,
    )
    # Shorten the high-freq period for the test
    monitor.HIGH_REFRESH_PERIOD_SEC = 0.05

    async def _run_briefly():
        monitor.start()
        await asyncio.sleep(0.15)  # past the 50ms high-freq window
        await monitor.aclose()
        # Record state when we stopped
        now_ns = int(time.time_ns())
        return monitor._high_refresh_until_ns, now_ns

    high_until, now_ns = asyncio.run(_run_briefly())
    # High-freq period should have expired (we waited past it)
    assert high_until < now_ns


# ---- G.2: ignore-request window after writer found -----------------------


def test_topology_monitor_ignores_requests_after_writer_confirmed():
    """After an internal refresh sees a writer, should_ignore_refresh_request
    returns True for IGNORE_REQUEST_SEC."""
    topology = (HostInfo(host="w1", port=5432, role=HostRole.WRITER),)
    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=topology)

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: MagicMock(),
        refresh_interval_sec=0.05,
        high_refresh_rate_sec=0.01,
    )

    async def _run():
        monitor.start()
        await asyncio.sleep(1)  # let at least one tick complete
        ignore_during = monitor.should_ignore_refresh_request()
        await monitor.aclose()
        return ignore_during

    ignored = asyncio.run(_run())
    assert ignored is True


def test_topology_monitor_does_not_ignore_when_no_writer_seen():
    """Before any tick observes a writer, requests are NOT ignored."""
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=_stub_utils(),
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: MagicMock(),
        refresh_interval_sec=30.0,
    )
    assert monitor.should_ignore_refresh_request() is False


def test_topology_monitor_ignore_window_expires():
    """After IGNORE_REQUEST_SEC passes, requests are no longer ignored."""
    topology = (HostInfo(host="w1", port=5432, role=HostRole.WRITER),)
    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=topology)

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: MagicMock(),
        refresh_interval_sec=0.05,
        high_refresh_rate_sec=0.01,
    )
    # Shorten window for the test
    monitor.IGNORE_REQUEST_SEC = 0.05

    async def _run():
        monitor.start()
        await asyncio.sleep(0.02)  # initial tick happens
        assert monitor.should_ignore_refresh_request() is True
        await asyncio.sleep(0.1)  # past the 50ms window
        ignore_after = monitor.should_ignore_refresh_request()
        await monitor.aclose()
        return ignore_after

    ignored = asyncio.run(_run())
    assert ignored is False


# ---- G.3: force_refresh_with_connection API ------------------------------


def test_force_refresh_with_connection_delegates_to_topology_utils():
    """When ignore-window is clear, probe via the caller's connection."""
    topology = (HostInfo(host="w1", port=5432, role=HostRole.WRITER),
                HostInfo(host="r1", port=5432, role=HostRole.READER))
    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=topology)

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
    )

    caller_conn = MagicMock(name="caller_conn")

    async def _run():
        return await monitor.force_refresh_with_connection(caller_conn, timeout_sec=1.0)

    result = asyncio.run(_run())
    assert result == topology
    provider.query_for_topology.assert_awaited_once_with(caller_conn)


def test_force_refresh_with_connection_respects_ignore_window():
    """When in ignore window, returns last-known topology without probing."""
    topology = (HostInfo(host="w1", port=5432, role=HostRole.WRITER),)
    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=topology)

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
    )

    # Seed the ignore window + last_topology
    monitor._ignore_requests_until_ns = (
        time.time_ns() + int(5.0 * 1_000_000_000))
    monitor._last_topology = topology

    async def _run():
        return await monitor.force_refresh_with_connection(
            MagicMock(name="conn"), timeout_sec=1.0)

    result = asyncio.run(_run())
    assert result == topology
    # Provider NOT called -- we returned cached
    provider.query_for_topology.assert_not_awaited()


def test_force_refresh_with_connection_raises_on_timeout():
    """Slow provider triggers asyncio.TimeoutError -> TimeoutError."""
    async def _slow(*args, **kwargs):
        await asyncio.sleep(1.0)

    provider = _stub_utils()
    provider.query_for_topology = _slow

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
    )

    async def _run():
        await monitor.force_refresh_with_connection(
            MagicMock(), timeout_sec=0.05)

    with pytest.raises(TimeoutError):
        asyncio.run(_run())


def test_force_refresh_with_connection_triggers_writer_change_detection():
    """A writer change observed via this API also starts the high-freq window."""
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=_stub_utils(),
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
    )
    # Seed a prior writer
    monitor._last_known_writer = "old-writer:5432"

    new_topology = (HostInfo(host="new-writer", port=5432, role=HostRole.WRITER),)
    monitor._topology_utils.query_for_topology = AsyncMock(return_value=new_topology)

    async def _run():
        await monitor.force_refresh_with_connection(MagicMock(), timeout_sec=1.0)

    asyncio.run(_run())
    assert monitor._last_known_writer == "new-writer:5432"
    assert monitor._high_refresh_until_ns > time.time_ns()


def test_force_refresh_with_connection_bypass_ignore_window():
    """bypass_ignore_window=True probes even during the ignore window."""
    topology = (HostInfo(host="w1", port=5432, role=HostRole.WRITER),)
    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=topology)

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
    )

    # Seed ignore window + cached topology
    stale_topology = ()
    monitor._ignore_requests_until_ns = (
        time.time_ns() + int(5.0 * 1_000_000_000))
    monitor._last_topology = stale_topology

    async def _run():
        return await monitor.force_refresh_with_connection(
            MagicMock(), timeout_sec=1.0, bypass_ignore_window=True)

    result = asyncio.run(_run())
    assert result == topology  # fresh, not stale
    provider.query_for_topology.assert_awaited_once()


# ---- G.4: parallel-probe panic mode --------------------------------------


def test_topology_monitor_panic_mode_disabled_without_probe_host():
    """Without probe_host, monitor never enters panic mode (backwards compat)."""
    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=())
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,  # no conn
        refresh_interval_sec=0.05,
    )
    monitor._last_topology = (HostInfo(host="h", port=5432, role=HostRole.WRITER),)

    async def _run():
        monitor.start()
        await asyncio.sleep(0.08)
        await monitor.aclose()

    asyncio.run(_run())
    assert monitor.is_in_panic_mode() is False


def test_topology_monitor_enters_panic_mode_when_no_connection():
    """With probe_host + no monitoring conn + seeded topology -> panic probes fire."""
    h1 = HostInfo(host="h1", port=5432, role=HostRole.WRITER)
    h2 = HostInfo(host="h2", port=5432, role=HostRole.READER)

    probed = []

    async def _probe(host_info):
        probed.append(host_info.host)
        # Both return as reader; no winner
        return MagicMock(name=f"conn-{host_info.host}"), HostRole.READER

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=())
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
        probe_host=_probe,
    )
    monitor._last_topology = (h1, h2)

    async def _run():
        monitor.start()
        await asyncio.sleep(0.15)
        await monitor.aclose()

    asyncio.run(_run())
    # Both hosts probed
    assert "h1" in probed and "h2" in probed
    # No writer found -> no verified state
    assert monitor._is_verified_writer_connection is False


def test_topology_monitor_probe_winner_sets_verified_writer():
    """First probe to return (conn, WRITER) sets verified-writer state."""
    h1 = HostInfo(host="h1", port=5432, role=HostRole.READER)
    h2 = HostInfo(host="h2", port=5432, role=HostRole.WRITER)

    winner_conn = MagicMock(name="winner_conn")

    async def _probe(host_info):
        if host_info.host == "h2":
            return winner_conn, HostRole.WRITER
        return MagicMock(name=f"conn-{host_info.host}"), HostRole.READER

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=())
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
        probe_host=_probe,
    )
    monitor._last_topology = (h1, h2)

    async def _run():
        monitor.start()
        await asyncio.sleep(0.1)
        # Observe while the monitor is alive -- this is when failover claims
        # the verified writer. (On stop() an unclaimed conn is closed; see
        # test_monitor_closes_stashed_verified_writer_on_stop.)
        assert monitor._is_verified_writer_connection is True
        assert monitor._verified_writer_conn is winner_conn
        assert monitor._verified_writer_host_info is h2
        await monitor.aclose()

    asyncio.run(_run())


def test_topology_monitor_harvests_verified_writer_as_monitoring_conn():
    """The panic-found verified-writer connection is promoted to the monitor's
    own monitoring connection (sync parity: the monitor loop harvest at
    cluster_topology_monitor.py:262-284 -- the monitor KEEPS the connection;
    failover consumes only the published topology)."""
    async def _run():
        winner_conn = MagicMock()
        winner_host = HostInfo(host="w", port=5432, role=HostRole.WRITER)

        monitor = AsyncClusterTopologyMonitor(
            topology_utils=_stub_utils(),
            cluster_id="test-cluster",
            key=("test-cluster", "token"),
            connection_getter=lambda: None,
            refresh_interval_sec=30.0,
            connection_factory=AsyncMock(return_value=MagicMock()),
        )
        monitor._is_verified_writer_connection = True
        monitor._verified_writer_conn = winner_conn
        monitor._verified_writer_host_info = winner_host
        monitor._writer_found_event.set()

        await monitor._harvest_verified_writer()

        assert monitor._owned_conn is winner_conn
        assert monitor._is_verified_writer_connection is True
        assert monitor._verified_writer_conn is None
        assert not monitor._writer_found_event.is_set()

        # Dropping the (harvested) monitoring connection un-verifies the
        # writer so panic mode can re-arm.
        await monitor._drop_owned_connection()
        assert monitor._owned_conn is None
        assert monitor._is_verified_writer_connection is False

    asyncio.run(_run())


def test_topology_monitor_probe_dedup():
    """Same host doesn't get probed twice across consecutive panic ticks."""
    h = HostInfo(host="only-host", port=5432, role=HostRole.READER)
    call_count = [0]

    async def _probe(host_info):
        call_count[0] += 1
        # Simulate long-running probe so it's still pending when next tick fires
        await asyncio.sleep(0.5)
        return MagicMock(), HostRole.READER

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=())
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=0.02,  # many ticks
        probe_host=_probe,
    )
    monitor._last_topology = (h,)

    async def _run():
        monitor.start()
        await asyncio.sleep(0.15)  # enough for 5-7 ticks
        await monitor.aclose()

    asyncio.run(_run())
    # Only one probe fired despite multiple ticks (dedup)
    assert call_count[0] == 1


def test_topology_monitor_probe_failure_does_not_crash_loop():
    """A probe raising an exception doesn't kill the monitor task."""
    h = HostInfo(host="flaky", port=5432, role=HostRole.READER)

    async def _probe(host_info):
        raise RuntimeError("probe failed")

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=())
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
        probe_host=_probe,
    )
    monitor._last_topology = (h,)

    async def _run():
        monitor.start()
        await asyncio.sleep(0.1)
        assert monitor.is_running()
        await monitor.aclose()

    asyncio.run(_run())
    assert monitor._is_verified_writer_connection is False


def test_topology_monitor_loser_probe_closes_its_conn():
    """Non-winner probe closes its returned conn."""
    h1 = HostInfo(host="fast-reader", port=5432, role=HostRole.READER)
    h2 = HostInfo(host="slow-writer", port=5432, role=HostRole.WRITER)

    loser_conn = MagicMock(name="loser")
    loser_conn.close = MagicMock()
    winner_conn = MagicMock(name="winner")
    winner_conn.close = MagicMock()

    async def _probe(host_info):
        if host_info.host == "slow-writer":
            await asyncio.sleep(0.05)  # let the loser complete first
            return winner_conn, HostRole.WRITER
        return loser_conn, HostRole.READER

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=())
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
        probe_host=_probe,
    )
    monitor._last_topology = (h1, h2)

    async def _run():
        monitor.start()
        await asyncio.sleep(0.15)
        # While alive: loser closed during the race, winner retained (claimable).
        loser_conn.close.assert_called()
        winner_conn.close.assert_not_called()
        await monitor.aclose()

    asyncio.run(_run())
    # On stop the unclaimed winner is closed too -- not leaked (audit C2).
    winner_conn.close.assert_called()


def test_probe_two_writers_only_first_wins_second_closes_conn():
    """Two probes returning WRITER: first stashes its conn, second closes its own."""
    h1 = HostInfo(host="w1", port=5432, role=HostRole.WRITER)
    h2 = HostInfo(host="w2", port=5432, role=HostRole.WRITER)

    winner_conn = MagicMock(name="winner")
    winner_conn.close = MagicMock()
    loser_conn = MagicMock(name="second_writer")
    loser_conn.close = MagicMock()

    async def _probe(host_info):
        if host_info.host == "w1":
            return winner_conn, HostRole.WRITER
        # h2 arrives slightly later, also returns WRITER
        await asyncio.sleep(0.02)
        return loser_conn, HostRole.WRITER

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=())
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
        probe_host=_probe,
    )
    monitor._last_topology = (h1, h2)

    async def _run():
        monitor.start()
        await asyncio.sleep(0.1)
        # While alive: h1 won and its conn is retained; h2's "also a writer"
        # conn was closed.
        assert monitor._verified_writer_conn is winner_conn
        loser_conn.close.assert_called()
        winner_conn.close.assert_not_called()
        await monitor.aclose()

    asyncio.run(_run())
    # On stop the unclaimed winner is closed too -- not leaked (audit C2).
    winner_conn.close.assert_called()


def test_canceled_probe_conn_closed_on_shutdown():
    """Probe canceled mid-flight (before returning a conn) doesn't leak."""
    h = HostInfo(host="slow", port=5432, role=HostRole.READER)
    probe_started = asyncio.Event()
    released_conn = MagicMock(name="late_conn")
    released_conn.close = MagicMock()

    async def _probe(host_info):
        probe_started.set()
        try:
            await asyncio.sleep(10.0)  # would return conn after 10s
        except asyncio.CancelledError:
            # Probe canceled before it could return the conn -- no leak expected
            raise
        return released_conn, HostRole.READER

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=())
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
        probe_host=_probe,
    )
    monitor._last_topology = (h,)

    async def _run():
        monitor.start()
        await probe_started.wait()
        # Now stop; the finally should await the canceled probe
        await monitor.aclose()

    # Should complete without hanging (finally awaits cancellation)
    asyncio.run(_run())
    # Since the probe was canceled BEFORE it returned a conn, there's no
    # conn to close in our code path -- but the monitor shouldn't hang either
    assert monitor.is_running() is False


# ---- build_probe_host helper -------------------------------------------


def test_build_probe_host_opens_via_plugin_service_force_connect():
    """The helper routes through plugin_service.force_connect (default
    provider -- probes must never create pooled connections; sync parity with
    cluster_topology_monitor.py:344/:519) and calls get_host_role."""
    from aws_advanced_python_wrapper.aio.cluster_topology_monitor import \
        build_probe_host
    from aws_advanced_python_wrapper.hostinfo import HostRole as _Role

    svc = MagicMock()
    probe_conn = MagicMock(name="probe")
    svc.connect = AsyncMock(return_value=MagicMock(name="effective-provider-conn"))
    svc.force_connect = AsyncMock(return_value=probe_conn)
    svc.get_host_role = AsyncMock(return_value=_Role.WRITER)

    probe = build_probe_host(svc, Properties({"host": "cluster", "port": "5432"}))
    host = HostInfo(host="instance-1", port=5432)

    async def _run():
        return await probe(host)

    conn, role = asyncio.run(_run())
    assert conn is probe_conn
    assert role == _Role.WRITER

    # Regression (integration finding): probes must NOT route through the
    # effective connection provider -- with a pooled provider installed that
    # created internal pools during failover and leaked stale pooled conns.
    svc.connect.assert_not_awaited()

    # plugin_service.force_connect called with the per-host props.
    svc.force_connect.assert_awaited_once()
    call_args = svc.force_connect.await_args
    assert call_args.args[0] is host
    # Second arg is the per-host props copy
    per_host_props = call_args.args[1]
    assert per_host_props["host"] == "instance-1"
    assert per_host_props["port"] == "5432"


def test_build_probe_host_propagates_connect_errors():
    """Connection errors propagate (caller/monitor handles them)."""
    from aws_advanced_python_wrapper.aio.cluster_topology_monitor import \
        build_probe_host
    svc = MagicMock()
    svc.force_connect = AsyncMock(side_effect=OSError("no route to host"))
    svc.get_host_role = AsyncMock()

    probe = build_probe_host(svc, Properties({"host": "h"}))
    with pytest.raises(OSError):
        asyncio.run(probe(HostInfo(host="h", port=5432)))


def test_monitor_closes_stashed_verified_writer_on_stop():
    """Audit C2 regression guard: a panic-mode verified-writer connection left
    unclaimed (the failover caller never called claim_verified_writer) must be
    closed when the monitor stops, not leaked. A winning probe task is already
    done(), so the finally's probe-task cancellation doesn't cover it."""
    topology = (HostInfo(host="w1", port=5432, role=HostRole.WRITER),)
    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=topology)

    stashed = MagicMock(name="verified-writer-conn")
    stashed.close = AsyncMock()

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: MagicMock(name="monitor-conn"),
        refresh_interval_sec=0.2,
        high_refresh_rate_sec=0.05,
    )

    async def _run_briefly():
        monitor.start()
        await asyncio.sleep(0.02)
        # Simulate a panic probe that found a writer and stashed it for a
        # failover caller that never claimed it.
        monitor._verified_writer_conn = stashed
        monitor._verified_writer_host_info = HostInfo(
            host="w1", port=5432, role=HostRole.WRITER)
        monitor._is_verified_writer_connection = True
        await monitor.aclose()

    asyncio.run(_run_briefly())
    stashed.close.assert_awaited_once()
    assert monitor._verified_writer_conn is None
    assert monitor._is_verified_writer_connection is False


def test_topology_monitor_winner_probe_publishes_topology():
    """The winning writer probe fetches topology THROUGH the verified-writer
    connection and publishes it: monitor state + provider cache + wake event
    (sync parity: HostMonitor._fetch_topology_and_update_cache, :561)."""
    new_writer = HostInfo(host="w-new", port=5432, role=HostRole.WRITER)
    reader = HostInfo(host="r1", port=5432, role=HostRole.READER)

    async def _probe(host_info):
        if host_info.host == "w-new":
            return MagicMock(name="winner_conn"), HostRole.WRITER
        return MagicMock(name=f"conn-{host_info.host}"), HostRole.READER

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=(new_writer, reader))

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
        probe_host=_probe,
    )
    monitor._last_topology = (new_writer, reader)

    async def _run():
        await monitor._probe_and_report(new_writer)
        assert monitor._last_topology == (new_writer, reader)
        assert topology_store.get_topology(monitor._key) == (new_writer, reader)
        assert monitor._topology_updated.is_set()
        assert monitor._is_verified_writer_connection is True
        await monitor.aclose()

    asyncio.run(_run())


def test_winner_probe_publishes_role_corrected_topology_on_stale_fetch():
    """Integration regression (Aurora multi-5): right after promotion,
    aurora_replica_status can still name the OLD writer, so the winner
    probe's fetched topology contradicted the writer it had just verified
    live -- the stale roles were published, no CONVERTED_TO_* notifications
    fired, and topology consumers (tracker, RWS) acted on the demoted
    writer. The winner's publication must overlay the verified writer:
    its row WRITER, the stale writer row demoted to READER."""
    old_writer_stale = HostInfo(host="w-old", port=5432, role=HostRole.WRITER)
    new_writer_stale = HostInfo(host="w-new", port=5432, role=HostRole.READER)
    new_writer_probe = HostInfo(host="w-new", port=5432, role=HostRole.WRITER)

    async def _probe(host_info):
        return MagicMock(name="winner_conn"), HostRole.WRITER

    provider = _stub_utils()
    # replica_status lag: the fetch through the NEW writer still claims the
    # OLD writer is the writer and the new one is a reader.
    provider.query_for_topology = AsyncMock(
        return_value=(old_writer_stale, new_writer_stale))

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
        probe_host=_probe,
    )
    monitor._last_topology = (old_writer_stale, new_writer_stale)

    async def _run():
        await monitor._probe_and_report(new_writer_probe)
        published = monitor._last_topology
        roles = {h.host: h.role for h in published}
        assert roles["w-new"] == HostRole.WRITER
        assert roles["w-old"] == HostRole.READER
        assert topology_store.get_topology(monitor._key) == published
        assert {h.host for h in published} == {"w-old", "w-new"}
        await monitor.aclose()

    asyncio.run(_run())


def test_role_correction_expires_with_settling_window():
    """After the post-panic settling window closes, publications are raw
    again -- a genuinely newer failover must not be masked forever."""
    import time as _time

    verified = HostInfo(host="w-verified", port=5432, role=HostRole.WRITER)
    other_writer = HostInfo(host="w-other", port=5432, role=HostRole.WRITER)

    provider = _stub_utils()
    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,
    )
    monitor._is_verified_writer_connection = True
    monitor._verified_writer_host_info = verified

    # Window open: overlay applies (missing verified row is appended).
    monitor._high_refresh_until_ns = _time.time_ns() + 10_000_000_000
    corrected = monitor._role_corrected((other_writer,))
    roles = {h.host: h.role for h in corrected}
    assert roles["w-other"] == HostRole.READER
    assert roles["w-verified"] == HostRole.WRITER

    # Window expired: raw topology passes through.
    monitor._high_refresh_until_ns = 0
    raw = monitor._role_corrected((other_writer,))
    assert raw == (other_writer,)


def test_force_monitoring_refresh_verify_writer_panics_and_returns_topology():
    """force_monitoring_refresh(True, t): drops the monitoring connection
    (forcing panic), wakes the loop, and blocks until a probe publishes the
    fresh topology (sync parity: force_refresh(True, t) +
    _wait_till_topology_gets_updated, cluster_topology_monitor.py:136-178)."""
    new_writer = HostInfo(host="w-new", port=5432, role=HostRole.WRITER)
    reader = HostInfo(host="r1", port=5432, role=HostRole.READER)

    async def _probe(host_info):
        if host_info.host == "w-new":
            return MagicMock(name="winner_conn"), HostRole.WRITER
        raise OSError("unreachable")

    async def _factory():
        # Dead cluster endpoint: the dedicated monitoring connection cannot
        # be reopened, so the loop falls through to panic mode.
        raise OSError("cluster endpoint unreachable")

    provider = _stub_utils()
    provider.query_for_topology = AsyncMock(return_value=(new_writer, reader))

    monitor = AsyncClusterTopologyMonitor(
        topology_utils=provider,
        cluster_id="test-cluster",
        key=("test-cluster", "token"),
        connection_getter=lambda: None,
        refresh_interval_sec=30.0,  # long: proves the tick-request wakeup works
        probe_host=_probe,
        connection_factory=_factory,
    )
    # Stale pre-failover topology seeds the panic probe targets.
    monitor._last_topology = (new_writer, reader)

    async def _run():
        monitor.start()
        topology = await monitor.force_monitoring_refresh(True, timeout_sec=5.0)
        assert topology == (new_writer, reader)
        assert topology_store.get_topology(monitor._key) == (new_writer, reader)
        await monitor.aclose()

    asyncio.run(_run())
