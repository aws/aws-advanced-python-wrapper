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

"""Central spec for the integration-test suite's timings.

These constants are *test-tuning* knobs — they exist to absorb Aurora's
control-plane lag and DNS-rotation races without flaking. Each one has a
rationale in the docstring below; please update the docstring when
adjusting a value, and keep tests importing from here rather than
re-introducing magic numbers at call sites.

If you find yourself adding a fifth-or-sixth tuning constant at a call
site, add it here instead.
"""

from __future__ import annotations

# ───── Cluster-RO DNS-routing race ─────────────────────────────────────
# Aurora's ``cluster-ro-*`` reader endpoint can briefly route a fresh TCP
# connect to the writer instance in the window right after the cluster's
# reader is first marked healthy. The wrapper's SRW cache pins the reader
# connection per ``AwsWrapperConnection``, so toggling ``read_only`` on
# the same wrapper doesn't reach the DNS layer twice. The test absorbs
# the race by retrying with brand-new top-level wrapper connections.
#
# 4 attempts at ~1 fresh-connect/iteration covers Aurora's documented
# "few seconds" routing race comfortably; an unhealthy cluster fails the
# fresh connect itself, which fails earlier with a useful error.
RWS_CLUSTER_RO_DNS_RETRY_ATTEMPTS: int = 4

# ───── Custom-endpoint monitor refresh ─────────────────────────────────
# Make the CustomEndpointMonitor poll the AWS RDS API every 2 s instead
# of the default 30 s. Without this, ``modify_db_cluster_endpoint`` in
# the test races the monitor: the test's wait helper confirms AWS-side
# endpoint update via direct RDS-API check, but the wrapper's monitor
# still has its previous (stale) member set when ``conn.read_only =
# False`` fires, so ReadWriteSplittingPlugin's writer-discovery fails
# and the test raises ReadWriteSplittingError instead of switching
# cleanly. 2 s is short enough to close the race, long enough to avoid
# hammering the RDS API in a tight loop.
CUSTOM_ENDPOINT_INFO_REFRESH_RATE_MS: int = 2_000

# ───── ``writer_changed`` SQL-probe loop ───────────────────────────────
# Inside ``RdsTestUtility.writer_changed`` we open a fresh raw driver
# connection through the cluster endpoint and poll. ``connect_timeout``
# bounds each individual connect attempt (Aurora can sit on a half-open
# TCP for ~10 s under load if we don't cap this). ``poll_interval`` is
# the sleep between successive probes.
WRITER_CHANGED_PROBE_CONNECT_TIMEOUT_SEC: int = 5
WRITER_CHANGED_PROBE_POLL_INTERVAL_SEC: float = 2.0

# ───── Failover helper deadline ────────────────────────────────────────
# ``RdsTestUtility.failover_cluster_and_wait_until_writer_changed`` waits
# for a new writer, for the initial writer to restart as a reader, for the
# cluster endpoint's DNS and for the other instances. Every wait shares one
# deadline, so a cluster that stops answering for minutes fails one test
# instead of running past pytest's 600 s ``--timeout``, which ends the
# whole session. This bounds one call to about 420 s (one RDS status read,
# and one connect attempt for each instance, can run past it); the setup
# hook's waits are separate. A normal failover takes 20 to 35 s.
FAILOVER_DEADLINE_SEC: float = 420
# How long one failover request gets to produce a new writer before the
# helper checks whether the initial writer is still the writer.
WRITER_CHANGE_TIMEOUT_SEC: float = 180
# Aurora can keep the initial writer as the writer, or make it the writer
# again. The helper then requests the failover again, at most this many times
# and only while this much of the deadline is left.
FAILOVER_MAX_REISSUES: int = 2
FAILOVER_REISSUE_MIN_REMAINING_SEC: float = 120
# After the failover the initial writer restarts and answers as a reader.
# If it keeps answering as the writer for this long without a break, it is
# still, or again, the writer. Before a normal restart it answers as the
# writer for well under a minute.
INITIAL_WRITER_REVERT_WINDOW_SEC: float = 60
INITIAL_WRITER_POLL_INTERVAL_SEC: float = 1
# How long ``RdsTestUtility`` waits for the cluster to reach a status when
# no timeout is passed in.
CLUSTER_STATUS_TIMEOUT_SEC: float = 600
# How long ``make_sure_instances_up`` waits in all for the instances to
# reach the RDS status ``available`` and then accept a connection. An
# earlier deadline from the caller shortens it.
INSTANCE_UP_TIMEOUT_SEC: float = 300
# How often ``make_sure_instances_up`` reads the instances' RDS status.
INSTANCE_STATUS_POLL_INTERVAL_SEC: float = 2
# The CI jobs share the account's RDS API rate. A throttled RDS API call is
# tried this many times in all, in botocore's adaptive retry mode, which
# also slows the client's own requests after a throttle.
RDS_API_MAX_ATTEMPTS: int = 13
# The connect and read timeout of each of those attempts, so that all
# attempts of a call to an RDS API endpoint that stops answering, with
# their backoff, end inside the test's pytest timeout.
RDS_API_CALL_TIMEOUT_SEC: float = 10

# ───── RDS events on a failed test ────────────────────────────────────
# When a test fails on an Aurora or Multi-AZ DB cluster, the conftest logs
# the cluster's and its instances' RDS events from this far back, to show
# whether RDS restarted or failed over an instance around the failure. It covers one
# failover helper call plus the test's own work. Each RDS API call gets a
# short timeout and one attempt, the lookup stops at the first failed call,
# and it reads no more sources once its budget is spent, so it adds well
# under a minute to the failed test.
RDS_EVENTS_LOOKBACK_SEC: float = 900
RDS_EVENTS_CALL_TIMEOUT_SEC: float = 5
RDS_EVENTS_BUDGET_SEC: float = 20

# ───── Rerun after a cluster outage ───────────────────────────────────
# On Aurora and Multi-AZ DB clusters, a test that failed because the
# cluster stopped accepting connections is run once more after this delay,
# so the instances can come back first.
CLUSTER_OUTAGE_RERUN_DELAY_SEC: float = 60

# ───── Long-running failover-during-transaction test ───────────────────
# ``test_writer_fail_within_transaction_start_transaction`` exercises a
# rare-but-realistic pathology: a writer instance failing mid-transaction
# on a multi-instance Aurora cluster, where the wrapper has to detect
# the broken connection, drive ReaderFailoverHandler + WriterFailoverHandler,
# wait for promotion, and re-bind the session. End-to-end this is bounded
# by ``failover_timeout_sec`` (default 300 s) but the test combines that
# with extra topology-refresh polling, so 900 s is a sensible ceiling
# that catches genuine hangs without hiding real timeouts.
FAILOVER_WITHIN_TRANSACTION_PYTEST_TIMEOUT_SEC: int = 900

# ───── Blue/Green switchover tests ─────────────────────────────────────
# The plugin holds a call it suspends in IN_PROGRESS for at most
# ``bg_connect_timeout_ms`` (30 s by default) per pass, so a correct call
# returns within two of those.
BG_SUSPENDED_CALL_MAX_SEC: float = 60
# A suspended call waits on the plugin's status in 50 ms steps, which uses
# far less of its thread's CPU than this.
BG_SUSPENDED_CALL_MAX_CPU_SEC: float = 1.0
# The plugin publishes each phase for at least 1.7 s, so the test's status
# observer sees every phase at this poll rate.
BG_PLUGIN_STATUS_POLL_SEC: float = 0.02
# How long a test thread sleeps between two checks of what it waits for.
BG_WAIT_STEP_SEC: float = 0.5
# How long the sync test waits for the plugin to give the blue cluster
# endpoint its SOURCE role before it chooses the probes' host.
BG_PROBE_HOST_ROLE_WAIT_SEC: float = 20
# Connect attempts, and the connect timeout of each, for a probe connection.
# POST lasts 23 to 26 s.
BG_PROBE_CONNECT_ATTEMPTS: int = 3
BG_PROBE_CONNECT_TIMEOUT_SEC: int = 10
# How long the async test waits for its probe to connect. That connection
# owns the status provider, so the other threads start after it.
BG_ASYNC_PROBE_CONNECT_WAIT_SEC: float = 30
# Ends an async probe execute that never returns, past
# BG_SUSPENDED_CALL_MAX_SEC, so the probe's loop can stop the status provider.
BG_ASYNC_EXECUTE_TIMEOUT_SEC: float = 75
# From thread start: the trigger waits for the other threads to be ready,
# then 30 s, before it requests the switchover.
BG_SWITCHOVER_REQUEST_WAIT_SEC: float = 150
# From the request: the plugin published COMPLETED 41 to 45 s after it.
BG_SWITCHOVER_WAIT_SEC: float = 240
# From the request: the RDS API reported SWITCHOVER_COMPLETED 68 to 73 s
# after it.
BG_API_STATUS_WAIT_SEC: float = 300
BG_API_STATUS_POLL_INTERVAL_SEC: float = 5
# How long the main thread waits for the trigger thread after it stopped
# waiting for the request.
BG_TRIGGER_JOIN_SEC: float = 5
# One deadline for every test thread to stop.
BG_THREAD_JOIN_SEC: float = 20
# The switchover tests' marker overrides the harness's 600 s ``--timeout``.
# pytest-timeout's thread method counts the setup hook as well. Worst case:
# setup + 30 s (async probe connect; the sync role wait is 20 s) + 150 s
# (latest request) + 300 s (RDS API wait from the request) + 20 s (thread
# stop) = setup + 500 s, so a run fits when setup takes under 400 s. Setup
# takes about a minute on a healthy cluster; its own waits allow up to
# 1500 s (cluster status 600 s, instances 300 s and 300 s, DNS 300 s).
BG_SWITCHOVER_PYTEST_TIMEOUT_SEC: int = 900

# ───── KMS Encryption Plugin tests ─────────────────────────────────────
# A plugin connection with ``encryption_metadata_cache_refresh_interval_sec=1``
# reloads the metadata about once a second; 15 s absorbs a slow refresh
# thread on a loaded runner, polled every 0.25 s.
KMS_METADATA_REFRESH_WAIT_SEC: float = 15
KMS_METADATA_REFRESH_POLL_SEC: float = 0.25

# PostgreSQL's logging collector writes a statement to its file after the
# statement returns, so a statement-log scan waits for the marker it ran.
KMS_STATEMENT_LOG_WAIT_SEC: float = 10
KMS_STATEMENT_LOG_POLL_SEC: float = 0.2

# The ceiling for the threads that share one psycopg connection to finish
# their statements; a thread still alive after it fails the test.
KMS_THREAD_JOIN_TIMEOUT_SEC: float = 60

# The plugin guide's bound on one KMS attempt: up to 5 s to connect and
# 10 s for KMS to answer.
KMS_ATTEMPT_BOUND_SEC: float = 15

# After a failover the wrapper keeps the old writer marked unavailable for
# 5 minutes, so read/write splitting can switch to it as a reader only
# after that; 390 s covers the 300 s and the instance's own return.
KMS_AURORA_READER_RETURN_SEC: float = 390
KMS_AURORA_READER_RETURN_POLL_SEC: float = 5

# The ceiling for a reader to show a row the writer has just committed.
KMS_AURORA_REPLICATION_WAIT_SEC: float = 30
KMS_AURORA_REPLICATION_POLL_SEC: float = 1

# CloudTrail's event history can lag a KMS call by many minutes; the manual
# CloudTrail test polls it every minute for up to 25 minutes.
KMS_CLOUDTRAIL_DELIVERY_SEC: float = 25 * 60
KMS_CLOUDTRAIL_POLL_SEC: float = 60

# The shortest STS session AssumeRole allows. The manual expiry test waits
# up to 10 minutes past it for STS to report the session expired.
KMS_ROLE_SESSION_SEC: int = 900
KMS_ROLE_SESSION_EXPIRY_WAIT_SEC: float = KMS_ROLE_SESSION_SEC + 600
KMS_ROLE_SESSION_EXPIRY_POLL_SEC: float = 30

# ───── Secrets Manager v2 plugin tests ─────────────────────────────────
# Secrets Manager can return the previous value of a secret for about a
# second after a write; the rotation tests poll until it returns the new one.
SECRETS_MANAGER_READ_AFTER_WRITE_TIMEOUT_SEC: float = 15
SECRETS_MANAGER_READ_AFTER_WRITE_POLL_SEC: float = 0.5

SECRETS_MANAGER_V2_SHORT_EXPIRATION_SEC: int = 1
# Half a second past the short expiration, the cached secret is stale but still usable.
SECRETS_MANAGER_V2_STALE_WAIT_SEC: float = SECRETS_MANAGER_V2_SHORT_EXPIRATION_SEC + 0.5

# The delay the stale-secret tests add to each GetSecretValue call; a connect
# that waited for a call takes at least this long.
SECRETS_MANAGER_V2_SLOW_FETCH_SEC: float = 3.0
