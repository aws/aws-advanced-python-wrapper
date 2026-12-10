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

import atexit
from typing import TYPE_CHECKING, Optional

from aws_xray_sdk.core import xray_recorder

from aws_advanced_python_wrapper.aio.plugin_service import \
    AsyncPluginServiceImpl
from aws_advanced_python_wrapper.connection_provider import \
    ConnectionProviderManager
from aws_advanced_python_wrapper.custom_endpoint_plugin import \
    CustomEndpointMonitor
from aws_advanced_python_wrapper.database_dialect import DatabaseDialectManager
from aws_advanced_python_wrapper.driver_dialect_manager import \
    DriverDialectManager
from aws_advanced_python_wrapper.exception_handling import ExceptionManager
from aws_advanced_python_wrapper.plugin_service import PluginServiceImpl
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.log import Logger
from aws_advanced_python_wrapper.utils.rds_utils import RdsUtils

if TYPE_CHECKING:
    from .utils.test_driver import TestDriver
    from aws_xray_sdk.core.models.segment import Segment

import socket
import timeit
from time import sleep
from typing import ClassVar, List

import boto3
import pytest
import pytest_timeout  # type: ignore[import-untyped]
from botocore.config import Config
from pytest_html import extras as html_extras  # type: ignore[import-untyped]

from tests.integration.container.utils.attempt_state import AttemptState
from .utils import kms_encryption_helper
from .utils.connection_utils import ConnectionUtils
from .utils.database_engine_deployment import DatabaseEngineDeployment
from .utils.proxy_helper import ProxyHelper
from .utils.rds_test_utility import RDS_API_RETRY_CONFIG, RdsTestUtility
from .utils.test_environment import TestEnvironment
from .utils.test_environment_features import TestEnvironmentFeatures
from .utils.test_timings import (CLUSTER_OUTAGE_RERUN_DELAY_SEC,
                                 RDS_EVENTS_BUDGET_SEC,
                                 RDS_EVENTS_CALL_TIMEOUT_SEC,
                                 RDS_EVENTS_LOOKBACK_SEC)

logger = Logger(__name__)

_CLUSTER_DEPLOYMENTS = (DatabaseEngineDeployment.AURORA, DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER)
# During a long outage every test fails, so cap the reruns for the whole session
_MAX_CLUSTER_OUTAGE_RERUNS = 5
_NO_RERUN_MODULE_PREFIXES = (
    "test_autoscaling", "test_blue_green_deployment", "test_failover_performance",
    "test_read_write_splitting_performance")


@pytest.fixture(scope="session", autouse=True)
def _prewarm_aws_pipeline():
    """Force boto3's lazy initialisation on the main thread before any test.

    boto3 defers a lot of lazy init (SSL context, urllib3 pool manager,
    requests.Request construction, AWS credential-chain resolution) until the
    first actual API call. When that first call happens on a worker thread
    concurrently with libpq / psycopg activity during a multi-thread Aurora
    failover, we have observed native-level concurrency races ending in a
    SIGSEGV inside the OpenSSL / urllib3 / psycopg-binary stack.

    A single harmless ``describe_db_clusters`` here materialises all of it
    once, on the main thread, before the first test body spawns any
    failover-handler / topology-monitor worker thread. Implemented as a
    session-scoped autouse fixture rather than a conftest import-time side
    effect so it (a) does NOT fire during pure collection (``--collect-only``,
    or running a single unrelated test) and (b) uses the **configured test
    region** instead of a hardcoded one, exercising the same RDS endpoint the
    tests will hit. Best-effort: a network-poor sandbox must not block the run.
    """
    try:
        info = TestEnvironment.get_current().get_info()
        kwargs = {"service_name": "rds", "region_name": info.get_region()}
        endpoint = info.get_rds_endpoint()
        if endpoint:
            kwargs["endpoint_url"] = endpoint
        boto3.client(**kwargs).describe_db_clusters(MaxRecords=20)
    except Exception as ex:  # noqa: BLE001 -- best-effort, must not block tests
        logger.debug(f"AWS pipeline prewarm failed (non-fatal): {ex}")


@pytest.fixture(scope='module')
def conn_utils():
    return ConnectionUtils()


def pytest_runtest_setup(item):
    test_name: Optional[str] = None
    if hasattr(item, "callspec"):
        current_driver = item.callspec.params.get("test_driver")
        TestEnvironment.get_current().set_current_driver(current_driver)
        test_name = item.callspec.id
    else:
        TestEnvironment.get_current().set_current_driver(None)
        test_name = item.name

    logger.info("Starting test preparation for: " + test_name)

    _Attempt.failed_other_than_outage = False
    ProxyHelper.connectivity_disabled = False
    RdsTestUtility.failover_requested = False
    timeout_settings = _get_attempt_timeout_settings(item)
    AttemptState.reset(None if timeout_settings is None else timeit.default_timer() + timeout_settings.timeout)
    # pytest-timeout cancels its timer when an attempt fails, so a rerun needs a new one
    if timeout_settings is not None and getattr(item, "execution_count", 1) > 1:
        item.config.hook.pytest_timeout_set_timer(item=item, settings=timeout_settings)

    segment: Optional[Segment] = None
    if TestEnvironmentFeatures.TELEMETRY_TRACES_ENABLED in TestEnvironment.get_current().get_features():
        segment = xray_recorder.begin_segment("test: setup")
        segment.put_annotation("engine", TestEnvironment.get_current().get_engine().name)
        segment.put_annotation("deployment", TestEnvironment.get_current().get_deployment().name)
        segment.put_annotation("python_version", TestEnvironment.get_current()
                               .get_info().get_request().get_target_python_version().name)
        if test_name is not None:
            segment.put_annotation("test_name", test_name)

    info = TestEnvironment.get_current().get_info()
    request = info.get_request()

    if TestEnvironmentFeatures.NETWORK_OUTAGES_ENABLED in request.get_features():
        ProxyHelper.enable_all_connectivity()

    deployment = request.get_database_engine_deployment()
    if DatabaseEngineDeployment.AURORA == deployment or DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER == deployment:
        rds_utility = RdsTestUtility(info.get_region(), info.get_rds_endpoint(), RDS_API_RETRY_CONFIG)
        rds_utility.wait_until_cluster_has_desired_status(info.get_db_name(), "available")

        # Need to ensure that cluster details through API matches topology fetched through SQL
        # Wait up to 5min
        instances: List[str] = list()
        start_time = timeit.default_timer()
        while (len(instances) < request.get_num_of_instances()
               or len(instances) == 0
               or not rds_utility.is_db_instance_writer(instances[0])) and (
                timeit.default_timer() - start_time) < 300:  # 5 min

            try:
                instances = rds_utility.get_instance_ids()
            except Exception as ex:
                logger.warning("conftest.ExceptionWhileObtainingInstanceIDs", ex)
                instances = list()

            # Only sleep if condition is still not met
            if (len(instances) < request.get_num_of_instances()
                or len(instances) == 0
                or not rds_utility.is_db_instance_writer(instances[0])) and (
                    timeit.default_timer() - start_time) < 300:
                sleep(5)

        assert len(instances) > 0
        current_writer = instances[0]
        assert rds_utility.is_db_instance_writer(current_writer)

        rds_utility.make_sure_instances_up(instances)

        info.get_database_info().move_instance_first(current_writer)
        info.get_proxy_database_info().move_instance_first(current_writer)

        # Wait for cluster URL to resolve to the writer
        start_time = timeit.default_timer()
        cluster_endpoint = info.get_database_info().get_cluster_endpoint()
        writer_endpoint = info.get_database_info().get_instances()[0].get_host()
        cluster_ip = socket.gethostbyname(cluster_endpoint)
        writer_ip = socket.gethostbyname(writer_endpoint)
        while cluster_ip != writer_ip and (timeit.default_timer() - start_time) < 300:  # 5 min
            sleep(5)
            cluster_ip = socket.gethostbyname(cluster_endpoint)
            writer_ip = socket.gethostbyname(writer_endpoint)

        assert cluster_ip == writer_ip

        RdsUtils.clear_cache()
        services_container.release_resources()
        PluginServiceImpl._host_availability_expiring_cache.clear()
        AsyncPluginServiceImpl._host_availability_expiring_cache.clear()
        DatabaseDialectManager._known_endpoint_dialects.clear()
        CustomEndpointMonitor._custom_endpoint_info_cache.clear()

        ConnectionProviderManager.release_resources()
        ConnectionProviderManager.reset_provider()
        DatabaseDialectManager.reset_custom_dialect()
        DriverDialectManager.reset_custom_dialect()
        ExceptionManager.reset_custom_handler()

        if TestEnvironmentFeatures.TELEMETRY_TRACES_ENABLED in TestEnvironment.get_current().get_features() \
                and segment is not None:
            xray_recorder.end_segment()


def pytest_generate_tests(metafunc):
    if "test_environment" in metafunc.fixturenames:
        environment = TestEnvironment.get_current()
        metafunc.parametrize("test_environment", [environment], ids=[repr(environment)])
    if "test_driver" in metafunc.fixturenames:
        allowed_drivers: List[TestDriver] = TestEnvironment.get_current().get_allowed_test_drivers()
        metafunc.parametrize("test_driver", allowed_drivers)


def pytest_collection_modifyitems(config, items):
    features = TestEnvironment.get_current().get_features()
    skip_async_files = TestEnvironmentFeatures.SKIP_ASYNC_DRIVER_TESTS in features
    async_file_skip = pytest.mark.skip(
        reason="async test excluded by SKIP_ASYNC_DRIVER_TESTS env feature")
    kms_only = TestEnvironmentFeatures.RUN_KMS_ENCRYPTION_TESTS_ONLY in features
    not_kms_skip = pytest.mark.skip(
        reason="not a kms_encryption test, excluded by RUN_KMS_ENCRYPTION_TESTS_ONLY env feature")

    for item in items:
        if kms_only and "kms_encryption" not in item.fspath.basename:
            item.add_marker(not_kms_skip)
            continue

        is_async_file = "_async.py" in str(item.fspath)

        # (1) Legacy guard: when async drivers are disabled entirely, skip every
        # test in a *_async.py file outright. These call connect_async /
        # create_async_engine_for_driver, which only support PG_ASYNC /
        # MYSQL_ASYNC; passing a sync driver raises UnsupportedOperationError.
        # Several async test classes lack the class-level @disable_on_features
        # guard and would otherwise leak through in aurora envs that set
        # FAILOVER_SUPPORTED / IAM / SECRETS_MANAGER / ABORT_CONNECTION_SUPPORTED.
        if skip_async_files and is_async_file:
            item.add_marker(async_file_skip)
            continue

        # (2) File-kind <-> driver-kind matching. test_driver is parametrized
        # over EVERY allowed driver (pytest_generate_tests), so when an env
        # enables both sync and async drivers a *sync* test file is also
        # parametrized with PG_ASYNC / MYSQL_ASYNC. Its synchronous body then
        # calls the async connect func without awaiting -> "'coroutine' /
        # '_ConnectionContextManager' object has no attribute 'cursor'", or the
        # sync plugin/connection stack's dialect detection raises
        # "target driver '...' dialect doesn't support 'transaction_status'".
        # Symmetrically, an async (*_async.py) file must not run with a sync
        # driver. Skip the mismatched parametrizations so every test body only
        # ever meets a driver of the matching kind.
        callspec = getattr(item, "callspec", None)
        driver = callspec.params.get("test_driver") if callspec is not None else None
        if driver is not None and driver.is_async != is_async_file:
            kind = "async" if driver.is_async else "sync"
            file_kind = "async" if is_async_file else "sync"
            item.add_marker(pytest.mark.skip(
                reason=f"{kind} driver {driver.value} not applicable to "
                       f"{file_kind} test file"))

    # On Aurora and Multi-AZ DB clusters, run a test once more when it failed because the cluster stopped
    # accepting connections. Autoscaling and blue/green tests change the cluster, and performance tests
    # would measure a different run, so they are not rerun.
    if TestEnvironment.get_current().get_deployment() in _CLUSTER_DEPLOYMENTS:
        config.option.max_suite_reruns = _MAX_CLUSTER_OUTAGE_RERUNS
        rerun_on_outage = pytest.mark.flaky(
            reruns=1, reruns_delay=CLUSTER_OUTAGE_RERUN_DELAY_SEC, condition=_rerun_after_cluster_outage)
        for item in items:
            if not item.path.name.startswith(_NO_RERUN_MODULE_PREFIXES):
                item.add_marker(rerun_on_outage)


class _Attempt:
    # Set when a failed phase of the current attempt was not a cluster outage
    failed_other_than_outage: ClassVar[bool] = False


def _phase_failed_on_cluster_outage(error: Optional[BaseException]) -> bool:
    return RdsTestUtility.is_rerun_cause(error, RdsTestUtility.failover_requested, ProxyHelper.connectivity_disabled)


def _rerun_after_cluster_outage(error: Optional[BaseException]) -> bool:
    # Rerun only when every failed phase of the attempt was an outage
    return not _Attempt.failed_other_than_outage and _phase_failed_on_cluster_outage(error)


def _get_attempt_timeout_settings(item):
    timeout_settings = pytest_timeout.get_env_settings(item.config)
    timeout_marker = item.get_closest_marker("timeout")
    if timeout_marker is not None:
        if timeout_marker.args:
            timeout = timeout_marker.args[0]
        else:
            timeout = timeout_marker.kwargs.get("timeout", timeout_settings.timeout)
        if len(timeout_marker.args) > 1:
            method = timeout_marker.args[1]
        else:
            method = timeout_marker.kwargs.get("method", timeout_settings.method)
        timeout_settings = timeout_settings._replace(
            timeout=timeout,
            method=method,
            func_only=timeout_marker.kwargs.get("func_only", timeout_settings.func_only))
    # pytest-timeout sets a function-only timer itself at the call. No timeout, or 0, means none.
    if timeout_settings.func_only or not timeout_settings.timeout:
        return None
    return timeout_settings


# trylast makes this the inner wrapper, so the attempt's failures are recorded before
# pytest-rerunfailures evaluates the rerun condition in its own wrapper
@pytest.hookimpl(wrapper=True, trylast=True)
def pytest_runtest_makereport(item, call):
    report = yield
    if report.failed:
        try:
            outage = _phase_failed_on_cluster_outage(call.excinfo.value if call.excinfo is not None else None)
        except Exception as e:  # noqa: BLE001 -- an error here would end the whole session
            logger.warning(f"Could not classify the failure, so the test is not rerun: {e}")
            outage = False
        if not outage:
            _Attempt.failed_other_than_outage = True
        if report.when in ("setup", "call"):
            _attach_recent_rds_events(item, report)
    # CI reports are public and --tb=long prints each frame's arguments, so the values the KMS tests redact() print as ***.
    return kms_encryption_helper.redact_report(report)


def _attach_recent_rds_events(item, report):
    # Shows whether RDS restarted or failed over an instance around a failure
    try:
        info = TestEnvironment.get_current().get_info()
        if info.get_request().get_database_engine_deployment() not in _CLUSTER_DEPLOYMENTS:
            return
        # pytest-timeout stops the test's timer only after this hook, and a lookup that ran past it
        # would end the whole session instead of reporting this failure
        item.config.hook.pytest_timeout_cancel_timer(item=item)
        call_config = Config(
            connect_timeout=RDS_EVENTS_CALL_TIMEOUT_SEC, read_timeout=RDS_EVENTS_CALL_TIMEOUT_SEC,
            retries={"total_max_attempts": 1})
        rds_utility = RdsTestUtility(info.get_region(), info.get_rds_endpoint(), call_config)
        instance_ids = [instance.get_instance_id() for instance in TestEnvironment.get_current().get_instances()]
        events = rds_utility.get_recent_events(
            info.get_db_name(), instance_ids, RDS_EVENTS_LOOKBACK_SEC, RDS_EVENTS_BUDGET_SEC)
        lines = [f"{event.get('Date')} {event.get('SourceIdentifier')}: {event.get('Message')}" for event in events]
    except Exception as e:
        logger.warning(f"Could not read RDS events: {e}")
        return

    for line in lines:
        logger.warning(f"RDS event {line}")
    if lines:
        text = "\n".join(lines)
        report.sections.append(("RDS events", text))
        # pytest-html leaves sections out of rerun reports, but keeps extras
        report.extras = [*getattr(report, "extras", []), html_extras.text(text, name="RDS events")]


def pytest_sessionstart(session):
    TestEnvironment.get_current()


def pytest_sessionfinish(session, exitstatus):
    # Enable all connectivity in case any helper threads are still trying to execute against a disabled host
    ProxyHelper.enable_all_connectivity()


def log_exit():
    print("Python program is exiting...")


atexit.register(log_exit)
