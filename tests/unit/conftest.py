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
from typing import TYPE_CHECKING, Any, Optional, Tuple

import pytest

from aws_advanced_python_wrapper.aio.aurora_connection_tracker import \
    AsyncOpenedConnectionTracker
from aws_advanced_python_wrapper.aio.minor_plugins import AsyncDeveloperPlugin
from aws_advanced_python_wrapper.aio.plugin_service import \
    AsyncPluginServiceImpl
from aws_advanced_python_wrapper.aws_secrets_manager_plugin import (
    Secret, get_secret_storage_service)
from aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin import \
    SecretRefresher
from aws_advanced_python_wrapper.connection_provider import \
    ConnectionProviderManager
from aws_advanced_python_wrapper.database_dialect import DatabaseDialectManager
from aws_advanced_python_wrapper.driver_dialect_manager import \
    DriverDialectManager
from aws_advanced_python_wrapper.exception_handling import ExceptionManager
from aws_advanced_python_wrapper.pg_driver_dialect import PgDriverDialect
from aws_advanced_python_wrapper.plugin_service import PluginServiceImpl
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)

if TYPE_CHECKING:
    from types import SimpleNamespace


def pytest_runtest_setup(item):
    services_container.get_storage_service().clear_all()
    # Monitors are keyed partly by event loop, and each test gets a new
    # loop whose identity can be recycled, so a monitor from the previous
    # test would otherwise be handed to this one.
    services_container.get_monitor_service().stop_all()
    PluginServiceImpl._host_availability_expiring_cache.clear()
    AsyncPluginServiceImpl._host_availability_expiring_cache.clear()
    DatabaseDialectManager._known_endpoint_dialects.clear()
    AsyncOpenedConnectionTracker._tracked.clear()
    AsyncDeveloperPlugin.clear()
    SecretRefresher._pending.clear()

    ConnectionProviderManager.reset_provider()
    DatabaseDialectManager.reset_custom_dialect()
    DriverDialectManager.reset_custom_dialect()
    ExceptionManager.reset_custom_handler()


def _wait_then_return(event: threading.Event, value: Any, started: Optional[threading.Event] = None):
    def wait(*args, **kwargs):
        if started is not None:
            started.set()
        event.wait(timeout=5)
        return value
    return wait


@pytest.fixture
def wait_then_return():
    return _wait_then_return


def _put_secret(cache_key: Tuple, value: SimpleNamespace, age_sec: int = 0) -> None:
    secret = Secret(value)
    secret.fetch_time_ns -= age_sec * 1_000_000_000
    get_secret_storage_service().put(Secret, cache_key, secret, item_expiration_ns=60 * 60 * 1_000_000_000)


@pytest.fixture
def put_secret():
    return _put_secret


def _join_refresh_threads() -> None:
    for thread in threading.enumerate():
        if thread.name == "aws-sm2-refresh":
            thread.join(5)


@pytest.fixture
def join_refresh_threads():
    return _join_refresh_threads


@pytest.fixture
def timeout_dialect(mocker):
    dialect = PgDriverDialect(Properties({WrapperProperties.SOCKET_TIMEOUT_SEC.name: "0.05"}))
    event = threading.Event()
    # The abort ends the cursor call that waits, so no worker is left running.
    mocker.patch.object(dialect, "abort_connection", side_effect=lambda conn: event.set())
    return dialect, event
