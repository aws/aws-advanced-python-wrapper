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

import threading

import pytest

from aws_advanced_python_wrapper.aio.aurora_connection_tracker import \
    AsyncOpenedConnectionTracker
from aws_advanced_python_wrapper.aio.minor_plugins import AsyncDeveloperPlugin
from aws_advanced_python_wrapper.aio.plugin_service import \
    AsyncPluginServiceImpl
from aws_advanced_python_wrapper.connection_provider import \
    ConnectionProviderManager
from aws_advanced_python_wrapper.database_dialect import DatabaseDialectManager
from aws_advanced_python_wrapper.driver_dialect_manager import \
    DriverDialectManager
from aws_advanced_python_wrapper.exception_handling import ExceptionManager
from aws_advanced_python_wrapper.host_list_provider import AuroraTopologyUtils
from aws_advanced_python_wrapper.pg_driver_dialect import PgDriverDialect
from aws_advanced_python_wrapper.plugin_service import PluginServiceImpl
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)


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

    ConnectionProviderManager.reset_provider()
    DatabaseDialectManager.reset_custom_dialect()
    DriverDialectManager.reset_custom_dialect()
    ExceptionManager.reset_custom_handler()


@pytest.fixture
def release_topology_utils_pool():
    yield
    services_container.release_thread_pool(AuroraTopologyUtils._executor_name, wait=True)


def _wait_then_return(event, value):
    def wait(*args):
        event.wait(timeout=1)
        return value
    return wait


@pytest.fixture
def wait_then_return():
    return _wait_then_return


class _KeyPresenceSpy:
    def __init__(self, target, key):
        self._target = target
        self._key = key
        self.calls = []

    def __getattr__(self, name):
        method = getattr(self._target, name)

        def record_presence(*args, **kwargs):
            result = method(*args, **kwargs)
            self.calls.append((name, self._key in self._target))
            return result
        return record_presence


@pytest.fixture
def key_presence_spy():
    return _KeyPresenceSpy


@pytest.fixture
def timeout_dialect(mocker):
    dialect = PgDriverDialect(Properties({WrapperProperties.SOCKET_TIMEOUT_SEC.name: "0.05"}))
    event = threading.Event()
    # The abort ends the cursor call that waits, so no worker is left running.
    mocker.patch.object(dialect, "abort_connection", side_effect=lambda conn: event.set())
    return dialect, event
