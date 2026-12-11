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

import json
import os
import threading
import warnings
from time import perf_counter_ns
from unittest.mock import MagicMock
from weakref import WeakSet

import pytest

from aws_advanced_python_wrapper.aio import cleanup as aio_cleanup
from aws_advanced_python_wrapper.aurora_connection_tracker_plugin import \
    OpenedConnectionTracker
from aws_advanced_python_wrapper.aws_credentials_manager import \
    AwsCredentialsManager
from aws_advanced_python_wrapper.blue_green_plugin import BlueGreenPlugin
from aws_advanced_python_wrapper.utils import services_container


class _FakeMonitor:
    def __init__(self) -> None:
        self.pid = os.getpid()

    def stop(self) -> None:
        pass

    def close(self) -> None:
        pass

    @property
    def can_dispose(self) -> bool:
        return True

    @property
    def last_activity_ns(self) -> int:
        return perf_counter_ns()


@pytest.fixture
def parent_state():
    tracked_connection = MagicMock()

    async def shutdown_hook() -> None:
        pass

    services_container.get_monitor_service().run_if_absent(_FakeMonitor, "cluster-1", _FakeMonitor)
    BlueGreenPlugin._status_providers.put("1", MagicMock())
    OpenedConnectionTracker._opened_connections["instance-1:5432"] = WeakSet([tracked_connection])
    AwsCredentialsManager._clients["secretsmanager"] = MagicMock()
    aio_cleanup.register_shutdown_hook(shutdown_hook)
    yield
    aio_cleanup.clear_shutdown_hooks()
    AwsCredentialsManager.release_resources()
    OpenedConnectionTracker._opened_connections.clear()
    BlueGreenPlugin._status_providers.clear()
    services_container.release_resources()


def _child_state() -> dict:
    monitor = services_container.get_monitor_service().run_if_absent(_FakeMonitor, "cluster-1", _FakeMonitor)
    state = {
        "monitor_created_in_child": monitor.pid == os.getpid(),
        "status_providers": len(BlueGreenPlugin._status_providers),
        "tracked_hosts": len(OpenedConnectionTracker._opened_connections),
        "aws_clients": len(AwsCredentialsManager._clients),
        "shutdown_hooks": len(aio_cleanup._registered_shutdown_hooks),
        "thread_names": [thread.name for thread in threading.enumerate()],
    }
    services_container.release_resources()
    return state


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")
def test_forked_child_drops_parent_wrapper_state(parent_state):
    read_fd, write_fd = os.pipe()
    with warnings.catch_warnings():
        # Python 3.12+ warns when a process with threads forks, which is the case this test covers.
        warnings.filterwarnings("ignore", message="This process .* is multi-threaded", category=DeprecationWarning)
        pid = os.fork()
    if pid == 0:
        try:
            os.close(read_fd)
            os.write(write_fd, json.dumps(_child_state()).encode())
        except BaseException:
            os._exit(1)
        os._exit(0)

    os.close(write_fd)
    with os.fdopen(read_fd, "rb") as reader:
        output = reader.read()
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    state = json.loads(output)
    assert state["monitor_created_in_child"] is True
    assert state["status_providers"] == 0
    assert state["tracked_hosts"] == 0
    assert state["aws_clients"] == 0
    assert state["shutdown_hooks"] == 0
    assert "MonitorService-Cleanup" in state["thread_names"]
    assert "BatchingEventPublisher" in state["thread_names"]
