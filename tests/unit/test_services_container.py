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
from time import perf_counter_ns, sleep

import pytest

from aws_advanced_python_wrapper.utils import services_container


class _FakeMonitor:
    def __init__(self) -> None:
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True

    def close(self) -> None:
        pass

    @property
    def can_dispose(self) -> bool:
        return True

    @property
    def last_activity_ns(self) -> int:
        return perf_counter_ns()


@pytest.fixture(autouse=True)
def cleanup():
    yield
    services_container.release_resources()


@pytest.fixture
def parent_services():
    event_publisher = services_container.get_event_publisher()
    monitor_service = services_container.get_monitor_service()
    yield event_publisher, monitor_service
    monitor_service.release_resources()
    event_publisher.release_resources()
    services_container._instance._inherited.clear()


def test_reset_after_fork_replaces_services(parent_services):
    event_publisher, monitor_service = parent_services
    storage_service = services_container.get_storage_service()
    thread_pool = services_container.get_thread_pool("TestPool")

    services_container._instance._reset_after_fork()

    assert services_container.get_event_publisher() is not event_publisher
    assert services_container.get_storage_service() is not storage_service
    assert services_container.get_monitor_service() is not monitor_service
    assert services_container.get_thread_pool("TestPool") is not thread_pool
    thread_pool.shutdown()


def test_reset_after_fork_starts_new_monitor_for_inherited_key(parent_services):
    _, monitor_service = parent_services
    inherited = monitor_service.run_if_absent(_FakeMonitor, "cluster-1", _FakeMonitor)

    services_container._instance._reset_after_fork()

    monitor = services_container.get_monitor_service().run_if_absent(_FakeMonitor, "cluster-1", _FakeMonitor)
    assert monitor is not inherited


def test_release_resources_after_fork_does_not_stop_inherited_monitors(parent_services):
    _, monitor_service = parent_services
    inherited = monitor_service.run_if_absent(_FakeMonitor, "cluster-1", _FakeMonitor)

    services_container._instance._reset_after_fork()
    services_container.release_resources()

    assert inherited.stopped is False


def test_reset_after_fork_replaces_held_lock(parent_services):
    held = services_container._instance._lock
    held.acquire()
    try:
        services_container._instance._reset_after_fork()

        lock = services_container._instance._lock
        assert lock.acquire(blocking=False) is True
        lock.release()
    finally:
        held.release()


def test_services_are_created_once_when_threads_race_after_fork(mocker, parent_services):
    services_container._instance._reset_after_fork()
    monitor_service_class = services_container.MonitorService

    def slow_monitor_service(event_publisher):
        sleep(0.1)
        return monitor_service_class(event_publisher)

    mocker.patch.object(services_container, "MonitorService", side_effect=slow_monitor_service)
    barrier = threading.Barrier(2)
    monitor_services = []

    def first_use():
        barrier.wait()
        monitor_services.append(services_container.get_monitor_service())

    threads = [threading.Thread(target=first_use, name=f"FirstUse-{i}") for i in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert monitor_services[0] is monitor_services[1]
