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

"""Async resource cleanup.

Application shutdown ordering::

    await engine.dispose()                        # SQLAlchemy pool
    await release_resources_async()               # wrapper async tasks
    release_resources()                           # wrapper sync threads

In practice ``release_resources_async()`` is a lightweight wrapper around
the sync :func:`aws_advanced_python_wrapper.cleanup.release_resources`,
plus a hook for SP-ers to register their per-instance shutdown coroutines
(topology monitor, any EFM standing tasks in a future version, etc.).
"""

from __future__ import annotations

import asyncio
from typing import Awaitable, Callable, List, Optional

from aws_advanced_python_wrapper.cleanup import \
    release_resources as _sync_release_resources
from aws_advanced_python_wrapper.utils.after_fork import register_after_fork

_registered_shutdown_hooks: List[Callable[[], Awaitable[None]]] = []

# The hooks stop the parent's monitors, whose connections a forked child must not close.
register_after_fork(_registered_shutdown_hooks.clear)


def cancel_task_threadsafe(
        task: asyncio.Task,
        owner_loop: Optional[asyncio.AbstractEventLoop]) -> None:
    """Cancel ``task`` safely even when the caller runs on a DIFFERENT event
    loop/thread than the one that owns the task.

    ``Task.cancel()`` is not thread-safe: module-level monitor registries can
    hand a monitor created on loop A to a caller running on loop B (e.g.
    thread-per-loop web servers), and a direct ``cancel()`` from B corrupts
    loop A's state. Route through ``call_soon_threadsafe`` in that case.
    """
    try:
        running: Optional[asyncio.AbstractEventLoop] = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if owner_loop is not None and running is not owner_loop:
        try:
            owner_loop.call_soon_threadsafe(task.cancel)
        except RuntimeError:
            # Owner loop already closed -- the task can never run again.
            pass
        return
    task.cancel()


def register_shutdown_hook(hook: Callable[[], Awaitable[None]]) -> None:
    """Register a coroutine to be awaited during :func:`release_resources_async`.

    Plugin/monitor instances that own background tasks should register a
    stop method here so application code can fully drain before exit.
    """
    _registered_shutdown_hooks.append(hook)


def unregister_shutdown_hook(hook: Callable[[], Awaitable[None]]) -> None:
    """Drop a hook once the object that registered it has torn itself down.

    The registry is process-global and otherwise only emptied on release, so
    a caller that registers one hook per instance has to remove it.
    """
    try:
        _registered_shutdown_hooks.remove(hook)
    except ValueError:
        pass


def clear_shutdown_hooks() -> None:
    """Testing helper: drop all registered hooks without awaiting them."""
    _registered_shutdown_hooks.clear()


async def release_resources_async() -> None:
    """Drain registered async shutdown hooks then run sync cleanup.

    Safe to call multiple times; hooks are consumed on each call and the
    registry is emptied afterward.
    """
    hooks = list(_registered_shutdown_hooks)
    _registered_shutdown_hooks.clear()
    if hooks:
        await asyncio.gather(*(hook() for hook in hooks), return_exceptions=True)
    _sync_release_resources()
