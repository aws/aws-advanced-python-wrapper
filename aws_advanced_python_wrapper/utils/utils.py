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

import sys
from importlib import import_module
from logging import DEBUG, Formatter, Logger, StreamHandler
from queue import Empty, Queue
from typing import TYPE_CHECKING, Optional, Tuple

from aws_advanced_python_wrapper.hostinfo import HostRole
from aws_advanced_python_wrapper.utils.rds_url_type import RdsUrlType

if TYPE_CHECKING:
    from aws_advanced_python_wrapper.hostinfo import HostInfo


class LogUtils:
    @staticmethod
    def setup_logger(logger: Logger, level: int = DEBUG, format_string: Optional[str] = None):
        for handler in logger.handlers:
            if isinstance(handler, StreamHandler):
                return

        if format_string is None:
            format_string = \
                "%(asctime)s.%(msecs)03d %(name)-12s:%(funcName)s [%(levelname)-8s] - %(threadName)s - %(message)s"

        handler = StreamHandler(stream=sys.stdout)
        handler.setFormatter(Formatter(format_string))
        handler.setLevel(level)

        logger.setLevel(level)
        logger.addHandler(handler)

    @staticmethod
    def log_topology(hosts: Tuple[HostInfo, ...], message_prefix: Optional[str] = None):
        """Returns a formatted string of the topology that looks like the following
        Topology: {
            HostInfo[host=url, port=123]
            <null>
            HostInfo[host=url1, port=234]}

        Args:
            hosts (list): a list of hosts representing the cluster topology
            message_prefix (str): messages to prefix to the topology information

        Returns:
            _type_: a formatted string of the topology
        """
        msg = "\n\t".join(["<null>" if not host else str(host) for host in hosts])
        prefix = "" if not message_prefix else message_prefix + " "
        return prefix + f": {{\n\t{msg}}}"


class QueueUtils:
    @staticmethod
    def get(q: Queue):
        try:
            return q.get_nowait()
        except Empty:
            return None

    @staticmethod
    def clear(q: Queue):
        with q.mutex:
            q.queue.clear()
            q.all_tasks_done.notify_all()
            q.unfinished_tasks = 0


class Utils:
    @staticmethod
    def initialize_class(full_class_name: str, *args):
        try:
            parts = full_class_name.split('.')
            m = import_module(".".join(parts[:-1]))
            return getattr(m, parts[-1])(*args)
        except ModuleNotFoundError:
            return None

    @staticmethod
    def contains_host_and_port(hosts: Tuple[HostInfo, ...], host_and_port: str) -> bool:
        for host in hosts:
            if host.get_host_and_port() == host_and_port:
                return True

        return False

    @staticmethod
    def is_host_name_mismatch(error: Optional[BaseException]) -> bool:
        """Whether a connection failed because the server's certificate is issued for other host names.

        libpq reports it only in the message of the error, which a plugin may have wrapped in its own.
        """
        while error is not None:
            if "does not match host name" in str(error):
                return True
            error = error.__cause__

        return False

    @staticmethod
    def requires_host_identification(url_type: RdsUrlType) -> bool:
        """Whether the instance behind ``url_type`` has to be looked up.

        An instance endpoint names its instance already. A proxy or shard
        group endpoint names a router, which stays reachable and is the right
        thing to monitor; the instance behind it may not accept a direct
        connection at all.
        """
        return url_type not in (
            RdsUrlType.RDS_INSTANCE,
            RdsUrlType.RDS_PROXY,
            RdsUrlType.RDS_AURORA_LIMITLESS_DB_SHARD_GROUP)

    @staticmethod
    def matches_host(host: HostInfo, other: HostInfo) -> bool:
        """Whether two hosts name the same instance.

        Host ids match exactly; host names are compared case-insensitively,
        since DNS names are case-insensitive.
        """
        if host.host_id is not None and host.host_id == other.host_id:
            return True
        return (host.host is not None and other.host is not None
                and host.host.casefold() == other.host.casefold())

    @staticmethod
    def find_host(
            hosts: Tuple[HostInfo, ...],
            instance_id: Optional[str],
            instance_name: Optional[str]) -> Optional[HostInfo]:
        """Find the host a connection is bound to from what ``host_id_query``
        reported.

        The id is matched against ``host_id`` and the name against ``host``.
        The dialects disagree about which column holds which: the Aurora
        queries repeat one value, Multi-AZ returns a numeric id and a short
        name, and the plain MySQL and PostgreSQL queries return the name
        first. Matching on either column covers all of them.
        """
        return next(
            (host for host in hosts
             if host.host_id == instance_id or host.host == instance_name),
            None)

    @staticmethod
    def get_writer(hosts: Tuple[HostInfo, ...]) -> Optional[HostInfo]:
        for host in hosts:
            if host.role == HostRole.WRITER:
                return host
        return None
