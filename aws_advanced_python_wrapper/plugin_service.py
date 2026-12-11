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

import os
from typing import TYPE_CHECKING, ClassVar, List, Type, TypeVar

from aws_advanced_python_wrapper import LogUtils
from aws_advanced_python_wrapper.aurora_initial_connection_strategy_plugin import \
    AuroraInitialConnectionStrategyPluginFactory
from aws_advanced_python_wrapper.blue_green_plugin import \
    BlueGreenPluginFactory
from aws_advanced_python_wrapper.custom_endpoint_plugin import \
    CustomEndpointPluginFactory
from aws_advanced_python_wrapper.encryption.kms_encryption_plugin import \
    KmsEncryptionPluginFactory
from aws_advanced_python_wrapper.failover_v2_plugin import \
    FailoverV2PluginFactory
from aws_advanced_python_wrapper.fastest_response_strategy_plugin import \
    FastestResponseStrategyPluginFactory
from aws_advanced_python_wrapper.federated_plugin import \
    FederatedAuthPluginFactory
from aws_advanced_python_wrapper.gdb_failover_plugin import \
    GdbFailoverPluginFactory
from aws_advanced_python_wrapper.limitless_plugin import LimitlessPluginFactory
from aws_advanced_python_wrapper.okta_plugin import OktaAuthPluginFactory
from aws_advanced_python_wrapper.states.session_state_service import (
    SessionStateService, SessionStateServiceImpl)
from aws_advanced_python_wrapper.utils.utils import Utils

if TYPE_CHECKING:
    from aws_advanced_python_wrapper.driver_dialect import DriverDialect
    from aws_advanced_python_wrapper.driver_dialect_manager import DriverDialectManager
    from aws_advanced_python_wrapper.pep249 import Connection
    from aws_advanced_python_wrapper.plugin import Plugin, PluginFactory

from abc import abstractmethod
from concurrent.futures import TimeoutError
from contextvars import ContextVar
from functools import partial
from typing import (Any, Callable, Dict, FrozenSet, Mapping, Optional,
                    Protocol, Set, Tuple)

from aws_advanced_python_wrapper.allowed_and_blocked_hosts import \
    AllowedAndBlockedHosts
from aws_advanced_python_wrapper.aurora_connection_tracker_plugin import \
    AuroraConnectionTrackerPluginFactory
from aws_advanced_python_wrapper.aws_secrets_manager_plugin import \
    AwsSecretsManagerPluginFactory
from aws_advanced_python_wrapper.connect_time_plugin import \
    ConnectTimePluginFactory
from aws_advanced_python_wrapper.connection_lifetime_plugin import \
    ConnectionLifetimePluginFactory
from aws_advanced_python_wrapper.connection_provider import (
    ConnectionProvider, ConnectionProviderManager)
from aws_advanced_python_wrapper.database_dialect import (
    DatabaseDialect, DatabaseDialectManager, DialectUtils)
from aws_advanced_python_wrapper.default_plugin import DefaultPlugin
from aws_advanced_python_wrapper.developer_plugin import DeveloperPluginFactory
from aws_advanced_python_wrapper.driver_configuration_profiles import \
    DriverConfigurationProfiles
from aws_advanced_python_wrapper.errors import (AwsWrapperError,
                                                QueryTimeoutError,
                                                UnsupportedOperationError)
from aws_advanced_python_wrapper.exception_handling import (ExceptionHandler,
                                                            ExceptionManager)
from aws_advanced_python_wrapper.execute_time_plugin import \
    ExecuteTimePluginFactory
from aws_advanced_python_wrapper.failover_plugin import FailoverPluginFactory
from aws_advanced_python_wrapper.gdb_read_write_splitting_plugin import \
    GdbReadWriteSplittingPluginFactory
from aws_advanced_python_wrapper.host_availability import HostAvailability
from aws_advanced_python_wrapper.host_list_provider import (
    ConnectionStringHostListProvider, HostListProvider,
    HostListProviderService)
from aws_advanced_python_wrapper.host_monitoring_plugin import \
    HostMonitoringPluginFactory
from aws_advanced_python_wrapper.host_monitoring_v2_plugin import \
    HostMonitoringV2PluginFactory
from aws_advanced_python_wrapper.hostinfo import HostInfo, HostRole
from aws_advanced_python_wrapper.iam_plugin import IamAuthPluginFactory
from aws_advanced_python_wrapper.pep249_methods import DbApiMethod
from aws_advanced_python_wrapper.plugin import CanReleaseResources
from aws_advanced_python_wrapper.read_write_splitting_plugin import \
    ReadWriteSplittingPluginFactory
from aws_advanced_python_wrapper.simple_read_write_splitting_plugin import \
    SimpleReadWriteSplittingPluginFactory
from aws_advanced_python_wrapper.stale_dns_plugin import StaleDnsPluginFactory
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.log import Logger
from aws_advanced_python_wrapper.utils.messages import Messages
from aws_advanced_python_wrapper.utils.notifications import (
    ConnectionEvent, HostEvent, OldConnectionSuggestedAction)
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          PropertiesUtils,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.utils.storage.cache_map import CacheMap
from aws_advanced_python_wrapper.utils.telemetry.telemetry import (
    TelemetryContext, TelemetryFactory, TelemetryTraceLevel)

logger = Logger(__name__)


class PluginServiceManagerContainer:
    @property
    def plugin_service(self) -> PluginService:
        return self._plugin_service

    @plugin_service.setter
    def plugin_service(self, value: PluginService) -> None:
        self._plugin_service = value

    @property
    def plugin_manager(self) -> PluginManager:
        return self._plugin_manager

    @plugin_manager.setter
    def plugin_manager(self, value: PluginManager) -> None:
        self._plugin_manager = value


StatusType = TypeVar('StatusType')
UnwrapType = TypeVar('UnwrapType')


class PluginService(ExceptionHandler, Protocol):
    @property
    @abstractmethod
    def all_hosts(self) -> Tuple[HostInfo, ...]:
        ...

    @property
    @abstractmethod
    def hosts(self) -> Tuple[HostInfo, ...]:
        ...

    @property
    @abstractmethod
    def allowed_and_blocked_hosts(self) -> Optional[AllowedAndBlockedHosts]:
        ...

    @allowed_and_blocked_hosts.setter
    def allowed_and_blocked_hosts(self, allowed_and_blocked_hosts: Optional[AllowedAndBlockedHosts]):
        ...

    @property
    @abstractmethod
    def current_connection(self) -> Optional[Connection]:
        ...

    def set_current_connection(self, connection: Connection, host_info: HostInfo):
        ...

    @property
    @abstractmethod
    def current_host_info(self) -> HostInfo:
        ...

    @property
    @abstractmethod
    def original_url(self) -> str:
        ...

    @property
    @abstractmethod
    def initial_connection_host_info(self) -> Optional[HostInfo]:
        ...

    @property
    @abstractmethod
    def routed_host_info(self) -> Optional[HostInfo]:
        """The host a plugin routed the pending connect to, if any.

        A plugin that connects to a host other than the one it was asked for
        records its choice here, and a plugin that wants to know where the
        connect went should read it. Do not consume it: connect hooks unwind
        from the innermost plugin outwards, so a plugin that took the value
        would hide it from every plugin outside it and from the wrapper, which
        is what adopts it as the current host.
        """
        ...

    @routed_host_info.setter
    @abstractmethod
    def routed_host_info(self, value: Optional[HostInfo]):
        ...

    @abstractmethod
    def take_routed_host_info(self) -> Optional[HostInfo]:
        """Return the routed host and clear it. For the wrapper's use."""
        ...

    @property
    @abstractmethod
    def host_list_provider(self) -> HostListProvider:
        ...

    @host_list_provider.setter
    @abstractmethod
    def host_list_provider(self, provider: HostListProvider):
        ...

    @property
    @abstractmethod
    def session_state_service(self):
        ...

    @property
    @abstractmethod
    def is_in_transaction(self) -> bool:
        ...

    @property
    @abstractmethod
    def driver_dialect(self) -> DriverDialect:
        ...

    @property
    @abstractmethod
    def database_dialect(self) -> DatabaseDialect:
        ...

    @property
    @abstractmethod
    def is_dialect_confirmed(self) -> bool:
        """Whether :attr:`database_dialect` is final, confirmed via a live connection probe or user configuration.
        """
        ...

    @property
    @abstractmethod
    def network_bound_methods(self) -> Set[str]:
        ...

    @property
    @abstractmethod
    def props(self) -> Properties:
        ...

    @property
    @abstractmethod
    def current_call_context(self) -> Optional[PluginCallContext]:
        """
        The context of the ``Cursor.execute`` or ``Cursor.executemany`` call this thread is running through the plugins.

        Read it only while handling one of those two methods. Each of those calls has its own context, a call made
        from inside a plugin included, and the enclosing one is current again once it returns. Other methods get no
        context of their own, so while one of them runs inside such a call, this still returns the enclosing call's
        context. ``None`` when no such call is running on this thread.

        The value belongs to the calling thread, not to this connection's plugin service. Another thread sees it only
        through a copy of this thread's context taken during the call (``contextvars.copy_context()``, or a thread
        that inherits its creator's context), and such a copy holds no arguments once the call has returned.
        """
        ...

    def is_network_bound_method(self, method_name: str) -> bool:
        ...

    def update_in_transaction(self, is_in_transaction: Optional[bool] = None):
        ...

    def update_dialect(self, connection: Optional[Connection] = None):
        ...

    def update_driver_dialect(self, connection_provider: ConnectionProvider):
        ...

    def accepts_strategy(self, role: HostRole, strategy: str) -> bool:
        """
        Returns a boolean indicating if any of the configured :py:class:`ConnectionPlugin` or :py:class:`ConnectionProvider` objects implement the
        specified host selection strategy for the given role in  :py:method:`ConnectionPlugin.get_host_info_by_strategy`
        or :py:method:`ConnectionProvider.get_host_info_by_strategy`.

        :param role: the desired role of the selected host - either a reader host or a writer host.
        :param strategy: the strategy that should be used to pick a host (eg "random").
        :return: `True` if any of the configured :py:class:`ConnectionPlugin` or :py:class:`ConnectionProvider` objects support the selection of a
        host with the requested role and strategy via :py:method:`ConnectionPlugin.get_host_info_by_strategy`
        or :py:method:`ConnectionProvider.get_host_info_by_strategy`. Otherwise, return `False`.
        """
        ...

    def get_host_info_by_strategy(self, role: HostRole, strategy: str, host_list: Optional[List[HostInfo]] = None) -> Optional[HostInfo]:
        """
        Selects a :py:class:`HostInfo` with the requested role from available hosts using the requested strategy.
        :py:method:`PluginService.accepts_strategy` should be called first to evaluate if any of the configured :py:class:`ConnectionPlugin`
        or :py:class:`ConnectionProvider` objects support the selection of a host with the requested role and strategy.

        :param role: the desired role of the selected host - either a reader host or a writer host.
        :param strategy: the strategy that should be used to pick a host (eg "random").
        :param host_list: Optional list to select host from given input.
        :return: a py:class:`HostInfo` with the requested role.
        """
        ...

    def get_host_role(self, connection: Optional[Connection] = None) -> HostRole:
        ...

    def refresh_host_list(self, connection: Optional[Connection] = None):
        ...

    def force_refresh_host_list(self, connection: Optional[Connection] = None):
        ...

    def force_monitoring_refresh_host_list(self, should_verify_writer: bool, timeout_sec: float) -> bool:
        ...

    def connect(self, host_info: HostInfo, props: Properties, plugin_to_skip: Optional[Plugin] = None) -> Connection:
        """
        Establishes a connection to the given host using the given driver protocol and properties. If a
        non-default :py:class`ConnectionProvider` has been set with :py:method:`ConnectionProviderManager.set_connection_provider`,
        the connection will be created by the non-default ConnectionProvider.
        Otherwise, the connection will be created by the default :py:class`DriverConnectionProvider`.

        :param host_info: the host details for the desired connection.
        :param props: the connection properties.
        :param plugin_to_skip: the calling plugin, which will be skipped in the plugin chain when trying to connect.
        :return: a :py:class`Connection` to the requested host.
        """
        ...

    def force_connect(self, host_info: HostInfo, props: Properties, plugin_to_skip: Optional[Plugin] = None) -> Connection:
        """
        Establishes a connection to the given host using the given driver protocol and properties.
        This call differs from connect in that the default :py:class`DriverConnectionProvider` will be used to establish the connection even if
        a non-default :py:class`ConnectionProvider` has been set via :py:method:`ConnectionProviderManager.set_connection_provider`.

        :param host_info: the host details for the desired connection.
        :param props: the connection properties.
        :param plugin_to_skip: the calling plugin, which will be skipped in the plugin chain when trying to connect.
        :return: a :py:class`Connection` to the requested host.
        """
        ...

    def set_availability(self, host_info: HostInfo, availability: HostAvailability):
        """Mark every host matching ``host_info`` by host id or host name."""
        ...

    def get_availability(self, host_url: str) -> Optional[HostAvailability]:
        ...

    def identify_connection(self, connection: Optional[Connection] = None) -> Optional[HostInfo]:
        ...

    def get_connection_provider_manager(self) -> ConnectionProviderManager:
        ...

    def get_telemetry_factory(self) -> TelemetryFactory:
        ...

    @abstractmethod
    def is_plugin_in_use(self, plugin_class: Type[Plugin]):
        ...

    @abstractmethod
    def set_status(self, clazz: Type[StatusType], status: Optional[StatusType], key: str):
        ...

    @abstractmethod
    def get_status(self, clazz: Type[StatusType], key: str) -> Optional[StatusType]:
        ...


class PluginServiceImpl(PluginService, HostListProviderService, CanReleaseResources):
    _STATUS_CACHE_EXPIRATION_NANO = 60 * 60 * 1_000_000_000  # one hour
    _HOST_AVAILABILITY_EXPIRATION_NANO = 5 * 60 * 1_000_000_000  # five minutes
    _host_availability_expiring_cache: CacheMap[str, HostAvailability] = CacheMap()

    _executor_name: ClassVar[str] = "PluginServiceImplExecutor"

    def __init__(
            self,
            container: PluginServiceManagerContainer,
            props: Properties,
            target_func: Callable,
            driver_dialect_manager: DriverDialectManager,
            driver_dialect: DriverDialect,
            session_state_service: Optional[SessionStateService] = None):
        self._container = container
        self._container.plugin_service = self
        self._props = props
        self._original_url = PropertiesUtils.get_url(props)
        self._host_list_provider: HostListProvider = ConnectionStringHostListProvider(self, props)

        self._all_hosts: Tuple[HostInfo, ...] = ()
        self._current_connection: Optional[Connection] = None
        self._current_host_info: Optional[HostInfo] = None
        self._initial_connection_host_info: Optional[HostInfo] = None
        self._routed_host_info: Optional[HostInfo] = None
        self._exception_manager: ExceptionManager = ExceptionManager()
        self._is_in_transaction: bool = False
        self._dialect_provider = DatabaseDialectManager(props)
        self._target_func = target_func
        self._driver_dialect_manager = driver_dialect_manager
        self._driver_dialect = driver_dialect
        self._database_dialect = self._dialect_provider.get_dialect(driver_dialect.dialect_code, props)
        self._is_dialect_confirmed: bool = self._dialect_provider.is_confirmed_dialect()
        self._session_state_service = session_state_service if session_state_service is not None else SessionStateServiceImpl(self, props)
        self._thread_pool = services_container.get_thread_pool(self._executor_name)

    @property
    def all_hosts(self) -> Tuple[HostInfo, ...]:
        return self._all_hosts

    @property
    def hosts(self) -> Tuple[HostInfo, ...]:
        host_permissions = self.allowed_and_blocked_hosts
        if host_permissions is None:
            return self._all_hosts

        hosts = self._all_hosts
        allowed_ids = host_permissions.allowed_host_ids
        blocked_ids = host_permissions.blocked_host_ids

        if allowed_ids is not None:
            hosts = tuple(host for host in hosts if host.host_id in allowed_ids)

        if blocked_ids is not None:
            hosts = tuple(host for host in hosts if host.host_id not in blocked_ids)

        return hosts

    @property
    def allowed_and_blocked_hosts(self) -> Optional[AllowedAndBlockedHosts]:
        return services_container.get_storage_service().get(AllowedAndBlockedHosts, self._original_url)

    @allowed_and_blocked_hosts.setter
    def allowed_and_blocked_hosts(self, allowed_and_blocked_hosts: Optional[AllowedAndBlockedHosts]):
        storage = services_container.get_storage_service()
        if allowed_and_blocked_hosts is None:
            storage.remove(AllowedAndBlockedHosts, self._original_url)
        else:
            storage.put(AllowedAndBlockedHosts, self._original_url, allowed_and_blocked_hosts)

    @property
    def current_connection(self) -> Optional[Connection]:
        return self._current_connection

    def set_current_connection(self, connection: Optional[Connection], host_info: Optional[HostInfo]):
        # Whoever set a routed host has been superseded by this call, which
        # names the host the connection is on. Switches that reuse a cached
        # connection never run a connect, so this is the only place that
        # clears the field for them.
        self._routed_host_info = None
        old_connection = self._current_connection

        if self._current_connection is None:
            self._current_connection = connection
            self._current_host_info = host_info
            self.session_state_service.reset()

            self._container.plugin_manager.notify_connection_changed({ConnectionEvent.INITIAL_CONNECTION})
            return

        if connection is not None and old_connection is not None and old_connection != connection:
            # Update an existing connection.

            is_in_transaction = self._is_in_transaction
            self.session_state_service.begin()

            try:
                self._current_connection = connection
                self._current_host_info = host_info

                self.session_state_service.apply_current_session_state(connection)
                self.update_in_transaction(False)

                if is_in_transaction and WrapperProperties.ROLLBACK_ON_SWITCH.get_bool(self.props):
                    try:
                        old_connection.rollback()
                    except Exception:
                        # Ignore any exception.
                        pass

                old_connection_suggested_action = \
                    self._container.plugin_manager.notify_connection_changed({ConnectionEvent.CONNECTION_OBJECT_CHANGED})

                if old_connection_suggested_action != OldConnectionSuggestedAction.PRESERVE and not self.driver_dialect.is_closed(old_connection):

                    try:
                        self.session_state_service.apply_pristine_session_state(old_connection)
                    except Exception:
                        # Ignore any exception.
                        pass

                    try:
                        old_connection.close()
                    except Exception:
                        # Ignore any exception.
                        pass
            finally:
                self.session_state_service.complete()

    @property
    def current_host_info(self) -> HostInfo:
        if self._current_host_info is not None:
            return self._current_host_info

        self._current_host_info = self._initial_connection_host_info
        if self._current_host_info is not None:
            logger.debug("PluginServiceImpl.SetCurrentHostInfo", self._current_host_info)
            return self._current_host_info

        all_hosts = self.all_hosts
        if not all_hosts:
            raise AwsWrapperError(Messages.get("PluginServiceImpl.HostListEmpty"))

        self._current_host_info = (
            next((host_info for host_info in all_hosts if host_info.role == HostRole.WRITER), None))
        if self._current_host_info:
            allowed_hosts = self.hosts
            if not Utils.contains_host_and_port(allowed_hosts, self._current_host_info.get_host_and_port()):
                raise AwsWrapperError(
                    Messages.get_formatted(
                        "PluginServiceImpl.CurrentHostNotAllowed",
                        self._current_host_info.get_host_and_port(), LogUtils.log_topology(allowed_hosts)))
        else:
            allowed_hosts = self.hosts
            if len(allowed_hosts) > 0:
                self._current_host_info = self.hosts[0]

        if self._current_host_info is None:
            raise AwsWrapperError(Messages.get("PluginServiceImpl.CouldNotDetermineCurrentHost"))

        logger.debug("PluginServiceImpl.SetCurrentHostInfo", self._current_host_info)
        return self._current_host_info

    @property
    def original_url(self) -> str:
        return self._original_url

    @property
    def initial_connection_host_info(self) -> Optional[HostInfo]:
        return self._initial_connection_host_info

    @initial_connection_host_info.setter
    def initial_connection_host_info(self, value: HostInfo):
        self._initial_connection_host_info = value

    @property
    def routed_host_info(self) -> Optional[HostInfo]:
        return self._routed_host_info

    @routed_host_info.setter
    def routed_host_info(self, value: Optional[HostInfo]):
        self._routed_host_info = value

    def take_routed_host_info(self) -> Optional[HostInfo]:
        routed = self._routed_host_info
        self._routed_host_info = None
        return routed

    @property
    def host_list_provider(self) -> HostListProvider:
        return self._host_list_provider

    @host_list_provider.setter
    def host_list_provider(self, value: HostListProvider):
        self._host_list_provider = value

    @property
    def session_state_service(self) -> SessionStateService:
        return self._session_state_service

    @property
    def is_in_transaction(self) -> bool:
        return self._is_in_transaction

    @property
    def driver_dialect(self) -> DriverDialect:
        return self._driver_dialect

    @property
    def database_dialect(self) -> DatabaseDialect:
        return self._database_dialect

    @property
    def is_dialect_confirmed(self) -> bool:
        return self._is_dialect_confirmed

    @property
    def network_bound_methods(self) -> Set[str]:
        return self._driver_dialect.network_bound_methods

    @property
    def props(self) -> Properties:
        return self._props

    @property
    def current_call_context(self) -> Optional[PluginCallContext]:
        return _CURRENT_CALL_CONTEXT.get()

    def update_in_transaction(self, is_in_transaction: Optional[bool] = None):
        if is_in_transaction is not None:
            self._is_in_transaction = is_in_transaction
        elif self.current_connection is not None:
            self._is_in_transaction = self.driver_dialect.is_in_transaction(self.current_connection)
        else:
            raise AwsWrapperError(Messages.get("PluginServiceImpl.UnableToUpdateTransactionStatus"))

    def is_network_bound_method(self, method_name: str):
        if len(self.network_bound_methods) == 1 and \
                list(self.network_bound_methods)[0] == "*":
            return True
        return method_name in self.network_bound_methods

    def update_dialect(self, connection: Optional[Connection] = None):
        # Updates both database dialects and driver dialect

        connection = self.current_connection if connection is None else connection
        if connection is None:
            raise AwsWrapperError(Messages.get("PluginServiceImpl.UpdateDialectConnectionNone"))

        original_dialect = self._database_dialect
        self._database_dialect = \
            self._dialect_provider.query_for_dialect(
                self._original_url,
                self._initial_connection_host_info,
                connection,
                self.driver_dialect)
        self._is_dialect_confirmed = True

        if original_dialect is not self._database_dialect:
            self._update_host_list_provider(connection)

    def _update_host_list_provider(self, connection: Optional[Connection] = None):
        """Rebuild the host list provider for the current database dialect.
        """
        host_list_provider_init = self._database_dialect.get_host_list_provider_supplier(self)
        self.host_list_provider = host_list_provider_init(self, self._props)
        self.refresh_host_list(connection)

    def update_driver_dialect(self, connection_provider: ConnectionProvider):
        self._driver_dialect = self._driver_dialect_manager.get_pool_connection_driver_dialect(
            connection_provider, self._driver_dialect, self._props)

    def accepts_strategy(self, role: HostRole, strategy: str) -> bool:
        plugin_manager: PluginManager = self._container.plugin_manager
        return plugin_manager.accepts_strategy(role, strategy)

    def get_host_info_by_strategy(self, role: HostRole, strategy: str, host_list: Optional[List[HostInfo]] = None) -> Optional[HostInfo]:
        plugin_manager: PluginManager = self._container.plugin_manager
        return plugin_manager.get_host_info_by_strategy(role, strategy, host_list)

    def get_host_role(self, connection: Optional[Connection] = None) -> HostRole:
        connection = connection if connection is not None else self.current_connection
        if connection is None:
            raise AwsWrapperError(Messages.get("PluginServiceImpl.GetHostRoleConnectionNone"))

        timeout_sec = WrapperProperties.AUXILIARY_QUERY_TIMEOUT_SEC.get_float(self._props)
        return DialectUtils.get_host_role(
                connection,
                self._driver_dialect,
                self.database_dialect.is_reader_query,
                self._thread_pool,
                timeout_sec)

    def refresh_host_list(self, connection: Optional[Connection] = None):
        connection = self.current_connection if connection is None else connection
        updated_host_list: Tuple[HostInfo, ...] = self.host_list_provider.refresh(connection)
        if updated_host_list != self._all_hosts:
            self._update_host_availability(updated_host_list)
            self._update_hosts(updated_host_list)

    def force_refresh_host_list(self, connection: Optional[Connection] = None):
        connection = self.current_connection if connection is None else connection
        updated_host_list: Tuple[HostInfo, ...] = self.host_list_provider.force_refresh(connection)
        if updated_host_list != self._all_hosts:
            self._update_host_availability(updated_host_list)
            self._update_hosts(updated_host_list)

    def force_monitoring_refresh_host_list(self, should_verify_writer: bool, timeout_sec: float) -> bool:
        try:
            updated_host_list = self.host_list_provider.force_monitoring_refresh(should_verify_writer, timeout_sec)
            if updated_host_list is not None:
                self._update_host_availability(updated_host_list)
                self._update_hosts(updated_host_list)
                return True
        except TimeoutError:
            logger.debug(f"Force refresh timeout after {timeout_sec} sec")

        return False

    def connect(self, host_info: HostInfo, props: Properties, plugin_to_skip: Optional[Plugin] = None) -> Connection:
        plugin_manager: PluginManager = self._container.plugin_manager
        # The routed host belongs to one connect. Clearing it here stops this
        # connect's plugins reading the host a previous one landed on.
        self._routed_host_info = None
        return plugin_manager.connect(
            self._target_func, self._driver_dialect, host_info, props, self.current_connection is None, plugin_to_skip)

    def force_connect(
            self, host_info: HostInfo, props: Properties, plugin_to_skip: Optional[Plugin] = None) -> Connection:
        plugin_manager: PluginManager = self._container.plugin_manager
        self._routed_host_info = None
        return plugin_manager.force_connect(
            self._target_func, self._driver_dialect, host_info, props, self.current_connection is None, plugin_to_skip)

    def set_availability(self, host_info: HostInfo, availability: HostAvailability):
        hosts_to_change = [
            host for host in self.all_hosts if Utils.matches_host(host_info, host)]
        if not hosts_to_change:
            return

        changes: Dict[str, Set[HostEvent]] = {}
        for host in hosts_to_change:
            # Through the strategy, not the raw field: a host whose backoff
            # window has elapsed reads as available again, and marking it down
            # is a change the plugins should hear about.
            previous = host.get_availability()
            host.set_availability(availability)
            self._host_availability_expiring_cache.put(
                host.url, availability, PluginServiceImpl._HOST_AVAILABILITY_EXPIRATION_NANO)
            if previous != availability:
                event = HostEvent.WENT_UP if availability == HostAvailability.AVAILABLE else HostEvent.WENT_DOWN
                changes[host.url] = {event, HostEvent.HOST_CHANGED}

        if changes:
            self._container.plugin_manager.notify_host_list_changed(changes)

    def get_availability(self, host_url: str) -> Optional[HostAvailability]:
        return PluginServiceImpl._host_availability_expiring_cache.get(host_url)

    def identify_connection(self, connection: Optional[Connection] = None) -> Optional[HostInfo]:
        connection = self.current_connection if connection is None else connection
        if connection is None:
            raise AwsWrapperError(Messages.get("PluginServiceImpl.ErrorIdentifyConnection"))

        try:
            timeout_sec = WrapperProperties.AUXILIARY_QUERY_TIMEOUT_SEC.get_float(self._props)
            instance_ids = DialectUtils.get_instance_id(
                connection,
                self._driver_dialect,
                self.database_dialect.host_id_query,
                self._thread_pool,
                timeout_sec)

            if instance_ids is None:
                # Not an error: the connect hooks that identify a host call
                # this, and a host whose id the database does not report is
                # simply unidentifiable, not a failed connect.
                return None

            topology = self.host_list_provider.refresh(connection)
            is_force_refresh = False
            if topology is None:
                topology = self.host_list_provider.force_refresh(connection)
                is_force_refresh = True

            if topology is None:
                return None

            found_host: Optional[HostInfo] = Utils.find_host(topology, *instance_ids)

            if found_host is None and not is_force_refresh:
                topology = self.host_list_provider.force_refresh(connection)
                if topology is None:
                    return None

                found_host = Utils.find_host(topology, *instance_ids)

            return found_host
        except TimeoutError as e:
            raise QueryTimeoutError(Messages.get("PluginServiceImpl.IdentifyConnectionTimeout")) from e
        except UnsupportedOperationError as e:
            raise e
        except Exception as e:
            raise AwsWrapperError(Messages.get("PluginServiceImpl.ErrorIdentifyConnection")) from e

    def is_network_exception(self, error: Optional[Exception] = None, sql_state: Optional[str] = None) -> bool:
        return self._exception_manager.is_network_exception(
            dialect=self.database_dialect, error=error, sql_state=sql_state)

    def is_login_exception(self, error: Optional[Exception] = None, sql_state: Optional[str] = None) -> bool:
        return self._exception_manager.is_login_exception(
            dialect=self.database_dialect, error=error, sql_state=sql_state)

    def is_read_only_connection_exception(self, error: Optional[Exception] = None, sql_state: Optional[str] = None) -> bool:
        return self._exception_manager.is_read_only_connection_exception(
            dialect=self.database_dialect, error=error, sql_state=sql_state)

    def get_connection_provider_manager(self) -> ConnectionProviderManager:
        return self._container.plugin_manager.connection_provider_manager

    def get_telemetry_factory(self) -> TelemetryFactory:
        return self._container.plugin_manager.telemetry_factory

    def _update_host_availability(self, hosts: Tuple[HostInfo, ...]):
        for host in hosts:
            availability: Optional[HostAvailability] = self._host_availability_expiring_cache.get(host.url)
            if availability:
                host.set_availability(availability)

    def _update_hosts(self, new_hosts: Tuple[HostInfo, ...]):
        old_hosts_dict = {x.url: x for x in self._all_hosts}
        new_hosts_dict = {x.url: x for x in new_hosts}

        changes: Dict[str, Set[HostEvent]] = {}

        for host in self._all_hosts:
            corresponding_new_host = new_hosts_dict.get(host.url)
            if corresponding_new_host is None:
                changes[host.url] = {HostEvent.HOST_DELETED}
            else:
                host_changes: Set[HostEvent] = self._compare(host, corresponding_new_host)
                if len(host_changes) > 0:
                    changes[host.url] = host_changes

        for key, value in new_hosts_dict.items():
            if key not in old_hosts_dict:
                changes[key] = {HostEvent.HOST_ADDED}

        if len(changes) > 0:
            self._all_hosts = tuple(new_hosts) if new_hosts is not None else ()
            self._container.plugin_manager.notify_host_list_changed(changes)

    def _compare(self, host_a: HostInfo, host_b: HostInfo) -> Set[HostEvent]:
        changes: Set[HostEvent] = set()
        if host_a.host != host_b.host or host_a.port != host_b.port:
            changes.add(HostEvent.URL_CHANGED)

        if host_a.role != host_b.role:
            if host_b.role == HostRole.WRITER:
                changes.add(HostEvent.CONVERTED_TO_WRITER)
            elif host_b.role == HostRole.READER:
                changes.add(HostEvent.CONVERTED_TO_READER)

        if host_a.get_availability() != host_b.get_availability():
            if host_b.get_availability() == HostAvailability.AVAILABLE:
                changes.add(HostEvent.WENT_UP)
            elif host_b.get_availability() == HostAvailability.UNAVAILABLE:
                changes.add(HostEvent.WENT_DOWN)

        if len(changes) > 0:
            changes.add(HostEvent.HOST_CHANGED)

        return changes

    def is_plugin_in_use(self, plugin_class: Type[Plugin]) -> bool:
        return self._container.plugin_manager.is_plugin_in_use(plugin_class)

    def release_resources(self):
        try:
            if self.current_connection is not None:
                self.current_connection.close()
        except Exception:
            # ignore
            pass

        host_list_provider = self.host_list_provider
        if host_list_provider is not None and isinstance(host_list_provider, CanReleaseResources):
            host_list_provider.release_resources()

    def set_status(self, clazz: Type[StatusType], status: Optional[StatusType], key: str):
        storage = services_container.get_storage_service()
        if status is None:
            storage.remove(clazz, key)
        else:
            storage.put(clazz, key, status)

    def get_status(self, clazz: Type[StatusType], key: str) -> Optional[StatusType]:
        status = services_container.get_storage_service().get(clazz, key)
        if status is None:
            return None

        if not isinstance(status, clazz):
            raise ValueError(
                Messages.get_formatted(
                    "PluginServiceImpl.incorrectStatusType",
                    clazz.__name__,
                    key,
                    status.__class__.__name__,
                    status))

        return status

    @classmethod
    def _reset_after_fork(cls) -> None:
        # A parent thread may have held the cache's lock when the process forked.
        cls._host_availability_expiring_cache = CacheMap()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=PluginServiceImpl._reset_after_fork)


class PluginCallContext:
    """The arguments of the ``Cursor.execute`` or ``Cursor.executemany`` call the plugins are handling.

    Each plugin's ``execute`` receives the arguments as they are when its turn comes. A plugin that needs to hand
    different ones to the plugins after it and to the target driver method assigns a new tuple to ``args`` and a new
    mapping to ``kwargs`` before it calls its ``execute_func``. Before it assigns, a plugin can call :py:meth:`holds` to
    check that the context holds the argument objects it was handed. Changing either object in place is not allowed, and
    the caller's own objects must never be modified. The target driver method receives exactly what is assigned, even
    when it is empty. A replacement lasts until the plugin that made it returns, so a plugin before it that calls its
    ``execute_func`` again starts from the arguments it saw.

    Reached through :py:attr:`PluginService.current_call_context`.
    """

    __slots__ = ("args", "kwargs")

    def __init__(self, args: Tuple[Any, ...], kwargs: Mapping[str, Any]):
        self.args = args
        self.kwargs = kwargs

    def holds(self, args: Tuple[Any, ...], kwargs: Mapping[str, Any]) -> bool:
        """Whether this context holds the argument objects a plugin was handed, so it is that call's context.

        :param args: The positional arguments the plugin's ``execute`` received.
        :param kwargs: The keyword arguments the plugin's ``execute`` received.
        :return: True when each positional argument and each keyword value is the context's own object (compared
            with ``is``).
        """
        return (len(self.args) == len(args) and all(a is b for a, b in zip(self.args, args, strict=False))
                and self.kwargs.keys() == kwargs.keys() and all(self.kwargs[k] is v for k, v in kwargs.items()))


# The methods whose call gets a PluginCallContext. Their target driver functions (in AwsWrapperCursor) take the
# context's arguments.
_CALL_CONTEXT_METHODS: FrozenSet[DbApiMethod] = frozenset({DbApiMethod.CURSOR_EXECUTE, DbApiMethod.CURSOR_EXECUTEMANY})

# The current call's context belongs to the calling thread, not to a plugin service, so it is a ContextVar. Resetting
# its token in PluginManager.execute makes the enclosing call's context current again after a nested call.
_CURRENT_CALL_CONTEXT: ContextVar[Optional[PluginCallContext]] = ContextVar(
    "aws_advanced_python_wrapper_plugin_call_context", default=None)


class PluginChainCallableInfo:
    """Container for plugin chain callable and subscription information."""
    def __init__(self, func: Callable, is_subscribed: bool):
        self.func = func
        self.is_subscribed = is_subscribed


class PluginManager(CanReleaseResources):
    PLUGIN_FACTORIES: Dict[str, Type[PluginFactory]] = {
        "iam": IamAuthPluginFactory,
        "aws_secrets_manager": AwsSecretsManagerPluginFactory,
        "aurora_connection_tracker": AuroraConnectionTrackerPluginFactory,
        "host_monitoring": HostMonitoringPluginFactory,
        "host_monitoring_v2": HostMonitoringV2PluginFactory,
        "failover": FailoverPluginFactory,
        "failover_v2": FailoverV2PluginFactory,
        "gdb_failover": GdbFailoverPluginFactory,
        "read_write_splitting": ReadWriteSplittingPluginFactory,
        "srw": SimpleReadWriteSplittingPluginFactory,
        "gdb_rw": GdbReadWriteSplittingPluginFactory,
        "fastest_response_strategy": FastestResponseStrategyPluginFactory,
        "stale_dns": StaleDnsPluginFactory,
        "custom_endpoint": CustomEndpointPluginFactory,
        "connection_lifetime": ConnectionLifetimePluginFactory,
        "connect_time": ConnectTimePluginFactory,
        "execute_time": ExecuteTimePluginFactory,
        "dev": DeveloperPluginFactory,
        "federated_auth": FederatedAuthPluginFactory,
        "okta": OktaAuthPluginFactory,
        "initial_connection": AuroraInitialConnectionStrategyPluginFactory,
        "limitless": LimitlessPluginFactory,
        "bg": BlueGreenPluginFactory,
        "kms_encryption": KmsEncryptionPluginFactory
    }

    WEIGHT_RELATIVE_TO_PRIOR_PLUGIN = -1

    # The final list of plugins will be sorted by weight, starting from the lowest values up to
    # the highest values. The first plugin of the list will have the lowest weight, and the
    # last one will have the highest weight.
    PLUGIN_FACTORY_WEIGHTS: Dict[Type[PluginFactory], int] = {
        ConnectionLifetimePluginFactory: 30,
        CustomEndpointPluginFactory: 40,
        AuroraInitialConnectionStrategyPluginFactory: 50,
        AuroraConnectionTrackerPluginFactory: 100,
        StaleDnsPluginFactory: 200,
        ReadWriteSplittingPluginFactory: 300,
        SimpleReadWriteSplittingPluginFactory: 310,
        GdbReadWriteSplittingPluginFactory: 320,
        KmsEncryptionPluginFactory: 390,
        FailoverPluginFactory: 400,
        FailoverV2PluginFactory: 410,
        GdbFailoverPluginFactory: 420,
        HostMonitoringPluginFactory: 500,
        HostMonitoringV2PluginFactory: 510,
        BlueGreenPluginFactory: 550,
        FastestResponseStrategyPluginFactory: 600,
        IamAuthPluginFactory: 700,
        AwsSecretsManagerPluginFactory: 800,
        FederatedAuthPluginFactory: 900,
        LimitlessPluginFactory: 950,
        OktaAuthPluginFactory: 1000,
        ConnectTimePluginFactory: WEIGHT_RELATIVE_TO_PRIOR_PLUGIN,
        ExecuteTimePluginFactory: WEIGHT_RELATIVE_TO_PRIOR_PLUGIN,
        DeveloperPluginFactory: WEIGHT_RELATIVE_TO_PRIOR_PLUGIN
    }

    def __init__(
            self, container: PluginServiceManagerContainer, props: Properties, telemetry_factory: TelemetryFactory):
        self._props: Properties = props
        self._function_cache: list[Optional[PluginChainCallableInfo]] = [None] * (DbApiMethod.ALL.id + 1)    # last element in DbApiMethod
        self._container = container
        self._container.plugin_manager = self
        self._connection_provider_manager = ConnectionProviderManager()
        self._telemetry_factory = telemetry_factory
        self._telemetry_in_use = telemetry_factory.in_use()
        self._plugins = self.get_plugins()

    @property
    def num_plugins(self) -> int:
        return len(self._plugins)

    @property
    def connection_provider_manager(self) -> ConnectionProviderManager:
        return self._connection_provider_manager

    @property
    def telemetry_factory(self) -> TelemetryFactory:
        return self._telemetry_factory

    def get_current_connection_provider(self, host_info: HostInfo, properties: Properties):
        return self.connection_provider_manager.get_connection_provider(host_info, properties)

    @staticmethod
    def register_plugin(
            plugin_code: str, plugin_factory: Type[PluginFactory], weight: int = WEIGHT_RELATIVE_TO_PRIOR_PLUGIN):
        PluginManager.PLUGIN_FACTORIES[plugin_code] = plugin_factory
        PluginManager.PLUGIN_FACTORY_WEIGHTS[plugin_factory] = weight

    def get_plugins(self) -> List[Plugin]:
        plugin_factories: List[PluginFactory] = []
        plugins: List[Plugin] = []

        profile_name = WrapperProperties.PROFILE_NAME.get(self._props)
        if profile_name is not None:
            if not DriverConfigurationProfiles.contains_profile(profile_name):
                raise AwsWrapperError(
                    Messages.get_formatted("PluginManager.ConfigurationProfileNotFound", profile_name))
            plugin_factories = DriverConfigurationProfiles.get_plugin_factories(profile_name)
        else:
            plugin_codes = WrapperProperties.PLUGINS.get(self._props, False)
            if plugin_codes is None:
                driver_dialect = self._container.plugin_service.driver_dialect
                plugin_codes = WrapperProperties.MYSQL_CONNECTOR_DEFAULT_PLUGINS \
                    if driver_dialect.dialect_code == "mysql-connector-python" \
                    else WrapperProperties.DEFAULT_PLUGINS

            if plugin_codes != "":
                plugin_factories = self.create_plugin_factories_from_list(plugin_codes.split(","))

        for factory in plugin_factories:
            plugin = factory.get_instance(self._container.plugin_service, self._props)
            plugins.append(plugin)

        plugins.append(DefaultPlugin(self._container.plugin_service, self._connection_provider_manager))

        return plugins

    def create_plugin_factories_from_list(self, plugin_code_list: List[str]) -> List[PluginFactory]:
        factory_types: List[Type[PluginFactory]] = []
        for plugin_code in plugin_code_list:
            plugin_code = plugin_code.strip()
            if plugin_code not in PluginManager.PLUGIN_FACTORIES:
                raise AwsWrapperError(Messages.get_formatted("PluginManager.InvalidPlugin", plugin_code))

            factory_types.append(PluginManager.PLUGIN_FACTORIES[plugin_code])

        if len(factory_types) <= 0:
            return []

        auto_sort_plugins = WrapperProperties.AUTO_SORT_PLUGIN_ORDER.get(self._props)
        if auto_sort_plugins:
            weights = PluginManager.get_factory_weights(factory_types)
            factory_types.sort(key=lambda factory_type: weights[factory_type])
            plugin_code_list.sort(key=lambda plugin_code: weights[PluginManager.PLUGIN_FACTORIES[plugin_code]])
            logger.debug("PluginManager.ResortedPlugins", plugin_code_list)

        factories: List[PluginFactory] = []
        for factory_type in factory_types:
            factory = object.__new__(factory_type)
            factories.append(factory)

        return factories

    @staticmethod
    def get_factory_weights(factory_types: List[Type[PluginFactory]]) -> Dict[Type[PluginFactory], int]:
        last_weight = 0
        weights: Dict[Type[PluginFactory], int] = {}
        for factory_type in factory_types:
            weight = PluginManager.PLUGIN_FACTORY_WEIGHTS[factory_type]
            if weight is None or weight == PluginManager.WEIGHT_RELATIVE_TO_PRIOR_PLUGIN:
                # This plugin factory is unknown, or it has relative (to prior plugin factory) weight.
                last_weight += 1
                weights[factory_type] = last_weight
            else:
                # Otherwise, use the wight assigned to this plugin factory
                weights[factory_type] = weight

                # Remember this weight for subsequent factories that may have relative (to this plugin factory) weight.
                last_weight = weight

        return weights

    def must_use_pipeline(self, method: DbApiMethod) -> bool:
        """Whether this method has to run through the plugin pipeline.

        The pipeline is required when the method always uses it, when the chain has not been
        built yet (nothing to decide on), when a real plugin is subscribed, or when telemetry
        is on (so per-plugin NESTED spans are still emitted).

        The trailing ``is_network_bound_method`` term keeps network-bound methods on the
        pipeline even when nothing else requires it: DefaultPlugin.execute also applies
        DriverDialect.execute's socket timeout and its interrupt-and-wait cleanup. Skipping
        that for a network-bound method lets a later close/reuse race a still-running operation
        (env-4 SIGSEGV), so those methods stay on the pipeline regardless of subscriptions.
        """
        plugin_chain_info: Optional[PluginChainCallableInfo] = self._function_cache[method.id]
        return (method.always_use_pipeline
                or plugin_chain_info is None
                or plugin_chain_info.is_subscribed
                or self._telemetry_in_use
                or self._container.plugin_service.is_network_bound_method(method.method_name))

    def execute(self, target: object, method: DbApiMethod, target_driver_func: Callable, *args, **kwargs) -> Any:
        plugin_service = self._container.plugin_service
        driver_dialect = plugin_service.driver_dialect
        conn: Optional[Connection] = driver_dialect.get_connection_from_obj(target)
        current_conn: Optional[Connection] = driver_dialect.unwrap_connection(plugin_service.current_connection)

        if method not in [DbApiMethod.CONNECTION_CLOSE, DbApiMethod.CURSOR_CLOSE] and conn is not None and conn != current_conn:
            raise AwsWrapperError(Messages.get_formatted("PluginManager.MethodInvokedAgainstOldConnection", type(target).__name__))

        if conn is None and method in [DbApiMethod.CONNECTION_CLOSE, DbApiMethod.CURSOR_CLOSE]:
            return None

        context: TelemetryContext | None
        context = self._telemetry_factory.open_telemetry_context(method.method_name, TelemetryTraceLevel.TOP_LEVEL)
        if context is not None:
            context.set_attribute("python_call", method.method_name)

        call_context = PluginCallContext(args, kwargs) if method in _CALL_CONTEXT_METHODS else None
        token = None if call_context is None else _CURRENT_CALL_CONTEXT.set(call_context)
        try:
            if call_context is None:
                result = self._execute_with_subscribed_plugins(
                    method,
                    # next_plugin_func is defined later in make_pipeline
                    lambda plugin, next_plugin_func: plugin.execute(target, method.method_name, next_plugin_func, *args, **kwargs),
                    target_driver_func,
                    None)
            else:
                result = self._execute_with_call_context(target, method, target_driver_func, call_context)
            if context is not None:
                context.set_success(True)

            return result
        except Exception as e:
            if context is not None:
                context.set_success(False)
            raise e
        finally:
            if token is not None:
                _CURRENT_CALL_CONTEXT.reset(token)
            if call_context is not None:
                # A copy of this thread's context taken during the call (one a plugin passes to a thread it starts, say)
                # still holds this object, so it must not keep the call's arguments once the call has returned.
                call_context.args, call_context.kwargs = (), {}
            if context is not None:
                context.close_context()

    def _execute_with_call_context(
            self, target: Any, method: DbApiMethod, target_driver_func: Callable, call_context: PluginCallContext) -> Any:
        # The target driver function is always called with the context's arguments, so a replacement reaches the
        # driver as written: an empty one fails there instead of running the caller's arguments.
        return self._execute_with_subscribed_plugins(
            method,
            lambda plugin, next_plugin_func: PluginManager._execute_plugin(
                plugin, target, method.method_name, next_plugin_func, call_context, target_driver_func),
            lambda: target_driver_func(*call_context.args, **call_context.kwargs),
            None)

    @staticmethod
    def _execute_plugin(
            plugin: Plugin,
            target: Any,
            method_name: str,
            next_plugin_func: Callable,
            call_context: PluginCallContext,
            target_driver_func: Callable) -> Any:
        # Each plugin gets the arguments as they are when its turn comes, so a replacement made before it is honoured.
        # A replacement lasts until the plugin that made it returns: a plugin before it that calls its execute_func
        # again starts from the arguments it saw, so nothing is replaced twice.
        args, kwargs = call_context.args, call_context.kwargs
        if isinstance(plugin, DefaultPlugin):
            # DefaultPlugin may run the driver call on a socket_timeout worker that starts only after this call has
            # timed out and every replacement has been undone, so the driver function gets these arguments bound now.
            next_plugin_func = partial(target_driver_func, *args, **kwargs)
        try:
            return plugin.execute(target, method_name, next_plugin_func, *args, **kwargs)
        finally:
            call_context.args, call_context.kwargs = args, kwargs

    def _execute_with_telemetry(self, plugin_name: str, func: Callable):
        context = self._telemetry_factory.open_telemetry_context(plugin_name, TelemetryTraceLevel.NESTED)
        try:
            return func()
        finally:
            if context is not None:
                context.close_context()

    def _execute_with_subscribed_plugins(
            self,
            method: DbApiMethod,
            plugin_func: Callable,
            target_driver_func: Callable,
            plugin_to_skip: Optional[Plugin] = None):
        pipeline_func_info: Optional[PluginChainCallableInfo] = self._function_cache[method.id]
        if pipeline_func_info is None:
            pipeline_func_info = self._make_pipeline(method.method_name)
            self._function_cache[method.id] = pipeline_func_info

        # Execute only if the method needs to use the pipeline, or a plugin is subscribed to it.
        if self.must_use_pipeline(method):
            return pipeline_func_info.func(plugin_func, target_driver_func, method.method_name, plugin_to_skip)

        result = target_driver_func()

        # DefaultPlugin.execute refreshes the cached in-transaction state after every method except
        # close; failover and read_write_splitting read it to decide whether a transaction is open.
        plugin_service = self._container.plugin_service
        if method != DbApiMethod.CONNECTION_CLOSE and plugin_service.current_connection is not None:
            plugin_service.update_in_transaction()

        return result

    def _subscribed_plugins(self, method_name: str) -> List[Plugin]:
        all_methods_marker = DbApiMethod.ALL.method_name
        return [
            plugin for plugin in self._plugins
            if all_methods_marker in plugin.subscribed_methods or method_name in plugin.subscribed_methods
        ]

    # Builds the plugin pipeline function chain. The pipeline is built in a way that allows plugins to perform logic
    # both before and after the target driver function call.
    def _make_pipeline(self, method_name: str) -> PluginChainCallableInfo:
        subscribed = self._subscribed_plugins(method_name)
        if not subscribed:
            raise AwsWrapperError(Messages.get("PluginManager.PipelineNone"))

        # DefaultPlugin subscribes to "*" and is appended to every plugin list, so counting it here would
        # pin is_subscribed to True for every method and make the bypass in _execute_with_subscribed_plugins
        # unreachable.
        is_subscribed = any(not isinstance(plugin, DefaultPlugin) for plugin in subscribed)

        # Build the pipeline starting at the end and working backwards
        pipeline_func = self._create_base_pipeline_func(subscribed[-1])
        for plugin in reversed(subscribed[:-1]):
            pipeline_func = self._extend_pipeline_func(plugin, pipeline_func)

        return PluginChainCallableInfo(pipeline_func, is_subscribed)

    def _create_base_pipeline_func(self, plugin: Plugin):
        # The plugin passed here will be the DefaultPlugin, which is the last plugin in the pipeline
        # The second arg to plugin_func is the next call in the pipeline. Here, it is the target driver function
        plugin_name = plugin.__class__.__name__
        return lambda plugin_func, target_driver_func, *_: self._execute_with_telemetry(
            plugin_name, lambda: plugin_func(plugin, target_driver_func))

    def _extend_pipeline_func(self, plugin: Plugin, pipeline_so_far: Callable):
        # Defines the call to a plugin that precedes the DefaultPlugin in the pipeline
        # The second arg to plugin_func effectively appends the tail end of the pipeline to the current plugin's call
        plugin_name = plugin.__class__.__name__
        return lambda plugin_func, target_driver_func, method_name, plugin_to_skip: (
            pipeline_so_far(plugin_func, target_driver_func, method_name, plugin_to_skip)
            if plugin_to_skip is not None and plugin_to_skip == plugin
            else self._execute_with_telemetry(
                plugin_name, lambda: plugin_func(plugin, lambda: pipeline_so_far(plugin_func, target_driver_func, method_name, plugin_to_skip)))
        )

    def connect(
            self,
            target_func: Callable,
            driver_dialect: DriverDialect,
            host_info: Optional[HostInfo],
            props: Properties,
            is_initial_connection: bool,
            plugin_to_skip: Optional[Plugin] = None) -> Connection:
        context = self._telemetry_factory.open_telemetry_context(DbApiMethod.CONNECT.method_name, TelemetryTraceLevel.NESTED)
        try:
            return self._execute_with_subscribed_plugins(
                DbApiMethod.CONNECT,
                lambda plugin, func: plugin.connect(
                    target_func, driver_dialect, host_info, props, is_initial_connection, func),
                # The final connect action will be handled by the ConnectionProvider, so this lambda will not be called.
                lambda: None,
                plugin_to_skip)
        finally:
            if context is not None:
                context.close_context()

    def force_connect(
            self,
            target_func: Callable,
            driver_dialect: DriverDialect,
            host_info: Optional[HostInfo],
            props: Properties,
            is_initial_connection: bool,
            plugin_to_skip: Optional[Plugin] = None) -> Connection:
        return self._execute_with_subscribed_plugins(
            DbApiMethod.FORCE_CONNECT,
            lambda plugin, func: plugin.force_connect(
                target_func, driver_dialect, host_info, props, is_initial_connection, func),
            # The final connect action will be handled by the ConnectionProvider, so this lambda will not be called.
            lambda: None,
            plugin_to_skip)

    def notify_connection_changed(self, changes: Set[ConnectionEvent]) -> OldConnectionSuggestedAction:
        old_conn_suggestions: Set[OldConnectionSuggestedAction] = set()
        self._notify_subscribed_plugins(
            DbApiMethod.NOTIFY_CONNECTION_CHANGED.method_name,
            lambda plugin: self._notify_plugin_conn_changed(plugin, changes, old_conn_suggestions))

        if OldConnectionSuggestedAction.PRESERVE in old_conn_suggestions:
            return OldConnectionSuggestedAction.PRESERVE
        elif OldConnectionSuggestedAction.DISPOSE in old_conn_suggestions:
            return OldConnectionSuggestedAction.DISPOSE
        else:
            return OldConnectionSuggestedAction.NO_OPINION

    def _notify_subscribed_plugins(self, method_name: str, notify_plugin_func: Callable):
        for plugin in self._plugins:
            subscribed_methods = plugin.subscribed_methods
            is_subscribed = DbApiMethod.ALL.method_name in subscribed_methods or method_name in subscribed_methods
            if is_subscribed:
                notify_plugin_func(plugin)

    def _notify_plugin_conn_changed(
            self,
            plugin: Plugin,
            changes: Set[ConnectionEvent],
            old_conn_suggestions: Set[OldConnectionSuggestedAction]):
        suggestion = plugin.notify_connection_changed(changes)
        old_conn_suggestions.add(suggestion)

    def notify_host_list_changed(self, changes: Dict[str, Set[HostEvent]]):
        self._notify_subscribed_plugins(DbApiMethod.NOTIFY_HOST_LIST_CHANGED.method_name,
                                        lambda plugin: plugin.notify_host_list_changed(changes))

    def accepts_strategy(self, role: HostRole, strategy: str) -> bool:
        for plugin in self._plugins:
            plugin_subscribed_methods = plugin.subscribed_methods
            is_subscribed = \
                DbApiMethod.ALL.method_name in plugin_subscribed_methods \
                or DbApiMethod.GET_HOST_INFO_BY_STRATEGY.method_name in plugin_subscribed_methods
            if is_subscribed:
                if plugin.accepts_strategy(role, strategy):
                    return True

        return False

    def get_host_info_by_strategy(self, role: HostRole, strategy: str, host_list: Optional[List[HostInfo]] = None) -> Optional[HostInfo]:
        for plugin in self._plugins:
            plugin_subscribed_methods = plugin.subscribed_methods
            is_subscribed = \
                DbApiMethod.ALL.method_name in plugin_subscribed_methods \
                or DbApiMethod.GET_HOST_INFO_BY_STRATEGY.method_name in plugin_subscribed_methods

            if is_subscribed:
                try:
                    host: HostInfo = plugin.get_host_info_by_strategy(role, strategy, host_list)
                    if host is not None:
                        return host
                except UnsupportedOperationError:
                    # This plugin does not support the requested strategy, ignore exception and try the next plugin
                    pass
        return None

    def init_host_provider(self, props: Properties, host_list_provider_service: HostListProviderService):
        context = self._telemetry_factory.open_telemetry_context(DbApiMethod.INIT_HOST_PROVIDER.method_name, TelemetryTraceLevel.NESTED)
        try:
            return self._execute_with_subscribed_plugins(
                DbApiMethod.INIT_HOST_PROVIDER,
                lambda plugin, func: plugin.init_host_provider(props, host_list_provider_service, func),
                lambda: None,
                None)
        finally:
            if context is not None:
                context.close_context()

    def is_plugin_in_use(self, plugin_class: Type[Plugin]) -> bool:
        if not self._plugins:
            return False

        for plugin in self._plugins:
            if isinstance(plugin, plugin_class):
                return True

        return False

    # For testing purposes only.
    def _unwrap(self, unwrap_class: Type[UnwrapType]) -> Optional[UnwrapType]:
        if len(self._plugins) < 1:
            return None

        for plugin in self._plugins:
            if isinstance(plugin, unwrap_class):
                return plugin

        return None

    def release_resources(self):
        """
        Allows all connection plugins a chance to clean up any dangling resources
        or perform any last tasks before shutting down.
        """
        for plugin in self._plugins:
            if isinstance(plugin, CanReleaseResources):
                plugin.release_resources()
