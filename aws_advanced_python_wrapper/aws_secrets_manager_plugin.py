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

import logging
import threading
from datetime import timedelta
from json import JSONDecodeError, loads
from re import search
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Callable, Optional, Set, Tuple

from botocore.exceptions import ClientError, EndpointConnectionError

from aws_advanced_python_wrapper.aws_credentials_manager import \
    AwsCredentialsManager
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.iam_utils import IamAuthUtils

if TYPE_CHECKING:
    from boto3 import Session
    from aws_advanced_python_wrapper.driver_dialect import DriverDialect
    from aws_advanced_python_wrapper.hostinfo import HostInfo
    from aws_advanced_python_wrapper.pep249 import Connection
    from aws_advanced_python_wrapper.plugin_service import PluginService

from aws_advanced_python_wrapper.errors import AwsConnectError, AwsWrapperError
from aws_advanced_python_wrapper.pep249_methods import DbApiMethod
from aws_advanced_python_wrapper.plugin import Plugin, PluginFactory
from aws_advanced_python_wrapper.utils.log import Logger
from aws_advanced_python_wrapper.utils.messages import Messages
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.utils.region_utils import RegionUtils
from aws_advanced_python_wrapper.utils.telemetry.telemetry import \
    TelemetryTraceLevel

logger = Logger(__name__)
_secret_fetch = threading.local()


def _outside_secret_fetch(record: logging.LogRecord) -> bool:
    return not getattr(_secret_fetch, "active", False)


def _get_secret_value(client: Any, secret_id: str) -> Any:
    # botocore.parsers logs every response body at DEBUG, and this one holds the secret.
    # The filter stays on the logger: addFilter skips a repeat, and removing it could race another thread's fetch.
    logging.getLogger("botocore.parsers").addFilter(_outside_secret_fetch)
    _secret_fetch.active = True
    try:
        return client.get_secret_value(SecretId=secret_id)
    finally:
        _secret_fetch.active = False


class Secret:
    """Wrapper type for secrets, used as StorageService type key."""

    def __init__(self, value: SimpleNamespace):
        self.value = value


class AwsSecretsManagerPlugin(Plugin):
    _SUBSCRIBED_METHODS: Set[str] = {DbApiMethod.CONNECT.method_name, DbApiMethod.FORCE_CONNECT.method_name}

    _SECRETS_ARN_PATTERN = r"^arn:aws:secretsmanager:(?P<region>[^:\n]*):[^:\n]*:([^:/\n]*[:/])?(.*)$"
    _ONE_YEAR_IN_SECONDS = 60 * 60 * 24 * 365

    _secret: Optional[SimpleNamespace] = None
    _secret_key: Tuple = ()

    @property
    def subscribed_methods(self) -> Set[str]:
        return self._SUBSCRIBED_METHODS

    def __init__(self, plugin_service: PluginService, props: Properties, session: Optional[Session] = None):
        self._plugin_service = plugin_service
        self._session = session
        self._storage_service = services_container.get_storage_service()
        self._storage_service.register(Secret, item_expiration_time=timedelta(minutes=30))

        secret_id = WrapperProperties.SECRETS_MANAGER_SECRET_ID.get(props)
        if not secret_id:
            raise AwsWrapperError(
                Messages.get_formatted("AwsSecretsManagerPlugin.MissingRequiredConfigParameter",
                                       WrapperProperties.SECRETS_MANAGER_SECRET_ID.name))

        self._region_utils = RegionUtils()
        region: str = self._get_rds_region(secret_id, props)

        secrets_endpoint = WrapperProperties.SECRETS_MANAGER_ENDPOINT.get(props)
        self._secret_key: Tuple = (secret_id, region, secrets_endpoint)

        telemetry_factory = self._plugin_service.get_telemetry_factory()
        self._fetch_credentials_counter = telemetry_factory.create_counter("secrets_manager.fetch_credentials.count")

    def connect(
            self,
            target_driver_func: Callable,
            driver_dialect: DriverDialect,
            host_info: HostInfo,
            props: Properties,
            is_initial_connection: bool,
            connect_func: Callable) -> Connection:
        return self._connect(host_info, props, connect_func)

    def force_connect(
            self,
            target_driver_func: Callable,
            driver_dialect: DriverDialect,
            host_info: HostInfo,
            props: Properties,
            is_initial_connection: bool,
            force_connect_func: Callable) -> Connection:
        return self._connect(host_info, props, force_connect_func)

    def _connect(self, host_info: HostInfo, props: Properties, connect_func: Callable) -> Connection:
        token_expiration_sec = WrapperProperties.SECRETS_MANAGER_EXPIRATION.get_int(props)
        # if value is less than 0, default to one year
        if token_expiration_sec < 0:
            token_expiration_sec = AwsSecretsManagerPlugin._ONE_YEAR_IN_SECONDS
        token_expiration_ns = token_expiration_sec * 1_000_000_000

        secret_fetched: bool = self._update_secret(host_info, props, token_expiration_ns)

        try:
            self._apply_secret_to_properties(props)
            return connect_func()

        except Exception as e:
            if self._plugin_service.is_network_exception(error=e):
                raise AwsConnectError(Messages.get_formatted("AwsSecretsManagerPlugin.ConnectException", e)) from e

            if not self._plugin_service.is_login_exception(error=e) or secret_fetched:
                raise AwsWrapperError(
                    Messages.get_formatted("AwsSecretsManagerPlugin.ConnectException", e), e) from e

            secret_fetched = self._update_secret(host_info, props, token_expiration_ns, force_refetch=True)

            if secret_fetched:
                try:
                    self._apply_secret_to_properties(props)
                    return connect_func()
                except Exception as unhandled_error:
                    raise AwsWrapperError(
                        Messages.get_formatted("AwsSecretsManagerPlugin.UnhandledException",
                                               unhandled_error), unhandled_error) from unhandled_error
            raise AwsWrapperError(Messages.get_formatted("AwsSecretsManagerPlugin.FailedLogin", e), e) from e

    def _update_secret(self, host_info: HostInfo, props: Properties, token_expiration_ns: int, force_refetch: bool = False) -> bool:
        """
        Called to update credentials from the cache, or from the AWS Secrets Manager service.
        :param token_expiration_ns: Expiration time in nanoseconds for secret stored in cache.
        :param force_refetch: Allows ignoring cached credentials and force fetches the latest credentials from the service.
        :return: `True`, if credentials were fetched from the service.
        """
        telemetry_factory = self._plugin_service.get_telemetry_factory()
        context = telemetry_factory.open_telemetry_context("fetch credentials", TelemetryTraceLevel.NESTED)
        if self._fetch_credentials_counter is not None:
            self._fetch_credentials_counter.inc()

        try:
            fetched: bool = False
            session = AwsCredentialsManager.get_session(host_info, props, self._secret_key[1])
            secret_key = self._secret_key + (
                IamAuthUtils.get_session_credentials_identity(session),
                WrapperProperties.SECRETS_MANAGER_SECRET_USERNAME_KEY.get(props),
                WrapperProperties.SECRETS_MANAGER_SECRET_PASSWORD_KEY.get(props))
            cached_secret = self._storage_service.get(Secret, secret_key)
            self._secret = cached_secret.value if cached_secret is not None else None
            endpoint = self._secret_key[2]
            if not self._secret or force_refetch:
                try:
                    self._secret = self._fetch_latest_credentials(host_info, session)
                    if self._secret:
                        self._storage_service.put(Secret, secret_key, Secret(self._secret), item_expiration_ns=token_expiration_ns)
                        fetched = True
                except (ClientError, AttributeError) as e:
                    logger.debug("AwsSecretsManagerPlugin.FailedToFetchDbCredentials", e)
                    raise AwsWrapperError(
                        Messages.get_formatted("AwsSecretsManagerPlugin.FailedToFetchDbCredentials", e), e) from e
                except JSONDecodeError as e:
                    logger.debug("AwsSecretsManagerPlugin.JsonDecodeError", e)
                    raise AwsWrapperError(
                        Messages.get_formatted("AwsSecretsManagerPlugin.JsonDecodeError", e), e) from e
                except EndpointConnectionError as e:
                    logger.debug("AwsSecretsManagerPlugin.EndpointOverrideInvalidConnection", endpoint)
                    raise AwsWrapperError(
                        Messages.get_formatted("AwsSecretsManagerPlugin.EndpointOverrideInvalidConnection", endpoint), e) from e
                except ValueError as e:
                    logger.debug("AwsSecretsManagerPlugin.EndpointOverrideMisconfigured", endpoint)
                    raise AwsWrapperError(
                        Messages.get_formatted("AwsSecretsManagerPlugin.EndpointOverrideMisconfigured", endpoint), e) from e

            return fetched
        except Exception as ex:
            if context is not None:
                context.set_success(False)
                context.set_exception(ex)
            raise ex
        finally:
            if context is not None:
                context.close_context()

    def _fetch_latest_credentials(self, host_info: HostInfo, session: Session):
        """
        Fetches the current credentials from AWS Secrets Manager service.

        :param session: the session whose credentials the cache key was built from, so the secret is
            fetched with the same identity the entry is keyed under.
        :return: a Secret object containing the credentials fetched from the AWS Secrets Manager service.
        """
        client = AwsCredentialsManager.get_client("secretsmanager", session, host_info.host, self._secret_key[1], self._secret_key[2])

        secret = _get_secret_value(client, self._secret_key[0])

        return loads(secret.get("SecretString"), object_hook=lambda d: SimpleNamespace(**d))

    def _apply_secret_to_properties(self, properties: Properties):
        """
        Updates credentials in provided properties. Other plugins in the plugin chain may change them if needed.
        Eventually, credentials will be used to open a new connection in :py:class:`DefaultConnectionPlugin`.
        """
        if self._secret:
            username_key = WrapperProperties.SECRETS_MANAGER_SECRET_USERNAME_KEY.get(properties)
            username_value = getattr(self._secret, str(username_key))
            WrapperProperties.USER.set(properties, username_value)

            password_key = WrapperProperties.SECRETS_MANAGER_SECRET_PASSWORD_KEY.get(properties)
            password_value = getattr(self._secret, str(password_key))
            WrapperProperties.PASSWORD.set(properties, password_value)

    def _get_rds_region(self, secret_id: str, props: Properties) -> str:
        region = self._region_utils.get_region(props, WrapperProperties.SECRETS_MANAGER_REGION.name)

        if region:
            return region

        match = search(self._SECRETS_ARN_PATTERN, secret_id)
        if match:
            region = match.group("region")

        if region:
            return region
        else:
            raise AwsWrapperError(
                Messages.get_formatted("AwsSecretsManagerPlugin.MissingRequiredConfigParameter",
                                       WrapperProperties.SECRETS_MANAGER_REGION.name))


class AwsSecretsManagerPluginFactory(PluginFactory):
    @staticmethod
    def get_instance(plugin_service: PluginService, props: Properties) -> Plugin:
        return AwsSecretsManagerPlugin(plugin_service, props)
