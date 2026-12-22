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
from time import perf_counter_ns
from types import SimpleNamespace
from typing import (TYPE_CHECKING, Any, Callable, NamedTuple, Optional, Set,
                    Tuple)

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
    from aws_advanced_python_wrapper.utils.storage.storage_service import \
        StorageService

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

CACHE_DISPOSAL_SEC = 30 * 60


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


class SecretCacheKey(NamedTuple):
    """The key of a cached secret. The sync and the async plugins build the same key, so they share entries."""
    secret_id: str
    region: Optional[str]
    endpoint: Optional[str]
    identity: str
    username_key: Optional[str]
    password_key: Optional[str]


class Secret:
    """Wrapper type for secrets, used as StorageService type key."""

    def __init__(self, value: SimpleNamespace):
        self.value = value
        self.fetch_time_ns = perf_counter_ns()

    def is_older_than(self, seconds: int) -> bool:
        return perf_counter_ns() - self.fetch_time_ns >= seconds * 1_000_000_000


def get_secret_storage_service() -> StorageService:
    """
    Returns the current storage service with the :py:class:`Secret` type registered.
    Look it up on each use: ``release_resources()`` replaces the storage service.
    """
    storage_service = services_container.get_storage_service()
    storage_service.register(Secret, item_expiration_time=timedelta(seconds=CACHE_DISPOSAL_SEC))
    return storage_service


def store_secret(
        storage_service: StorageService, cache_key: SecretCacheKey, value: SimpleNamespace, expiration_sec: int) -> None:
    """
    Stores a fetched secret in the storage service the caller read from, so a fetch that ends after
    ``release_resources()`` does not start a new services container.
    """
    # release_resources() unregisters every type, and put() rejects an unregistered one.
    storage_service.register(Secret, item_expiration_time=timedelta(seconds=CACHE_DISPOSAL_SEC))
    # Each reader applies its own expiration to fetch_time_ns, so a short-lived writer must not hide the entry from the others.
    item_expiration_sec = max(expiration_sec, CACHE_DISPOSAL_SEC)
    storage_service.put(Secret, cache_key, Secret(value), item_expiration_ns=item_expiration_sec * 1_000_000_000)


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

        secret_id = WrapperProperties.SECRETS_MANAGER_SECRET_ID.get(props)
        if not secret_id:
            raise AwsWrapperError(
                Messages.get_formatted("AwsSecretsManagerPlugin.MissingRequiredConfigParameter",
                                       WrapperProperties.SECRETS_MANAGER_SECRET_ID.name))

        self._region_utils = RegionUtils()
        region: str = self._get_rds_region(secret_id, props)

        secrets_endpoint = WrapperProperties.SECRETS_MANAGER_ENDPOINT.get(props)
        self._secret_key: Tuple = (secret_id, region, secrets_endpoint)
        self._expiration_sec = self._get_expiration_sec(props)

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
        secret_fetched: bool = self._update_secret(host_info, props)

        try:
            self._apply_secret_to_properties(props)
            return connect_func()

        except Exception as e:
            if self._plugin_service.is_network_exception(error=e):
                raise AwsConnectError(Messages.get_formatted("AwsSecretsManagerPlugin.ConnectException", e)) from e

            if not self._plugin_service.is_login_exception(error=e) or secret_fetched:
                raise AwsWrapperError(
                    Messages.get_formatted("AwsSecretsManagerPlugin.ConnectException", e), e) from e

            secret_fetched = self._update_secret(host_info, props, force_refetch=True)

            if secret_fetched:
                try:
                    self._apply_secret_to_properties(props)
                    return connect_func()
                except Exception as unhandled_error:
                    raise AwsWrapperError(
                        Messages.get_formatted("AwsSecretsManagerPlugin.UnhandledException",
                                               unhandled_error), unhandled_error) from unhandled_error
            raise AwsWrapperError(Messages.get_formatted("AwsSecretsManagerPlugin.FailedLogin", e), e) from e

    def _get_expiration_sec(self, props: Properties) -> int:
        expiration_sec = WrapperProperties.SECRETS_MANAGER_EXPIRATION.get_int(props)
        if expiration_sec < 0:
            return AwsSecretsManagerPlugin._ONE_YEAR_IN_SECONDS
        return expiration_sec

    def _update_secret(self, host_info: HostInfo, props: Properties, force_refetch: bool = False) -> bool:
        """
        Called to update credentials from the cache, or from the AWS Secrets Manager service.
        :param force_refetch: Allows ignoring cached credentials and force fetches the latest credentials from the service.
        :return: `True`, if credentials were fetched from the service.
        """
        telemetry_factory = self._plugin_service.get_telemetry_factory()
        context = telemetry_factory.open_telemetry_context("fetch credentials", TelemetryTraceLevel.NESTED)
        if self._fetch_credentials_counter is not None:
            self._fetch_credentials_counter.inc()

        try:
            session = AwsCredentialsManager.get_session(host_info, props, self._secret_key[1])
            cache_key = self._get_secret_cache_key(session, props)
            storage_service = get_secret_storage_service()
            cached_secret = storage_service.get(Secret, cache_key)
            if cached_secret is None or force_refetch or cached_secret.is_older_than(self._expiration_sec):
                self._secret = self._fetch_and_store_secret(host_info, session, storage_service, cache_key)
                return bool(self._secret)

            self._secret = cached_secret.value
            return False
        except Exception as ex:
            if context is not None:
                context.set_success(False)
                context.set_exception(ex)
            raise ex
        finally:
            if context is not None:
                context.close_context()

    def _get_secret_cache_key(self, session: Session, props: Properties) -> SecretCacheKey:
        secret_id, region, endpoint = self._secret_key
        return SecretCacheKey(
            secret_id, region, endpoint,
            IamAuthUtils.get_session_credentials_identity(session),
            WrapperProperties.SECRETS_MANAGER_SECRET_USERNAME_KEY.get(props),
            WrapperProperties.SECRETS_MANAGER_SECRET_PASSWORD_KEY.get(props))

    def _fetch_and_store_secret(
            self,
            host_info: HostInfo,
            session: Session,
            storage_service: StorageService,
            cache_key: SecretCacheKey) -> Optional[SimpleNamespace]:
        endpoint = self._secret_key[2]
        try:
            secret = self._fetch_latest_credentials(host_info, session)
        except (ClientError, AttributeError) as e:
            logger.debug("AwsSecretsManagerPlugin.FailedToFetchDbCredentials")
            raise AwsWrapperError(Messages.get("AwsSecretsManagerPlugin.FailedToFetchDbCredentials"), e) from e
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

        self._validate_secret(secret, cache_key)
        if secret:
            store_secret(storage_service, cache_key, secret, self._expiration_sec)
        return secret

    def _validate_secret(self, secret: Any, cache_key: SecretCacheKey) -> None:
        """
        Called with each parsed secret before it is stored. This plugin accepts any value.

        :param secret: the parsed secret.
        :param cache_key: the key the secret will be stored under.
        """

    def _fetch_latest_credentials(self, host_info: HostInfo, session: Session):
        """
        Fetches the current credentials from AWS Secrets Manager service.

        :param session: the session whose credentials the cache key was built from, so the secret is
            fetched with the same identity the entry is keyed under.
        :return: a Secret object containing the credentials fetched from the AWS Secrets Manager service.
        """
        client = AwsCredentialsManager.get_client("secretsmanager", session, host_info.host, self._secret_key[1], self._secret_key[2])

        secret = _get_secret_value(client, self._secret_key[0])

        return self._parse_secret_string(secret.get("SecretString"))

    def _parse_secret_string(self, secret_string: Any) -> Any:
        """
        Parses the SecretString of the fetched secret.

        :param secret_string: the SecretString, or None for a binary secret, for which ``loads`` raises a TypeError.
        :return: the parsed secret, with each JSON object as a SimpleNamespace.
        """
        return loads(secret_string, object_hook=lambda d: SimpleNamespace(**d))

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
