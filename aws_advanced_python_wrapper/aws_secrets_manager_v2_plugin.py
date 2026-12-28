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

import asyncio
import os
import sys
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeoutError
from functools import partial
from threading import Lock, Thread
from types import SimpleNamespace
from typing import (TYPE_CHECKING, Any, Callable, ClassVar, Dict, Optional,
                    Tuple)

from botocore.exceptions import BotoCoreError

from aws_advanced_python_wrapper.aws_credentials_manager import \
    AwsCredentialsManager
from aws_advanced_python_wrapper.aws_secrets_manager_plugin import (
    CACHE_DISPOSAL_SEC, AwsSecretsManagerPlugin, Secret, SecretCacheKey,
    get_secret_storage_service)
from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.plugin import Plugin, PluginFactory
from aws_advanced_python_wrapper.utils.log import Logger
from aws_advanced_python_wrapper.utils.messages import Messages
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.utils.telemetry.telemetry import \
    TelemetryTraceLevel

if TYPE_CHECKING:
    from boto3 import Session

    from aws_advanced_python_wrapper.hostinfo import HostInfo
    from aws_advanced_python_wrapper.plugin_service import PluginService
    from aws_advanced_python_wrapper.utils.storage.storage_service import \
        StorageService
    from aws_advanced_python_wrapper.utils.telemetry.telemetry import \
        TelemetryContext

logger = Logger(__name__)

DEFAULT_EXPIRATION_SEC = 15 * 60 - 30
MIN_EXPIRATION_SEC = 5 * 60
# A cached secret this old counts as missing, as if the storage had already dropped it.
STALE_LIMIT_SEC = CACHE_DISPOSAL_SEC
FETCH_WAIT_SEC = 60


def get_expiration_sec(props: Properties) -> int:
    # The property's one-year default is the aws_secrets_manager default.
    if WrapperProperties.SECRETS_MANAGER_EXPIRATION.get(props, return_default=False) is None:
        return DEFAULT_EXPIRATION_SEC

    expiration_sec = WrapperProperties.SECRETS_MANAGER_EXPIRATION.get_int(props)
    if expiration_sec < 0:
        raise AwsWrapperError(Messages.get_formatted(
            "AwsSecretsManagerV2Plugin.NegativeExpiration",
            expiration_sec,
            WrapperProperties.SECRETS_MANAGER_EXPIRATION.name))
    if expiration_sec < MIN_EXPIRATION_SEC:
        logger.warning(
            "AwsSecretsManagerV2Plugin.ExpirationBelowMinimum",
            expiration_sec,
            WrapperProperties.SECRETS_MANAGER_EXPIRATION.name,
            MIN_EXPIRATION_SEC)
        return MIN_EXPIRATION_SEC
    return expiration_sec


def validate_secret_key_properties(props: Properties) -> None:
    """
    Rejects an empty secrets_manager_secret_username_key or secrets_manager_secret_password_key before any call.
    """
    for key_property in (WrapperProperties.SECRETS_MANAGER_SECRET_USERNAME_KEY,
                         WrapperProperties.SECRETS_MANAGER_SECRET_PASSWORD_KEY):
        if key_property.get(props) == "":
            raise AwsWrapperError(
                Messages.get_formatted("AwsSecretsManagerV2Plugin.EmptySecretKeyProperty", key_property.name))


def validate_secret_format(fields: Any, cache_key: SecretCacheKey) -> None:
    """
    Rejects a secret that is not a JSON object with both key names, so it is never cached.
    A refresh that gets one fails and leaves the cached secret in place.

    :param fields: the secret JSON as a dict, or any other value it parsed to.
    """
    if not isinstance(fields, dict) or cache_key.username_key not in fields or cache_key.password_key not in fields:
        raise AwsWrapperError(Messages.get_formatted(
            "AwsSecretsManagerV2Plugin.InvalidSecretFormat",
            cache_key.secret_id,
            cache_key.username_key,
            cache_key.password_key))


def is_past_stale_limit(secret: Secret) -> bool:
    return secret.is_older_than(STALE_LIMIT_SEC)


def refresh_if_expired(
        cached_secret: Secret,
        expiration_sec: int,
        cache_key: SecretCacheKey,
        fetch: Callable[[], Optional[SimpleNamespace]],
        context: Optional[TelemetryContext]) -> None:
    """
    Starts a background refresh when the cached secret is older than the expiration, so the caller can connect with it now.
    """
    if not cached_secret.is_older_than(expiration_sec):
        return
    logger.debug("AwsSecretsManagerV2Plugin.UsingStaleCredentials", cache_key.secret_id)
    if context is not None:
        context.set_attribute("used_stale_credentials", True)
    SecretRefresher.refresh(cache_key.secret_id, cache_key, fetch)


class SecretRefresher:
    """
    Runs at most one Secrets Manager fetch at a time for each secret cache key, for the sync and the aio plugin.
    A caller that asks for a key whose fetch is in flight gets that fetch's future instead of starting another one.
    """

    _pending: ClassVar[Dict[SecretCacheKey, Future]] = {}
    _lock: ClassVar[Lock] = Lock()

    @staticmethod
    def refresh(secret_id: str, cache_key: SecretCacheKey, fetch: Callable[[], Optional[SimpleNamespace]]) -> Future:
        """
        Starts the fetch on a daemon thread, unless a fetch for the key is already in flight.
        A failure is logged as well as set on the future, because a caller on the stale path does not wait for it.

        :return: the future of this fetch, or of the fetch already in flight.
        """
        with SecretRefresher._lock:
            future = SecretRefresher._pending.get(cache_key)
            # Future.set_result wakes the waiters before it runs _forget, so a finished future can still be here.
            if future is not None and not future.done():
                return future
            future = Future()
            SecretRefresher._pending[cache_key] = future

        future.add_done_callback(partial(SecretRefresher._forget, cache_key))
        thread = Thread(
            target=SecretRefresher._run, args=(future, secret_id, fetch), name="aws-sm2-refresh", daemon=True)
        try:
            thread.start()
        except RuntimeError as e:
            logger.debug("SecretRefresher.ThreadStartFailed", secret_id, e)
            future.set_exception(AwsWrapperError(
                Messages.get_formatted("SecretRefresher.ThreadStartFailed", secret_id, e), e))
        return future

    @staticmethod
    def wait(future: Future) -> Optional[SimpleNamespace]:
        try:
            return future.result(timeout=FETCH_WAIT_SEC)
        except FutureTimeoutError as e:
            raise AwsWrapperError(Messages.get_formatted("SecretRefresher.FetchTimeout", FETCH_WAIT_SEC), e) from e

    @staticmethod
    async def wait_async(future: Future) -> Optional[SimpleNamespace]:
        try:
            # Without shield, a waiter that times out or is cancelled would cancel the fetch for every other waiter.
            return await asyncio.wait_for(asyncio.shield(asyncio.wrap_future(future)), FETCH_WAIT_SEC)
        except asyncio.TimeoutError as e:
            raise AwsWrapperError(Messages.get_formatted("SecretRefresher.FetchTimeout", FETCH_WAIT_SEC), e) from e

    @staticmethod
    def _run(future: Future, secret_id: str, fetch: Callable[[], Optional[SimpleNamespace]]) -> None:
        if not future.set_running_or_notify_cancel():
            return
        try:
            future.set_result(fetch())
        # Not only Exception: a future that never finishes would make every later caller wait FETCH_WAIT_SEC and fail.
        except BaseException as e:
            logger.warning("SecretRefresher.FetchFailed", secret_id, e)
            future.set_exception(e)

    @staticmethod
    def _forget(cache_key: SecretCacheKey, future: Future) -> None:
        with SecretRefresher._lock:
            # A newer fetch may have replaced this one before its done callback ran.
            if SecretRefresher._pending.get(cache_key) is future:
                del SecretRefresher._pending[cache_key]

    @staticmethod
    def _reset_after_fork() -> None:
        # Another thread may hold the lock at fork time, and a fetch in flight never finishes in the child.
        SecretRefresher._pending = {}
        SecretRefresher._lock = Lock()


if sys.platform != "win32":
    os.register_at_fork(after_in_child=SecretRefresher._reset_after_fork)


class AwsSecretsManagerV2Plugin(AwsSecretsManagerPlugin):
    def _get_expiration_sec(self, props: Properties) -> int:
        return get_expiration_sec(props)

    def _update_secret(self, host_info: HostInfo, props: Properties, force_refetch: bool = False) -> bool:
        validate_secret_key_properties(props)
        telemetry_factory = self._plugin_service.get_telemetry_factory()
        context = telemetry_factory.open_telemetry_context("fetch credentials", TelemetryTraceLevel.NESTED)
        if context is not None:
            context.set_attribute("force_fetch", force_refetch)

        try:
            session, cache_key = self._get_session_and_cache_key(host_info, props)
            secret_id = cache_key.secret_id
            storage_service = get_secret_storage_service()
            cached_secret = storage_service.get(Secret, cache_key)
            fetch = partial(self._fetch_and_store_secret, host_info, session, storage_service, cache_key)
            if cached_secret is None or force_refetch or is_past_stale_limit(cached_secret):
                self._secret = SecretRefresher.wait(SecretRefresher.refresh(secret_id, cache_key, fetch))
                return bool(self._secret)

            self._secret = cached_secret.value
            refresh_if_expired(cached_secret, self._expiration_sec, cache_key, fetch, context)
            return False
        except Exception as ex:
            if context is not None:
                context.set_success(False)
                context.set_exception(ex)
            raise
        finally:
            if context is not None:
                context.close_context()

    def _get_session_and_cache_key(self, host_info: HostInfo, props: Properties) -> Tuple[Session, SecretCacheKey]:
        try:
            session = AwsCredentialsManager.get_session(host_info, props, self._secret_key[1])
            return session, self._get_secret_cache_key(session, props)
        except BotoCoreError as e:
            # For example an unknown aws_profile, or a credential provider that fails.
            raise AwsWrapperError(Messages.get("AwsSecretsManagerPlugin.FailedToFetchDbCredentials"), e) from e

    def _fetch_and_store_secret(
            self,
            host_info: HostInfo,
            session: Session,
            storage_service: StorageService,
            cache_key: SecretCacheKey) -> Optional[SimpleNamespace]:
        if self._fetch_credentials_counter is not None:
            self._fetch_credentials_counter.inc()
        try:
            return super()._fetch_and_store_secret(host_info, session, storage_service, cache_key)
        except BotoCoreError as e:
            # The aws_secrets_manager plugin lets botocore errors such as a read timeout through unwrapped.
            raise AwsWrapperError(Messages.get("AwsSecretsManagerPlugin.FailedToFetchDbCredentials"), e) from e

    def _parse_secret_string(self, secret_string: Any) -> Any:
        if not secret_string:
            # Like the async plugin, treat a binary or empty secret as one without the keys.
            return None
        return super()._parse_secret_string(secret_string)

    def _validate_secret(self, secret: Any, cache_key: SecretCacheKey) -> None:
        validate_secret_format(vars(secret) if isinstance(secret, SimpleNamespace) else secret, cache_key)


class AwsSecretsManagerV2PluginFactory(PluginFactory):
    @staticmethod
    def get_instance(plugin_service: PluginService, props: Properties) -> Plugin:
        return AwsSecretsManagerV2Plugin(plugin_service, props)
