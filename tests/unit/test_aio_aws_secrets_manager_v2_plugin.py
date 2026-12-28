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
import logging
import threading
from types import SimpleNamespace
from typing import Tuple
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from botocore.credentials import ReadOnlyCredentials
from botocore.exceptions import ClientError, ProfileNotFound, ReadTimeoutError

from aws_advanced_python_wrapper.aio.auth_plugins import (
    AsyncAwsSecretsManagerPlugin, AsyncAwsSecretsManagerV2Plugin)
from aws_advanced_python_wrapper.aio.plugin_factory import (
    PLUGIN_FACTORIES, PLUGIN_FACTORY_WEIGHTS)
from aws_advanced_python_wrapper.aws_credentials_manager import \
    AwsCredentialsManager
from aws_advanced_python_wrapper.aws_secrets_manager_plugin import (
    AwsSecretsManagerPlugin, Secret, SecretCacheKey,
    get_secret_storage_service)
from aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin import (
    AwsSecretsManagerV2Plugin, SecretRefresher)
from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.hostinfo import HostInfo
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.iam_utils import IamAuthUtils
from aws_advanced_python_wrapper.utils.properties import Properties

_TEST_REGION = "us-east-2"
_TEST_SECRET_ID = "secretId"
_TEST_ACCESS_KEY = "AKIATESTACCESSKEY"
_SECOND_ACCESS_KEY = "AKIASECONDACCESSKEY"
_TEST_SECRET_KEY = "test-secret-key"
_IDENTITY = IamAuthUtils.get_credentials_identity(_TEST_ACCESS_KEY, _TEST_SECRET_KEY, None)
_SECRET_CACHE_KEY = SecretCacheKey(_TEST_SECRET_ID, _TEST_REGION, None, _IDENTITY, "username", "password")
_TEST_HOST_INFO = HostInfo("test-domain", 5432)
_NEW_SECRET_STRING = {"SecretString": '{"username":"newUser","password":"newPassword"}'}
_CACHED_SECRET = SimpleNamespace(username="cachedUser", password="cachedPassword")
_WAIT_SEC = 5
_GENERIC_CLIENT_ERROR = ClientError({"Error": {"Code": "SomeServiceException", "Message": "Details"}}, "GetSecretValue")
_TEST_ENDPOINT_URL = "https://secretsmanager.us-east-2.amazonaws.com"


@pytest.fixture(autouse=True)
def release_credentials_and_join_refresh_threads(join_refresh_threads):
    AwsCredentialsManager.release_resources()
    yield
    join_refresh_threads()


def _session(access_key):
    session = MagicMock()
    session.get_credentials.return_value.get_frozen_credentials.return_value = ReadOnlyCredentials(
        access_key, _TEST_SECRET_KEY, None)
    return session


@pytest.fixture
def mock_client():
    client = MagicMock()
    client.get_secret_value.return_value = _NEW_SECRET_STRING
    with patch.object(AwsCredentialsManager, "get_session", return_value=_session(_TEST_ACCESS_KEY)), \
            patch.object(AwsCredentialsManager, "get_client", return_value=client):
        yield client


@pytest.fixture
def mock_plugin_service():
    service = MagicMock()
    service.is_network_exception.return_value = False
    service.is_login_exception.return_value = True
    return service


def _props() -> Properties:
    return Properties({"secrets_manager_region": _TEST_REGION, "secrets_manager_secret_id": _TEST_SECRET_ID})


def _cached_value(key: Tuple = _SECRET_CACHE_KEY):
    secret = get_secret_storage_service().get(Secret, key)
    assert secret is not None
    return secret.value


async def _opened() -> object:
    return "opened"


async def _connect(mock_plugin_service, props, connect_func=_opened, plugin=None):
    plugin = plugin or AsyncAwsSecretsManagerV2Plugin(mock_plugin_service, props)
    return await plugin.connect(
        target_driver_func=lambda: None,
        driver_dialect=MagicMock(),
        host_info=_TEST_HOST_INFO,
        props=props,
        is_initial_connection=True,
        connect_func=connect_func)


def test_plugin_is_registered_with_weight_after_v1():
    factory = PLUGIN_FACTORIES["aws_secrets_manager_v2"]

    assert isinstance(factory.get_instance(MagicMock(), _props()), AsyncAwsSecretsManagerV2Plugin)
    assert PLUGIN_FACTORY_WEIGHTS[type(factory)] == 810


def test_connect_with_fresh_secret_makes_no_call(mock_plugin_service, mock_client, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET)
    props = _props()
    connect_func = AsyncMock(return_value="opened")

    asyncio.run(_connect(mock_plugin_service, props, connect_func))

    mock_client.get_secret_value.assert_not_called()
    mock_plugin_service.get_telemetry_factory.return_value.create_counter.return_value.inc.assert_not_called()
    connect_func.assert_awaited_once()
    assert props["user"] == "cachedUser"
    assert props["password"] == "cachedPassword"


def test_connect_with_empty_cache_fetches_once(mock_plugin_service, mock_client):
    props = _props()

    asyncio.run(_connect(mock_plugin_service, props))

    mock_client.get_secret_value.assert_called_once()
    mock_plugin_service.get_telemetry_factory.return_value.create_counter.return_value.inc.assert_called_once()
    assert props["user"] == "newUser"
    assert props["password"] == "newPassword"
    assert _cached_value().password == "newPassword"
    assert SecretRefresher._pending == {}


def test_connect_with_stale_secret_connects_before_refresh_ends(
        mock_plugin_service, mock_client, put_secret, join_refresh_threads, wait_then_return):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)
    props = _props()

    asyncio.run(_connect(mock_plugin_service, props))

    assert props["user"] == "cachedUser"
    release.set()
    join_refresh_threads()
    assert _cached_value().username == "newUser"
    mock_client.get_secret_value.assert_called_once()


def test_connect_with_stale_secret_logs_and_traces_stale_use(caplog, mock_plugin_service, mock_client, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    caplog.set_level(logging.DEBUG, logger="aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin")
    context = mock_plugin_service.get_telemetry_factory.return_value.open_telemetry_context.return_value

    asyncio.run(_connect(mock_plugin_service, _props()))

    assert "Using the stale cached secret 'secretId'" in caplog.text
    context.set_attribute.assert_any_call("force_fetch", False)
    context.set_attribute.assert_any_call("used_stale_credentials", True)
    context.close_context.assert_called_once()


def test_connect_with_secret_past_stale_limit_fetches_before_connecting(mock_plugin_service, mock_client, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=30 * 60)
    props = _props()

    asyncio.run(_connect(mock_plugin_service, props))

    assert props["user"] == "newUser"


def test_stale_limit_applies_when_expiration_is_longer(mock_plugin_service, mock_client, put_secret):
    props = _props()
    props["secrets_manager_expiration"] = "3600"
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=30 * 60)

    asyncio.run(_connect(mock_plugin_service, props))

    assert props["user"] == "newUser"


def test_connect_with_stale_secret_when_secrets_manager_is_down_succeeds(
        caplog, mock_plugin_service, mock_client, put_secret, join_refresh_threads):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    mock_client.get_secret_value.side_effect = _GENERIC_CLIENT_ERROR
    caplog.set_level(logging.DEBUG, logger="aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin")
    props = _props()

    asyncio.run(_connect(mock_plugin_service, props))
    join_refresh_threads()

    assert props["user"] == "cachedUser"
    assert [r.levelno for r in caplog.records if "Fetching secret 'secretId'" in r.getMessage()] == [logging.WARNING]
    assert SecretRefresher._pending == {}


def test_stale_connect_after_failed_refresh_starts_another_refresh(mock_plugin_service, mock_client, put_secret, join_refresh_threads):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    mock_client.get_secret_value.side_effect = _GENERIC_CLIENT_ERROR
    props = _props()

    asyncio.run(_connect(mock_plugin_service, props))
    join_refresh_threads()
    asyncio.run(_connect(mock_plugin_service, props))
    join_refresh_threads()

    assert mock_client.get_secret_value.call_count == 2


def test_connect_with_empty_cache_when_secrets_manager_is_down_fails(mock_plugin_service, mock_client):
    mock_client.get_secret_value.side_effect = _GENERIC_CLIENT_ERROR
    connect_func = AsyncMock()

    with pytest.raises(AwsWrapperError):
        asyncio.run(_connect(mock_plugin_service, _props(), connect_func))

    connect_func.assert_not_called()
    mock_client.get_secret_value.assert_called_once()
    assert get_secret_storage_service().size(Secret) == 0
    assert SecretRefresher._pending == {}


def test_connect_with_empty_cache_when_secrets_manager_times_out_fails(mock_plugin_service, mock_client):
    mock_client.get_secret_value.side_effect = ReadTimeoutError(endpoint_url=_TEST_ENDPOINT_URL)
    connect_func = AsyncMock()

    with pytest.raises(AwsWrapperError) as exc_info:
        asyncio.run(_connect(mock_plugin_service, _props(), connect_func))

    assert isinstance(exc_info.value.__cause__, ReadTimeoutError)
    connect_func.assert_not_called()


def test_login_failure_with_cached_secret_retries_with_refetched_secret(mock_plugin_service, mock_client, put_secret):
    put_secret(_SECRET_CACHE_KEY, SimpleNamespace(username="oldUser", password="oldPassword"))
    connect_func = AsyncMock(side_effect=[Exception("login failed"), "opened"])
    context = mock_plugin_service.get_telemetry_factory.return_value.open_telemetry_context.return_value
    props = _props()

    asyncio.run(_connect(mock_plugin_service, props, connect_func))

    assert connect_func.await_count == 2
    assert props["user"] == "newUser"
    mock_client.get_secret_value.assert_called_once()
    context.set_attribute.assert_any_call("force_fetch", True)


def test_login_failure_with_just_fetched_secret_is_not_retried(mock_plugin_service, mock_client):
    login_error = Exception("login failed")
    connect_func = AsyncMock(side_effect=login_error)

    with pytest.raises(AwsWrapperError) as exc_info:
        asyncio.run(_connect(mock_plugin_service, _props(), connect_func))

    assert exc_info.value.__cause__ is login_error
    connect_func.assert_awaited_once()
    mock_client.get_secret_value.assert_called_once()


def test_login_failure_with_stale_secret_joins_background_refresh(mock_plugin_service, mock_client, put_secret, wait_then_return):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)
    wait_async = SecretRefresher.wait_async

    # Released any earlier, the background fetch could finish before the forced refetch joins it.
    async def release_then_wait(future):
        release.set()
        return await wait_async(future)
    connect_func = AsyncMock(side_effect=[Exception("login failed"), "opened"])
    props = _props()

    with patch.object(SecretRefresher, "wait_async", side_effect=release_then_wait):
        asyncio.run(_connect(mock_plugin_service, props, connect_func))

    assert props["user"] == "newUser"
    mock_client.get_secret_value.assert_called_once()


def test_force_connect_with_fresh_secret_makes_no_call(mock_plugin_service, mock_client, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET)
    props = _props()
    plugin = AsyncAwsSecretsManagerV2Plugin(mock_plugin_service, props)

    result = asyncio.run(plugin.force_connect(
        target_driver_func=lambda: None, driver_dialect=MagicMock(), host_info=_TEST_HOST_INFO,
        props=props, is_initial_connection=True, force_connect_func=_opened))

    assert result == "opened"
    mock_client.get_secret_value.assert_not_called()


def test_connect_with_invalid_secret_format_fails(mock_plugin_service, mock_client):
    mock_client.get_secret_value.return_value = {"SecretString": "not json"}

    with pytest.raises(AwsWrapperError):
        asyncio.run(_connect(mock_plugin_service, _props()))


def test_expiration_defaults_to_870_seconds(mock_plugin_service):
    assert AsyncAwsSecretsManagerV2Plugin(mock_plugin_service, _props())._expiration_sec == 870


def test_expiration_below_minimum_becomes_minimum_with_warning(caplog, mock_plugin_service):
    props = _props()
    props["secrets_manager_expiration"] = "10"

    plugin = AsyncAwsSecretsManagerV2Plugin(mock_plugin_service, props)

    assert plugin._expiration_sec == 300
    assert "The value '10' for 'secrets_manager_expiration' is below the minimum of 300 seconds" in caplog.text


def test_negative_expiration_fails(mock_plugin_service):
    props = _props()
    props["secrets_manager_expiration"] = "-1"

    with pytest.raises(AwsWrapperError, match="secrets_manager_expiration"):
        AsyncAwsSecretsManagerV2Plugin(mock_plugin_service, props)


def test_concurrent_stale_connects_make_one_call(
        mock_plugin_service, mock_client, put_secret, join_refresh_threads, wait_then_return):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)
    all_props = [_props() for _ in range(10)]

    async def burst():
        await asyncio.gather(*(_connect(mock_plugin_service, props) for props in all_props))

    asyncio.run(burst())
    release.set()
    join_refresh_threads()

    assert [props["user"] for props in all_props] == ["cachedUser"] * 10
    mock_client.get_secret_value.assert_called_once()


def test_concurrent_connects_on_empty_cache_make_one_call(mock_plugin_service, mock_client, wait_then_return):
    release = threading.Event()
    started = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING, started)
    all_props = [_props() for _ in range(10)]

    async def burst():
        connects = asyncio.gather(*(_connect(mock_plugin_service, props) for props in all_props))
        await asyncio.to_thread(started.wait, _WAIT_SEC)
        release.set()
        await connects

    asyncio.run(burst())

    assert [props["user"] for props in all_props] == ["newUser"] * 10
    mock_client.get_secret_value.assert_called_once()


def test_connects_on_two_event_loops_and_threads_make_one_call(mock_plugin_service, mock_client, wait_then_return):
    release = threading.Event()
    started = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING, started)
    users = []

    async def burst():
        all_props = [_props() for _ in range(10)]
        await asyncio.gather(*(_connect(mock_plugin_service, props) for props in all_props))
        users.extend(props["user"] for props in all_props)

    def sync_connect():
        props = _props()
        AwsSecretsManagerV2Plugin(mock_plugin_service, props).connect(
            MagicMock(), MagicMock(), _TEST_HOST_INFO, props, True, MagicMock())
        users.append(props["user"])

    threads = [threading.Thread(target=asyncio.run, args=(burst(),)) for _ in range(2)]
    threads += [threading.Thread(target=sync_connect) for _ in range(10)]
    for thread in threads:
        thread.start()
    assert started.wait(_WAIT_SEC)
    release.set()
    for thread in threads:
        thread.join(_WAIT_SEC)

    assert users == ["newUser"] * 30
    mock_client.get_secret_value.assert_called_once()


def test_timed_out_waiter_leaves_fetch_running(mock_plugin_service, mock_client, wait_then_return):
    release = threading.Event()
    started = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING, started)
    patient_props = _props()

    async def run():
        patient = asyncio.ensure_future(_connect(mock_plugin_service, patient_props))
        await asyncio.to_thread(started.wait, _WAIT_SEC)
        with patch("aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin.FETCH_WAIT_SEC", 0.05):
            with pytest.raises(AwsWrapperError, match="Timed out after 0.05 seconds") as exc_info:
                await _connect(mock_plugin_service, _props())
        release.set()
        await patient
        return exc_info.value

    error = asyncio.run(run())

    assert isinstance(error.__cause__, asyncio.TimeoutError)
    assert patient_props["user"] == "newUser"
    mock_client.get_secret_value.assert_called_once()


def test_cancelled_waiter_leaves_fetch_running(mock_plugin_service, mock_client, wait_then_return):
    release = threading.Event()
    started = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING, started)
    patient_props = _props()

    async def run():
        patient = asyncio.ensure_future(_connect(mock_plugin_service, patient_props))
        cancelled = asyncio.ensure_future(_connect(mock_plugin_service, _props()))
        await asyncio.to_thread(started.wait, _WAIT_SEC)
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        release.set()
        await patient

    asyncio.run(run())

    assert patient_props["user"] == "newUser"
    mock_client.get_secret_value.assert_called_once()
    context = mock_plugin_service.get_telemetry_factory.return_value.open_telemetry_context.return_value
    context.set_success.assert_called_once_with(False)


def test_fetch_does_not_block_event_loop(mock_plugin_service, mock_client, wait_then_return):
    release = threading.Event()
    started = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING, started)

    async def run():
        connect = asyncio.ensure_future(_connect(mock_plugin_service, _props()))
        await asyncio.to_thread(started.wait, _WAIT_SEC)
        await asyncio.sleep(0)
        assert connect.done() is False
        release.set()
        await connect

    asyncio.run(run())


def test_secret_written_by_sync_v1_is_stale_for_aio_v2_after_v2_expiration(mock_plugin_service, mock_client, join_refresh_threads):
    props = _props()
    AwsSecretsManagerPlugin(MagicMock(), props).connect(
        MagicMock(), MagicMock(), _TEST_HOST_INFO, Properties(props), True, MagicMock())
    get_secret_storage_service().get(Secret, _SECRET_CACHE_KEY).fetch_time_ns -= 900 * 1_000_000_000
    mock_client.get_secret_value.return_value = {"SecretString": '{"username":"rotatedUser","password":"p"}'}

    asyncio.run(_connect(mock_plugin_service, props))
    join_refresh_threads()

    assert props["user"] == "newUser"
    assert _cached_value().username == "rotatedUser"


def test_secret_written_by_aio_v2_is_used_by_aio_v1(mock_plugin_service, mock_client):
    asyncio.run(_connect(mock_plugin_service, _props()))
    v1_props = _props()

    asyncio.run(_connect(mock_plugin_service, v1_props, plugin=AsyncAwsSecretsManagerPlugin(mock_plugin_service, v1_props)))

    assert v1_props["user"] == "newUser"
    mock_client.get_secret_value.assert_called_once()


@pytest.mark.parametrize("missing", ["secrets_manager_secret_id", "secrets_manager_region"])
def test_missing_required_parameter_fails(mock_plugin_service, mock_client, missing):
    props = _props()
    del props[missing]

    with pytest.raises(AwsWrapperError):
        asyncio.run(_connect(mock_plugin_service, props))

    mock_client.get_secret_value.assert_not_called()


@pytest.mark.parametrize("arn, region", [
    ("arn:aws:secretsmanager:us-east-2:123456789012:secret:foo", "us-east-2"),
    ("arn:aws:secretsmanager:us-west-1:123456789012:secret:boo", "us-west-1"),
    ("arn:aws:secretsmanager:us-east-2:123456789012:secret:rds!cluster-bar-foo", "us-east-2"),
])
def test_region_comes_from_secret_arn(mock_plugin_service, mock_client, arn, region):
    props = Properties({"secrets_manager_secret_id": arn})
    plugin = AsyncAwsSecretsManagerV2Plugin(mock_plugin_service, props)

    assert plugin._secret_key_for(_TEST_HOST_INFO, props).region == region


def test_different_secret_key_names_use_separate_entries_and_refreshes(
        mock_plugin_service, mock_client, put_secret, join_refresh_threads, wait_then_return):
    app_key = _SECRET_CACHE_KEY._replace(username_key="app_user", password_key="app_password")
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    put_secret(app_key, SimpleNamespace(app_user="staleAppUser", app_password="staleAppPassword"), age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, {"SecretString": (
        '{"username":"newUser","password":"newPassword","app_user":"appUser","app_password":"appPassword"}')})
    props = _props()
    app_props = _props()
    app_props["secrets_manager_secret_username_key"] = "app_user"
    app_props["secrets_manager_secret_password_key"] = "app_password"

    asyncio.run(_connect(mock_plugin_service, props))
    asyncio.run(_connect(mock_plugin_service, app_props))
    pending_keys = set(SecretRefresher._pending)
    release.set()
    join_refresh_threads()

    assert pending_keys == {_SECRET_CACHE_KEY, app_key}
    assert mock_client.get_secret_value.call_count == 2
    assert _cached_value().username == "newUser"
    assert _cached_value(app_key).app_user == "appUser"


def test_refresh_that_ends_after_release_resources_starts_no_services(
        mock_plugin_service, mock_client, put_secret, join_refresh_threads, wait_then_return):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)

    asyncio.run(_connect(mock_plugin_service, _props()))
    services_container.release_resources()
    release.set()
    join_refresh_threads()

    assert "BatchingEventPublisher" not in [thread.name for thread in threading.enumerate()]


def test_stale_connect_logs_refresh_thread_that_fails_to_start(caplog, mock_plugin_service, mock_client, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    caplog.set_level(logging.DEBUG, logger="aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin")
    props = _props()

    with patch("aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin.Thread") as thread_class:
        thread_class.return_value.start.side_effect = RuntimeError("can't start new thread")
        asyncio.run(_connect(mock_plugin_service, props))

    assert props["user"] == "cachedUser"
    assert "Could not start a thread to fetch secret 'secretId'" in caplog.text
    assert SecretRefresher._pending == {}


def test_secret_without_credential_keys_is_not_cached(mock_plugin_service, mock_client):
    mock_client.get_secret_value.return_value = {"SecretString": '{"user": "x", "pass": "y"}'}
    connect_func = AsyncMock(return_value="opened")

    with pytest.raises(AwsWrapperError, match="is not a JSON object with the keys 'username' and 'password'"):
        asyncio.run(_connect(mock_plugin_service, _props(), connect_func))
    connect_func.assert_not_called()
    assert get_secret_storage_service().size(Secret) == 0

    mock_client.get_secret_value.return_value = _NEW_SECRET_STRING
    props = _props()
    asyncio.run(_connect(mock_plugin_service, props, connect_func))

    connect_func.assert_awaited_once()
    assert props["user"] == "newUser"
    assert mock_client.get_secret_value.call_count == 2


def test_stale_secret_is_kept_when_refresh_gets_secret_without_keys(
        mock_plugin_service, mock_client, put_secret, join_refresh_threads):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    mock_client.get_secret_value.return_value = {"SecretString": '{"user": "x", "pass": "y"}'}

    asyncio.run(_connect(mock_plugin_service, _props()))
    join_refresh_threads()
    second_props = _props()
    asyncio.run(_connect(mock_plugin_service, second_props))
    join_refresh_threads()

    assert second_props["user"] == "cachedUser"
    assert _cached_value().username == "cachedUser"
    assert mock_client.get_secret_value.call_count == 2


@pytest.mark.parametrize("response", [
    {"SecretString": "null"}, {"SecretString": "[]"}, {"SecretString": "0"}, {"SecretString": '"text"'},
    {"SecretString": ""}, {"SecretBinary": b"binary"}])
def test_non_object_secret_fails_without_connecting(mock_plugin_service, mock_client, response):
    mock_client.get_secret_value.return_value = response
    connect_func = AsyncMock()

    with pytest.raises(AwsWrapperError, match="is not a JSON object with the keys 'username' and 'password'"):
        asyncio.run(_connect(mock_plugin_service, _props(), connect_func))

    connect_func.assert_not_called()
    assert get_secret_storage_service().size(Secret) == 0


def test_credential_error_fails_without_calling_secrets_manager(mock_plugin_service, mock_client):
    connect_func = AsyncMock()

    with patch.object(AwsCredentialsManager, "get_session", side_effect=ProfileNotFound(profile="missing")):
        with pytest.raises(AwsWrapperError) as exc_info:
            asyncio.run(_connect(mock_plugin_service, _props(), connect_func))

    assert isinstance(exc_info.value.__cause__, ProfileNotFound)
    mock_client.get_secret_value.assert_not_called()
    connect_func.assert_not_called()


@pytest.mark.parametrize("key_property", ["secrets_manager_secret_username_key", "secrets_manager_secret_password_key"])
def test_empty_secret_key_property_fails_before_any_call(mock_plugin_service, mock_client, key_property):
    props = _props()
    props[key_property] = ""
    connect_func = AsyncMock()

    with pytest.raises(AwsWrapperError, match=f"'{key_property}' must not be an empty string"):
        asyncio.run(_connect(mock_plugin_service, props, connect_func))

    mock_client.get_secret_value.assert_not_called()
    connect_func.assert_not_called()


def test_different_identities_use_separate_refreshes(
        mock_plugin_service, mock_client, put_secret, join_refresh_threads, wait_then_return):
    sessions = {"first": _session(_TEST_ACCESS_KEY), "second": _session(_SECOND_ACCESS_KEY)}
    second_key = _SECRET_CACHE_KEY._replace(
        identity=IamAuthUtils.get_credentials_identity(_SECOND_ACCESS_KEY, _TEST_SECRET_KEY, None))
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    put_secret(second_key, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)
    first_props = Properties(_props(), aws_profile="first")
    second_props = Properties(_props(), aws_profile="second")

    with patch.object(AwsCredentialsManager, "get_session",
                      side_effect=lambda host_info, p, region: sessions[p["aws_profile"]]):
        asyncio.run(_connect(mock_plugin_service, first_props))
        asyncio.run(_connect(mock_plugin_service, second_props))
        pending_keys = set(SecretRefresher._pending)
        release.set()
        join_refresh_threads()

    assert pending_keys == {_SECRET_CACHE_KEY, second_key}
    assert mock_client.get_secret_value.call_count == 2
