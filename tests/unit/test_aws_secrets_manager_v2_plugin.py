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
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeoutError
from types import SimpleNamespace

import pytest
from boto3 import Session
from botocore.credentials import ReadOnlyCredentials
from botocore.exceptions import ClientError, ProfileNotFound, ReadTimeoutError

from aws_advanced_python_wrapper.aws_credentials_manager import \
    AwsCredentialsManager
from aws_advanced_python_wrapper.aws_secrets_manager_plugin import (
    AwsSecretsManagerPlugin, Secret, SecretCacheKey,
    get_secret_storage_service)
from aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin import (
    AwsSecretsManagerV2Plugin, AwsSecretsManagerV2PluginFactory,
    SecretRefresher)
from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.hostinfo import HostInfo
from aws_advanced_python_wrapper.plugin_service import PluginManager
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


def _session(mocker, access_key, client):
    session = mocker.MagicMock(spec=Session)
    session.get_credentials.return_value.get_frozen_credentials.return_value = ReadOnlyCredentials(
        access_key, _TEST_SECRET_KEY, None)
    session.client.return_value = client
    return session


@pytest.fixture
def mock_client(mocker):
    client = mocker.MagicMock()
    client.get_secret_value.return_value = _NEW_SECRET_STRING
    mocker.patch.object(AwsCredentialsManager, "get_session", return_value=_session(mocker, _TEST_ACCESS_KEY, client))
    return client


@pytest.fixture
def mock_plugin_service(mocker):
    plugin_service = mocker.MagicMock()
    plugin_service.is_network_exception.return_value = False
    plugin_service.is_login_exception.return_value = True
    return plugin_service


@pytest.fixture
def props():
    return Properties({"secrets_manager_region": _TEST_REGION, "secrets_manager_secret_id": _TEST_SECRET_ID})


def _cached_value(key=_SECRET_CACHE_KEY):
    return get_secret_storage_service().get(Secret, key).value


def _connect(mocker, plugin_service, props, connect_func=None):
    plugin = AwsSecretsManagerV2Plugin(plugin_service, props)
    plugin.connect(mocker.MagicMock(), mocker.MagicMock(), _TEST_HOST_INFO, props, True,
                   connect_func or mocker.MagicMock())


def test_plugin_is_registered_with_weight_after_v1():
    assert PluginManager.PLUGIN_FACTORIES["aws_secrets_manager_v2"] is AwsSecretsManagerV2PluginFactory
    assert PluginManager.PLUGIN_FACTORY_WEIGHTS[AwsSecretsManagerV2PluginFactory] == 810


def test_connect_with_fresh_secret_makes_no_call(mocker, mock_plugin_service, mock_client, props, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET)
    connect_func = mocker.MagicMock()

    _connect(mocker, mock_plugin_service, props, connect_func)

    mock_client.get_secret_value.assert_not_called()
    mock_plugin_service.get_telemetry_factory.return_value.create_counter.return_value.inc.assert_not_called()
    connect_func.assert_called_once()
    assert props["user"] == "cachedUser"
    assert props["password"] == "cachedPassword"


def test_connect_with_empty_cache_fetches_once(mocker, mock_plugin_service, mock_client, props, join_refresh_threads):
    _connect(mocker, mock_plugin_service, props)
    join_refresh_threads()

    mock_client.get_secret_value.assert_called_once()
    mock_plugin_service.get_telemetry_factory.return_value.create_counter.return_value.inc.assert_called_once()
    assert props["user"] == "newUser"
    assert props["password"] == "newPassword"
    assert _cached_value().password == "newPassword"
    assert SecretRefresher._pending == {}


def test_connect_with_stale_secret_connects_before_refresh_ends(
        mocker, mock_plugin_service, mock_client, props, put_secret, join_refresh_threads, wait_then_return):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)

    _connect(mocker, mock_plugin_service, props)

    assert props["user"] == "cachedUser"
    assert _cached_value().username == "cachedUser"
    release.set()
    join_refresh_threads()
    assert _cached_value().username == "newUser"
    mock_client.get_secret_value.assert_called_once()
    mock_plugin_service.get_telemetry_factory.return_value.create_counter.return_value.inc.assert_called_once()


def test_connect_with_stale_secret_logs_and_traces_stale_use(caplog, mocker, mock_plugin_service, mock_client, props, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    caplog.set_level(logging.DEBUG, logger="aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin")
    context = mock_plugin_service.get_telemetry_factory.return_value.open_telemetry_context.return_value

    _connect(mocker, mock_plugin_service, props)

    assert "Using the stale cached secret 'secretId'" in caplog.text
    context.set_attribute.assert_any_call("force_fetch", False)
    context.set_attribute.assert_any_call("used_stale_credentials", True)


def test_connect_with_secret_past_stale_limit_fetches_before_connecting(
        mocker, mock_plugin_service, mock_client, props, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=30 * 60)

    _connect(mocker, mock_plugin_service, props)

    assert props["user"] == "newUser"
    mock_client.get_secret_value.assert_called_once()


def test_stale_limit_applies_when_expiration_is_longer(mocker, mock_plugin_service, mock_client, props, put_secret):
    props["secrets_manager_expiration"] = "3600"
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=30 * 60)

    _connect(mocker, mock_plugin_service, props)

    assert props["user"] == "newUser"


def test_stale_limit_is_patchable(mocker, mock_plugin_service, mock_client, props, put_secret):
    mocker.patch("aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin.STALE_LIMIT_SEC", 60)
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=61)

    _connect(mocker, mock_plugin_service, props)

    assert props["user"] == "newUser"


def test_connect_with_stale_secret_when_secrets_manager_is_down_succeeds(
        caplog, mocker, mock_plugin_service, mock_client, props, put_secret, join_refresh_threads):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    mock_client.get_secret_value.side_effect = _GENERIC_CLIENT_ERROR
    caplog.set_level(logging.DEBUG, logger="aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin")

    _connect(mocker, mock_plugin_service, props)
    join_refresh_threads()

    assert props["user"] == "cachedUser"
    assert [r.levelno for r in caplog.records if "Fetching secret 'secretId'" in r.getMessage()] == [logging.WARNING]
    assert SecretRefresher._pending == {}


def test_stale_connect_after_failed_refresh_starts_another_refresh(
        mocker, mock_plugin_service, mock_client, props, put_secret, join_refresh_threads):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    mock_client.get_secret_value.side_effect = _GENERIC_CLIENT_ERROR

    _connect(mocker, mock_plugin_service, props)
    join_refresh_threads()
    _connect(mocker, mock_plugin_service, props)
    join_refresh_threads()

    assert mock_client.get_secret_value.call_count == 2


def test_connect_with_empty_cache_when_secrets_manager_is_down_fails(
        mocker, mock_plugin_service, mock_client, props, join_refresh_threads):
    mock_client.get_secret_value.side_effect = _GENERIC_CLIENT_ERROR
    connect_func = mocker.MagicMock()

    with pytest.raises(AwsWrapperError):
        _connect(mocker, mock_plugin_service, props, connect_func)
    join_refresh_threads()

    connect_func.assert_not_called()
    mock_client.get_secret_value.assert_called_once()
    assert get_secret_storage_service().size(Secret) == 0
    assert SecretRefresher._pending == {}


def test_connect_with_empty_cache_when_secrets_manager_times_out_fails(
        mocker, mock_plugin_service, mock_client, props):
    mock_client.get_secret_value.side_effect = ReadTimeoutError(endpoint_url=_TEST_ENDPOINT_URL)
    connect_func = mocker.MagicMock()

    with pytest.raises(AwsWrapperError) as exc_info:
        _connect(mocker, mock_plugin_service, props, connect_func)

    assert isinstance(exc_info.value.__cause__, ReadTimeoutError)
    connect_func.assert_not_called()


def test_login_failure_with_cached_secret_retries_with_refetched_secret(
        mocker, mock_plugin_service, mock_client, props, put_secret):
    put_secret(_SECRET_CACHE_KEY, SimpleNamespace(username="oldUser", password="oldPassword"))
    connect_func = mocker.MagicMock(side_effect=[Exception("login failed"), mocker.MagicMock()])
    context = mock_plugin_service.get_telemetry_factory.return_value.open_telemetry_context.return_value

    _connect(mocker, mock_plugin_service, props, connect_func)

    assert connect_func.call_count == 2
    assert props["user"] == "newUser"
    mock_client.get_secret_value.assert_called_once()
    context.set_attribute.assert_any_call("force_fetch", True)


def test_login_failure_with_just_fetched_secret_is_not_retried(mocker, mock_plugin_service, mock_client, props):
    login_error = Exception("login failed")
    connect_func = mocker.MagicMock(side_effect=login_error)

    with pytest.raises(AwsWrapperError) as exc_info:
        _connect(mocker, mock_plugin_service, props, connect_func)

    assert exc_info.value.__cause__ is login_error
    connect_func.assert_called_once()
    mock_client.get_secret_value.assert_called_once()


def test_login_failure_with_stale_secret_joins_background_refresh(mocker, mock_plugin_service, mock_client, props, put_secret, wait_then_return):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)
    wait = SecretRefresher.wait

    # Released any earlier, the background fetch could finish before the forced refetch joins it.
    def release_then_wait(future):
        release.set()
        return wait(future)
    mocker.patch.object(SecretRefresher, "wait", side_effect=release_then_wait)
    connect_func = mocker.MagicMock(side_effect=[Exception("login failed"), mocker.MagicMock()])

    _connect(mocker, mock_plugin_service, props, connect_func)

    assert props["user"] == "newUser"
    mock_client.get_secret_value.assert_called_once()


def test_force_connect_with_fresh_secret_makes_no_call(mocker, mock_plugin_service, mock_client, props, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET)
    force_connect_func = mocker.MagicMock()

    AwsSecretsManagerV2Plugin(mock_plugin_service, props).force_connect(
        mocker.MagicMock(), mocker.MagicMock(), _TEST_HOST_INFO, props, True, force_connect_func)

    force_connect_func.assert_called_once()
    mock_client.get_secret_value.assert_not_called()


def test_connect_with_invalid_secret_format_fails(mocker, mock_plugin_service, mock_client, props):
    mock_client.get_secret_value.return_value = {"SecretString": "not json"}
    connect_func = mocker.MagicMock()

    with pytest.raises(AwsWrapperError):
        _connect(mocker, mock_plugin_service, props, connect_func)

    connect_func.assert_not_called()


@pytest.mark.parametrize("missing", ["secrets_manager_secret_id", "secrets_manager_region"])
def test_missing_required_parameter_fails(mock_plugin_service, props, missing):
    del props[missing]

    with pytest.raises(AwsWrapperError):
        AwsSecretsManagerV2Plugin(mock_plugin_service, props)


@pytest.mark.parametrize("arn, region", [
    ("arn:aws:secretsmanager:us-east-2:123456789012:secret:foo", "us-east-2"),
    ("arn:aws:secretsmanager:us-west-1:123456789012:secret:boo", "us-west-1"),
    ("arn:aws:secretsmanager:us-east-2:123456789012:secret:rds!cluster-bar-foo", "us-east-2"),
])
def test_region_comes_from_secret_arn(mock_plugin_service, arn, region):
    plugin = AwsSecretsManagerV2Plugin(mock_plugin_service, Properties({"secrets_manager_secret_id": arn}))

    assert plugin._secret_key[1] == region


def test_expiration_defaults_to_870_seconds(mock_plugin_service, props):
    assert AwsSecretsManagerV2Plugin(mock_plugin_service, props)._expiration_sec == 870


@pytest.mark.parametrize("configured", ["0", "10", "299"])
def test_expiration_below_minimum_becomes_minimum_with_warning(caplog, mock_plugin_service, props, configured):
    props["secrets_manager_expiration"] = configured

    plugin = AwsSecretsManagerV2Plugin(mock_plugin_service, props)

    assert plugin._expiration_sec == 300
    assert f"The value '{configured}' for 'secrets_manager_expiration' is below the minimum of 300 seconds" \
        in caplog.text


@pytest.mark.parametrize("configured", ["300", "3600"])
def test_expiration_at_or_above_minimum_is_kept(mock_plugin_service, props, configured):
    props["secrets_manager_expiration"] = configured

    assert AwsSecretsManagerV2Plugin(mock_plugin_service, props)._expiration_sec == int(configured)


def test_negative_expiration_fails(mock_plugin_service, props):
    props["secrets_manager_expiration"] = "-1"

    with pytest.raises(AwsWrapperError, match="secrets_manager_expiration"):
        AwsSecretsManagerV2Plugin(mock_plugin_service, props)


def test_concurrent_stale_connects_make_one_call(
        mocker, mock_plugin_service, mock_client, props, put_secret, join_refresh_threads, wait_then_return):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)
    users = []

    def connect():
        thread_props = Properties(props)
        _connect(mocker, mock_plugin_service, thread_props)
        users.append(thread_props["user"])

    threads = [threading.Thread(target=connect) for _ in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(_WAIT_SEC)
    release.set()
    join_refresh_threads()

    assert users == ["cachedUser"] * 10
    mock_client.get_secret_value.assert_called_once()


def test_concurrent_connects_on_empty_cache_make_one_call(
        mocker, mock_plugin_service, mock_client, props, wait_then_return):
    release = threading.Event()
    started = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING, started)
    users = []

    def connect():
        thread_props = Properties(props)
        _connect(mocker, mock_plugin_service, thread_props)
        users.append(thread_props["user"])

    threads = [threading.Thread(target=connect) for _ in range(10)]
    for thread in threads:
        thread.start()
    assert started.wait(_WAIT_SEC)
    release.set()
    for thread in threads:
        thread.join(_WAIT_SEC)

    assert users == ["newUser"] * 10
    mock_client.get_secret_value.assert_called_once()


def test_different_secret_key_names_use_separate_entries_and_refreshes(
        mocker, mock_plugin_service, mock_client, props, put_secret, join_refresh_threads, wait_then_return):
    app_key = _SECRET_CACHE_KEY._replace(username_key="app_user", password_key="app_password")
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    put_secret(app_key, SimpleNamespace(app_user="staleAppUser", app_password="staleAppPassword"), age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, {"SecretString": (
        '{"username":"newUser","password":"newPassword","app_user":"appUser","app_password":"appPassword"}')})
    app_props = Properties(props)
    app_props["secrets_manager_secret_username_key"] = "app_user"
    app_props["secrets_manager_secret_password_key"] = "app_password"

    _connect(mocker, mock_plugin_service, props)
    _connect(mocker, mock_plugin_service, app_props)
    pending_keys = set(SecretRefresher._pending)
    release.set()
    join_refresh_threads()

    assert pending_keys == {_SECRET_CACHE_KEY, app_key}
    assert mock_client.get_secret_value.call_count == 2
    assert _cached_value().username == "newUser"
    assert _cached_value(app_key).app_user == "appUser"


def test_registry_is_empty_after_background_refresh(mocker, mock_plugin_service, mock_client, props, put_secret, join_refresh_threads):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)

    _connect(mocker, mock_plugin_service, props)
    join_refresh_threads()

    assert SecretRefresher._pending == {}


def test_finished_fetch_leaves_newer_registry_entry(join_refresh_threads):
    release = threading.Event()
    first = SecretRefresher.refresh(_TEST_SECRET_ID, _SECRET_CACHE_KEY, lambda: release.wait(_WAIT_SEC))
    newer: Future = Future()
    SecretRefresher._pending[_SECRET_CACHE_KEY] = newer

    release.set()
    first.result(_WAIT_SEC)
    join_refresh_threads()

    assert SecretRefresher._pending == {_SECRET_CACHE_KEY: newer}


def test_connect_times_out_when_fetch_exceeds_wait_limit(mocker, mock_plugin_service, mock_client, props, wait_then_return):
    mocker.patch("aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin.FETCH_WAIT_SEC", 0.1)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)

    with pytest.raises(AwsWrapperError, match="Timed out after 0.1 seconds") as exc_info:
        _connect(mocker, mock_plugin_service, props)
    release.set()

    assert isinstance(exc_info.value.__cause__, FutureTimeoutError)


def test_secret_written_by_v1_is_stale_for_v2_after_v2_expiration(mocker, mock_plugin_service, mock_client, props, join_refresh_threads):
    AwsSecretsManagerPlugin(mock_plugin_service, props).connect(
        mocker.MagicMock(), mocker.MagicMock(), _TEST_HOST_INFO, Properties(props), True, mocker.MagicMock())
    get_secret_storage_service().get(Secret, _SECRET_CACHE_KEY).fetch_time_ns -= 900 * 1_000_000_000
    mock_client.get_secret_value.return_value = {"SecretString": '{"username":"rotatedUser","password":"p"}'}

    _connect(mocker, mock_plugin_service, props)
    join_refresh_threads()

    assert props["user"] == "newUser"
    assert _cached_value().username == "rotatedUser"
    assert mock_client.get_secret_value.call_count == 2


def test_secret_written_by_v2_is_used_by_v1(mocker, mock_plugin_service, mock_client, props):
    _connect(mocker, mock_plugin_service, Properties(props))
    v1_props = Properties(props)

    AwsSecretsManagerPlugin(mock_plugin_service, v1_props).connect(
        mocker.MagicMock(), mocker.MagicMock(), _TEST_HOST_INFO, v1_props, True, mocker.MagicMock())

    assert v1_props["user"] == "newUser"
    mock_client.get_secret_value.assert_called_once()


def test_refresh_runs_on_named_daemon_thread(mocker, mock_plugin_service, mock_client, props):
    threads = []

    def get_secret_value(**kwargs):
        threads.append(threading.current_thread())
        return _NEW_SECRET_STRING
    mock_client.get_secret_value.side_effect = get_secret_value

    _connect(mocker, mock_plugin_service, props)

    assert threads[0] is not threading.current_thread()
    assert threads[0].daemon is True
    assert threads[0].name == "aws-sm2-refresh"


def test_reset_after_fork_does_not_take_held_lock():
    old_lock = SecretRefresher._lock
    SecretRefresher._pending[_SECRET_CACHE_KEY] = Future()
    old_lock.acquire()
    try:
        reset = threading.Thread(target=SecretRefresher._reset_after_fork)
        reset.start()
        reset.join(_WAIT_SEC)

        assert reset.is_alive() is False
        assert SecretRefresher._pending == {}
        assert SecretRefresher._lock is not old_lock
        assert SecretRefresher._lock.locked() is False
    finally:
        old_lock.release()


def test_refresh_that_ends_after_release_resources_starts_no_services(
        mocker, mock_plugin_service, mock_client, props, put_secret, join_refresh_threads, wait_then_return):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)

    _connect(mocker, mock_plugin_service, props)
    services_container.release_resources()
    release.set()
    join_refresh_threads()

    assert "BatchingEventPublisher" not in [thread.name for thread in threading.enumerate()]


def test_stale_connect_logs_refresh_thread_that_fails_to_start(
        caplog, mocker, mock_plugin_service, mock_client, props, put_secret):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    caplog.set_level(logging.DEBUG, logger="aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin")
    thread_class = mocker.patch("aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin.Thread")
    thread_class.return_value.start.side_effect = RuntimeError("can't start new thread")

    _connect(mocker, mock_plugin_service, props)

    assert props["user"] == "cachedUser"
    assert "Could not start a thread to fetch secret 'secretId'" in caplog.text
    assert SecretRefresher._pending == {}


def test_secret_without_credential_keys_is_not_cached(mocker, mock_plugin_service, mock_client, props):
    mock_client.get_secret_value.return_value = {"SecretString": '{"user": "x", "pass": "y"}'}
    connect_func = mocker.MagicMock()

    with pytest.raises(AwsWrapperError, match="is not a JSON object with the keys 'username' and 'password'"):
        _connect(mocker, mock_plugin_service, props, connect_func)
    connect_func.assert_not_called()
    assert get_secret_storage_service().size(Secret) == 0

    mock_client.get_secret_value.return_value = _NEW_SECRET_STRING
    _connect(mocker, mock_plugin_service, props, connect_func)

    connect_func.assert_called_once()
    assert props["user"] == "newUser"
    assert mock_client.get_secret_value.call_count == 2


def test_stale_secret_is_kept_when_refresh_gets_secret_without_keys(
        mocker, mock_plugin_service, mock_client, props, put_secret, join_refresh_threads):
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    mock_client.get_secret_value.return_value = {"SecretString": '{"user": "x", "pass": "y"}'}

    _connect(mocker, mock_plugin_service, props)
    join_refresh_threads()
    second_props = Properties(props)
    _connect(mocker, mock_plugin_service, second_props)
    join_refresh_threads()

    assert second_props["user"] == "cachedUser"
    assert _cached_value().username == "cachedUser"
    assert mock_client.get_secret_value.call_count == 2


@pytest.mark.parametrize("response", [
    {"SecretString": "null"}, {"SecretString": "[]"}, {"SecretString": "0"}, {"SecretString": '"text"'},
    {"SecretString": ""}, {"SecretBinary": b"binary"}])
def test_non_object_secret_fails_without_connecting(
        mocker, mock_plugin_service, mock_client, props, response):
    mock_client.get_secret_value.return_value = response
    connect_func = mocker.MagicMock()

    with pytest.raises(AwsWrapperError, match="is not a JSON object with the keys 'username' and 'password'"):
        _connect(mocker, mock_plugin_service, props, connect_func)

    connect_func.assert_not_called()
    assert get_secret_storage_service().size(Secret) == 0


def test_credential_error_fails_without_calling_secrets_manager(mocker, mock_plugin_service, mock_client, props):
    mocker.patch.object(AwsCredentialsManager, "get_session", side_effect=ProfileNotFound(profile="missing"))
    connect_func = mocker.MagicMock()

    with pytest.raises(AwsWrapperError) as exc_info:
        _connect(mocker, mock_plugin_service, props, connect_func)

    assert isinstance(exc_info.value.__cause__, ProfileNotFound)
    mock_client.get_secret_value.assert_not_called()
    connect_func.assert_not_called()


@pytest.mark.parametrize("key_property", ["secrets_manager_secret_username_key", "secrets_manager_secret_password_key"])
def test_empty_secret_key_property_fails_before_any_call(mocker, mock_plugin_service, mock_client, props, key_property):
    props[key_property] = ""
    connect_func = mocker.MagicMock()

    with pytest.raises(AwsWrapperError, match=f"'{key_property}' must not be an empty string"):
        _connect(mocker, mock_plugin_service, props, connect_func)

    mock_client.get_secret_value.assert_not_called()
    connect_func.assert_not_called()


def test_different_identities_use_separate_refreshes(
        mocker, mock_plugin_service, mock_client, props, put_secret, join_refresh_threads, wait_then_return):
    sessions = {"first": _session(mocker, _TEST_ACCESS_KEY, mock_client),
                "second": _session(mocker, _SECOND_ACCESS_KEY, mock_client)}
    mocker.patch.object(AwsCredentialsManager, "get_session", side_effect=lambda host_info, p, region: sessions[p["aws_profile"]])
    second_key = _SECRET_CACHE_KEY._replace(
        identity=IamAuthUtils.get_credentials_identity(_SECOND_ACCESS_KEY, _TEST_SECRET_KEY, None))
    put_secret(_SECRET_CACHE_KEY, _CACHED_SECRET, age_sec=900)
    put_secret(second_key, _CACHED_SECRET, age_sec=900)
    release = threading.Event()
    mock_client.get_secret_value.side_effect = wait_then_return(release, _NEW_SECRET_STRING)
    first_props = Properties(props, aws_profile="first")
    second_props = Properties(props, aws_profile="second")

    _connect(mocker, mock_plugin_service, first_props)
    _connect(mocker, mock_plugin_service, second_props)
    pending_keys = set(SecretRefresher._pending)
    release.set()
    join_refresh_threads()

    assert pending_keys == {_SECRET_CACHE_KEY, second_key}
    assert mock_client.get_secret_value.call_count == 2


def test_refresh_that_raises_base_exception_finishes_its_future(join_refresh_threads):
    def fetch():
        raise SystemExit()

    future = SecretRefresher.refresh(_TEST_SECRET_ID, _SECRET_CACHE_KEY, fetch)
    join_refresh_threads()

    assert isinstance(future.exception(_WAIT_SEC), SystemExit)
    assert SecretRefresher._pending == {}
