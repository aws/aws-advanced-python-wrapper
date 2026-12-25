#  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License").
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable    law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

from __future__ import annotations

import logging
import pickle
import traceback
from datetime import datetime, timedelta

import pytest
import requests
from boto3 import Session

from aws_advanced_python_wrapper.aws_credentials_manager import \
    AwsCredentialsManager
from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.hostinfo import HostInfo
from aws_advanced_python_wrapper.okta_plugin import (
    OktaAuthPlugin, OktaCredentialsProviderFactory)
from aws_advanced_python_wrapper.utils import services_container
from aws_advanced_python_wrapper.utils.iam_utils import IamAuthUtils, TokenInfo
from aws_advanced_python_wrapper.utils.log import Logger
from aws_advanced_python_wrapper.utils.messages import Messages
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.utils.saml_utils import SamlUtils

_GENERATED_TOKEN = "generated_token"
_TEST_TOKEN = "test_token"
_DEFAULT_PG_PORT = 5432


def _cache_key(props, host="pg.testdb.us-east-2.rds.amazonaws.com", port=_DEFAULT_PG_PORT,
               region="us-east-2", user="postgresqlUser"):
    """The token cache key the plugin builds for a connection with these properties."""
    return IamAuthUtils.get_identity_cache_key(
        IamAuthUtils.CACHE_KEY_SCOPE_OKTA, OktaAuthPlugin.credentials_identity(props), user, host, port, region)


_DB_USER = "postgresqlUser"
_IDP_PASSWORD = "okta-password"
_SESSION_TOKEN = "okta-session-token"

_PG_HOST_INFO = HostInfo("pg.testdb.us-east-2.rds.amazonaws.com")


@pytest.fixture(autouse=True)
def clear_cache():
    from datetime import timedelta
    services_container.get_storage_service().register(TokenInfo, item_expiration_time=timedelta(minutes=30))
    services_container.get_storage_service().clear(TokenInfo)
    AwsCredentialsManager.release_resources()


@pytest.fixture
def mock_session(mocker):
    return mocker.MagicMock(spec=Session)


@pytest.fixture
def mock_client(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_connection(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_func(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_plugin_service(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_dialect(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_credentials_provider_factory(mocker):
    return mocker.MagicMock()


@pytest.fixture
def okta_props():
    props = Properties()
    WrapperProperties.IDP_ENDPOINT.set(props, "example.okta.com")
    WrapperProperties.APP_ID.set(props, "example-app-id")
    WrapperProperties.IDP_USERNAME.set(props, "okta-user")
    WrapperProperties.IDP_PASSWORD.set(props, _IDP_PASSWORD)
    return props


@pytest.fixture(autouse=True)
def mock_default_behavior(mock_session, mock_client, mock_func, mock_connection, mock_plugin_service, mock_dialect,
                          mock_credentials_provider_factory, mocker):
    mock_session.client.return_value = mock_client
    mock_client.generate_db_auth_token.return_value = _TEST_TOKEN
    mock_session.get_available_regions.return_value = ['us-east-1', 'us-east-2', 'us-west-1', 'us-west-2']
    mock_func.return_value = mock_connection
    mock_plugin_service.driver_dialect = mock_dialect
    mock_plugin_service.database_dialect = mock_dialect
    mock_dialect.default_port = _DEFAULT_PG_PORT
    mock_credentials_provider_factory.get_aws_credentials.return_value = {"AccessKeyId": "test-access-key",
                                                                          "SecretAccessKey": "test-secret-access",
                                                                          "SessionToken": "test-session-token"}

    mocker.patch('aws_advanced_python_wrapper.okta_plugin.AwsCredentialsManager.get_session', return_value=mock_session)
    yield


def test_pg_connect_valid_token_in_cache(mocker, mock_plugin_service, mock_session, mock_func, mock_client, mock_dialect):
    properties: Properties = Properties()
    WrapperProperties.PLUGINS.set(properties, "okta")
    WrapperProperties.DB_USER.set(properties, _DB_USER)
    initial_token = TokenInfo(_TEST_TOKEN, datetime.now() + timedelta(minutes=5))
    storage = services_container.get_storage_service()
    SamlUtils.check_idp_credentials_with_fallback(properties)
    storage.put(TokenInfo, _cache_key(properties), initial_token)

    target_plugin: OktaAuthPlugin = OktaAuthPlugin(mock_plugin_service, mock_session)
    key = "us-east-2:pg.testdb.us-east-2.rds.amazonaws.com:" + str(_DEFAULT_PG_PORT) + ":postgesqlUser"
    storage.put(TokenInfo, key, initial_token)

    target_plugin.connect(
        target_driver_func=mocker.MagicMock(),
        driver_dialect=mock_dialect,
        host_info=_PG_HOST_INFO,
        props=properties,
        is_initial_connection=False,
        connect_func=mock_func)

    mock_client.generate_db_auth_token.assert_not_called()

    actual_token = storage.get(TokenInfo, _cache_key(properties))
    assert _GENERATED_TOKEN != actual_token.token
    assert _TEST_TOKEN == actual_token.token
    assert actual_token.is_expired() is False


def test_expired_cached_token(mocker, mock_plugin_service, mock_session, mock_func, mock_client, mock_dialect, mock_credentials_provider_factory):
    test_props: Properties = Properties({"plugins": "okta", "user": "postgresqlUser", "idp_username": "user", "idp_password": "password"})
    WrapperProperties.DB_USER.set(test_props, _DB_USER)
    initial_token = TokenInfo(_TEST_TOKEN, datetime.now() - timedelta(minutes=5))
    services_container.get_storage_service().put(TokenInfo, _cache_key(test_props), initial_token)

    target_plugin: OktaAuthPlugin = OktaAuthPlugin(mock_plugin_service, mock_credentials_provider_factory)

    target_plugin.connect(
        target_driver_func=mocker.MagicMock(),
        driver_dialect=mock_dialect,
        host_info=_PG_HOST_INFO,
        props=test_props,
        is_initial_connection=False,
        connect_func=mock_func)

    mock_client.generate_db_auth_token.assert_called_with(
        DBHostname="pg.testdb.us-east-2.rds.amazonaws.com",
        Port=5432,
        DBUsername="postgresqlUser"
    )
    assert WrapperProperties.USER.get(test_props) == _DB_USER
    assert WrapperProperties.PASSWORD.get(test_props) == _TEST_TOKEN


def test_no_cached_token(mocker, mock_plugin_service, mock_session, mock_func, mock_client, mock_dialect, mock_credentials_provider_factory):
    test_props: Properties = Properties({"plugins": "okta", "user": "postgresqlUser", "idp_username": "user", "idp_password": "password"})
    WrapperProperties.DB_USER.set(test_props, _DB_USER)

    target_plugin: OktaAuthPlugin = OktaAuthPlugin(mock_plugin_service, mock_credentials_provider_factory)

    target_plugin.connect(
        target_driver_func=mocker.MagicMock(),
        driver_dialect=mock_dialect,
        host_info=_PG_HOST_INFO,
        props=test_props,
        is_initial_connection=False,
        connect_func=mock_func)

    mock_client.generate_db_auth_token.assert_called_with(
        DBHostname="pg.testdb.us-east-2.rds.amazonaws.com",
        Port=5432,
        DBUsername="postgresqlUser"
    )
    assert WrapperProperties.USER.get(test_props) == _DB_USER
    assert WrapperProperties.PASSWORD.get(test_props) == _TEST_TOKEN


def test_no_cached_token_raises_exception(mocker, mock_plugin_service, mock_session, mock_func, mock_client,
                                          mock_dialect, mock_credentials_provider_factory):
    test_props: Properties = Properties({"plugins": "okta", "user": "postgresqlUser", "idp_username": "user", "idp_password": "password"})
    WrapperProperties.DB_USER.set(test_props, _DB_USER)

    exception_message = "generic exception"
    mock_func.side_effect = Exception(exception_message)
    mock_plugin_service.is_network_exception.return_value = False

    target_plugin: OktaAuthPlugin = OktaAuthPlugin(mock_plugin_service, mock_credentials_provider_factory)

    with pytest.raises(Exception) as e_info:
        target_plugin.connect(
            target_driver_func=mocker.MagicMock(),
            driver_dialect=mock_dialect,
            host_info=_PG_HOST_INFO,
            props=test_props,
            is_initial_connection=False,
            connect_func=mock_func)

    mock_client.generate_db_auth_token.assert_called_with(
        DBHostname="pg.testdb.us-east-2.rds.amazonaws.com",
        Port=5432,
        DBUsername="postgresqlUser"
    )

    assert e_info.type == AwsWrapperError
    assert str(e_info.value) == Messages.get_formatted("OktaAuthPlugin.ConnectException", exception_message)


def test_connect_with_specified_iam_host_port_region(mocker,
                                                     mock_plugin_service,
                                                     mock_session,
                                                     mock_func,
                                                     mock_client,
                                                     mock_dialect,
                                                     mock_credentials_provider_factory):
    properties: Properties = Properties()
    WrapperProperties.PLUGINS.set(properties, "okta")
    WrapperProperties.DB_USER.set(properties, "specifiedUser")

    expected_host = "pg.testdb.us-west-2.rds.amazonaws.com"
    expected_port: str = "5555"
    expected_region = "us-west-2"
    WrapperProperties.IAM_HOST.set(properties, expected_host)
    WrapperProperties.IAM_DEFAULT_PORT.set(properties, expected_port)
    WrapperProperties.IAM_REGION.set(properties, expected_region)
    test_token_info = TokenInfo(_TEST_TOKEN, datetime.now() + timedelta(minutes=5))

    SamlUtils.check_idp_credentials_with_fallback(properties)
    key = _cache_key(properties, host=expected_host, port=int(expected_port),
                     region=expected_region, user="specifiedUser")
    services_container.get_storage_service().put(TokenInfo, key, test_token_info)

    mock_client.generate_db_auth_token.return_value = f"{_TEST_TOKEN}:{expected_region}"

    target_plugin: OktaAuthPlugin = OktaAuthPlugin(mock_plugin_service, mock_credentials_provider_factory)
    target_plugin.connect(
        target_driver_func=mocker.MagicMock(),
        driver_dialect=mock_dialect,
        host_info=HostInfo("foo.com"),
        props=properties,
        is_initial_connection=False,
        connect_func=mock_func)

    assert WrapperProperties.USER.get(properties) == "specifiedUser"
    mock_dialect.set_password.assert_called_with(properties, _TEST_TOKEN)


@pytest.mark.parametrize("cached", [True, False], ids=["cached", "fresh"])
def test_connect_debug_log_omits_token(
        cached, caplog, mocker, mock_plugin_service, mock_func, mock_client, mock_dialect, mock_credentials_provider_factory):
    mock_client.generate_db_auth_token.return_value = _GENERATED_TOKEN
    props: Properties = Properties({"plugins": "okta", "idp_username": "user", "idp_password": "password"})
    WrapperProperties.DB_USER.set(props, _DB_USER)
    if cached:
        services_container.get_storage_service().put(
            TokenInfo, _cache_key(props), TokenInfo(_TEST_TOKEN, datetime.now() + timedelta(minutes=5)))
    caplog.set_level(logging.DEBUG)
    debug = mocker.spy(Logger, "debug")

    OktaAuthPlugin(mock_plugin_service, mock_credentials_provider_factory).connect(
        target_driver_func=mocker.MagicMock(),
        driver_dialect=mock_dialect,
        host_info=_PG_HOST_INFO,
        props=props,
        is_initial_connection=False,
        connect_func=mock_func)

    assert ("Used cached authentication token" if cached else "Generated new authentication token") in caplog.text
    assert (_TEST_TOKEN if cached else _GENERATED_TOKEN) not in caplog.text
    assert "token = {}" not in caplog.text
    assert not [c for c in debug.call_args_list if any((_TEST_TOKEN if cached else _GENERATED_TOKEN) in str(a) for a in c.args)]


def test_session_token_request_error_omits_password(mocker, mock_plugin_service, okta_props):
    request = requests.Request(
        "POST", "https://example.okta.com/api/v1/authn", json={"password": _IDP_PASSWORD}).prepare()
    mocker.patch("requests.post", side_effect=requests.ConnectionError("Connection refused", request=request))
    factory = OktaCredentialsProviderFactory(mock_plugin_service, okta_props)

    with pytest.raises(AwsWrapperError) as e_info:
        factory.get_saml_assertion(okta_props)

    assert e_info.value.driver_error is None
    assert _IDP_PASSWORD.encode() not in pickle.dumps(e_info.value)


def test_saml_request_error_omits_session_token(caplog, mocker, mock_plugin_service, okta_props):
    session_response = mocker.MagicMock(status_code=200)
    session_response.json.return_value = {"sessionToken": _SESSION_TOKEN}
    mocker.patch("requests.post", return_value=session_response)
    error_text = ("HTTPSConnectionPool(host='example.okta.com', port=443): Max retries exceeded with url: "
                  f"/app/amazon_aws/example-app-id/sso/saml?onetimetoken={_SESSION_TOKEN}")
    mocker.patch("requests.get", side_effect=requests.ConnectionError(error_text))
    factory = OktaCredentialsProviderFactory(mock_plugin_service, okta_props)
    caplog.set_level(logging.DEBUG)

    with pytest.raises(AwsWrapperError) as e_info:
        factory.get_saml_assertion(okta_props)

    assert _SESSION_TOKEN not in str(e_info.value)
    assert _SESSION_TOKEN.encode() not in pickle.dumps(e_info.value)
    assert _SESSION_TOKEN not in caplog.text
    assert _SESSION_TOKEN not in "".join(traceback.format_exception(e_info.value))
