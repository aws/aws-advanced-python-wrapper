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

import pickle
from unittest.mock import patch

import pytest
import requests

from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.federated_plugin import \
    AdfsCredentialsProviderFactory
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)

USERNAME = "someFederatedUsername@example.com"
PASSWORD = "somePassword"


@pytest.fixture
def mock_plugin_service(mocker):
    return mocker.MagicMock()


@pytest.fixture
def mock_request(mocker):
    return mocker.MagicMock()


def test_get_saml_assertion(mock_request, mock_plugin_service):
    properties = Properties()
    WrapperProperties.IDP_ENDPOINT.set(properties, "ec2amaz-ab3cdef.example.com")
    WrapperProperties.IDP_USERNAME.set(properties, USERNAME)
    WrapperProperties.IDP_PASSWORD.set(properties, PASSWORD)
    sign_in_page_html = "./tests/unit/resources/federated_auth/adfs-sign-in-page.html"
    adfs_saml_html = "./tests/unit/resources/federated_auth/adfs-saml.html"
    saml_assertion_txt = "./tests/unit/resources/federated_auth/saml-assertion.txt"

    with open(sign_in_page_html, 'r') as file:
        sign_in_page_body = file.read()
    with open(adfs_saml_html, 'r') as file:
        post_form_action_body = file.read()
    with open(saml_assertion_txt, 'r') as file:
        saml_assertion_expected = file.read()

        with patch('requests.get') as mock_request:
            mock_request.return_value.status_code = 200
            mock_request.return_value.text = sign_in_page_body
            with patch('requests.post') as mock_request:
                mock_request.return_value.status_code = 200
                mock_request.return_value.text = post_form_action_body

                plugin = AdfsCredentialsProviderFactory(mock_plugin_service, properties)
                saml_assertion = plugin.get_saml_assertion(properties)
                assert saml_assertion == saml_assertion_expected

                params = plugin._get_parameters_from_html_body(sign_in_page_body, properties)
                assert params["UserName"] == USERNAME
                assert params["Password"] == PASSWORD
                assert params["Kmsi"] == "true"
                assert params["AuthMethod"] == "FormsAuthentication"


def test_get_saml_assertion_connection_error_omits_password(mocker, mock_plugin_service):
    properties = Properties()
    WrapperProperties.IDP_ENDPOINT.set(properties, "ec2amaz-ab3cdef.example.com")
    WrapperProperties.IDP_USERNAME.set(properties, USERNAME)
    WrapperProperties.IDP_PASSWORD.set(properties, PASSWORD)
    with open("./tests/unit/resources/federated_auth/adfs-sign-in-page.html", 'r') as file:
        sign_in_page_body = file.read()
    mock_get = mocker.patch("requests.get")
    mock_get.return_value.status_code = 200
    mock_get.return_value.text = sign_in_page_body
    request = requests.Request("POST", "https://ec2amaz-ab3cdef.example.com", data={"Password": PASSWORD}).prepare()
    mocker.patch("requests.post", side_effect=requests.ConnectionError("Connection refused", request=request))
    factory = AdfsCredentialsProviderFactory(mock_plugin_service, properties)

    with pytest.raises(AwsWrapperError) as e_info:
        factory.get_saml_assertion(properties)

    assert e_info.value.driver_error is None
    assert PASSWORD.encode() not in pickle.dumps(e_info.value)
