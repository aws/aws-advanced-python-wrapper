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

from aws_advanced_python_wrapper.stale_dns_plugin import StaleDnsPlugin
from aws_advanced_python_wrapper.utils.properties import Properties


def test_init_host_provider_stores_service_and_calls_init_func(mocker):
    plugin = StaleDnsPlugin(mocker.MagicMock())
    host_list_provider_service = mocker.MagicMock()
    init_host_provider_func = mocker.MagicMock()

    plugin.init_host_provider(Properties(), host_list_provider_service, init_host_provider_func)

    init_host_provider_func.assert_called_once()
    assert plugin._host_list_provider_service is host_list_provider_service
