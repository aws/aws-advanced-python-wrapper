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

import json
import threading
import time
from typing import TYPE_CHECKING, Any, Callable, Dict
from unittest.mock import patch
from uuid import uuid4

import boto3
import pytest
from botocore.client import BaseClient

from aws_advanced_python_wrapper import AwsWrapperConnection
from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.utils.properties import Properties
from .utils.conditions import enable_on_deployments
from .utils.database_engine import DatabaseEngine
from .utils.database_engine_deployment import DatabaseEngineDeployment
from .utils.driver_helper import DriverHelper
from .utils.retry_helper import retry_until
from .utils.test_environment import TestEnvironment
from .utils.test_timings import (SECRETS_MANAGER_READ_AFTER_WRITE_POLL_SEC,
                                 SECRETS_MANAGER_READ_AFTER_WRITE_TIMEOUT_SEC,
                                 SECRETS_MANAGER_V2_SHORT_EXPIRATION_SEC,
                                 SECRETS_MANAGER_V2_SLOW_FETCH_SEC,
                                 SECRETS_MANAGER_V2_STALE_WAIT_SEC)

if TYPE_CHECKING:
    from .utils.connection_utils import ConnectionUtils


class _GetSecretValueCalls:
    def __init__(self) -> None:
        self.count = 0
        self.delay_sec = 0.0


@pytest.fixture
def get_secret_value_calls(monkeypatch: pytest.MonkeyPatch) -> _GetSecretValueCalls:
    calls = _GetSecretValueCalls()
    make_api_call = BaseClient._make_api_call  # type: ignore[attr-defined]

    def counted(client: Any, operation_name: str, api_params: Dict[str, Any]) -> Any:
        if operation_name == "GetSecretValue":
            calls.count += 1
            time.sleep(calls.delay_sec)
        return make_api_call(client, operation_name, api_params)

    monkeypatch.setattr(BaseClient, "_make_api_call", counted)
    return calls


def _secret_password(secrets_client: Any, secret_name: str) -> str:
    return json.loads(secrets_client.get_secret_value(SecretId=secret_name)["SecretString"])["password"]


def _join_refresh_threads() -> None:
    for thread in threading.enumerate():
        if thread.name == "aws-sm2-refresh":
            thread.join(SECRETS_MANAGER_V2_SLOW_FETCH_SEC * 2)


def _run_ddl(target_driver_connect: Callable, conn_utils: ConnectionUtils, *statements: str) -> None:
    with AwsWrapperConnection.connect(target_driver_connect, **conn_utils.get_connect_params(), plugins="") as conn, \
            conn.cursor() as cursor:
        for statement in statements:
            cursor.execute(statement)
        conn.commit()


def _validate_connection(test_driver, conn_utils: ConnectionUtils, props: Properties) -> None:
    target_driver_connect = DriverHelper.get_connect_func(test_driver)
    with AwsWrapperConnection.connect(
            target_driver_connect,
            **conn_utils.get_connect_params(user="IncorrectUser", password="IncorrectPassword"),
            **props) as conn, conn.cursor() as cursor:
        cursor.execute("SELECT 1")
        assert len(cursor.fetchall()) == 1


@enable_on_deployments([DatabaseEngineDeployment.AURORA, DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER])
class TestAwsSecretsManagerV2:

    @pytest.fixture
    def props(self) -> Properties:
        return Properties({
            "plugins": "aws_secrets_manager_v2",
            "socket_timeout": 10,
            "connect_timeout": 10,
        })

    @pytest.fixture(scope="class")
    @classmethod
    def secrets_client(cls) -> Any:
        return boto3.client("secretsmanager", region_name=TestEnvironment.get_current().get_info().get_region())

    @pytest.fixture(scope="class")
    @classmethod
    def create_secret(cls, conn_utils, secrets_client):
        secret_name = f"TestSecret-{uuid4()}"
        response = secrets_client.create_secret(
            Name=secret_name,
            SecretString=json.dumps({"username": conn_utils.user, "password": conn_utils.password}))
        yield secret_name, response["ARN"]
        secrets_client.delete_secret(SecretId=secret_name, ForceDeleteWithoutRecovery=True)

    @pytest.fixture
    def rotating_user(self, test_driver, conn_utils, secrets_client):
        user = f"sm2_{uuid4().hex[:12]}"
        password = uuid4().hex
        target_driver_connect = DriverHelper.get_connect_func(test_driver)
        env = TestEnvironment.get_current()
        if env.get_engine() == DatabaseEngine.PG:
            statements = [f"CREATE USER {user} WITH PASSWORD '{password}'"]
        else:
            db = env.get_info().get_database_info().get_default_db_name()
            statements = [f"CREATE USER {user} IDENTIFIED BY '{password}'", f"GRANT ALL PRIVILEGES ON {db}.* TO {user}"]
        _run_ddl(target_driver_connect, conn_utils, *statements)
        secret_name = f"TestSecret-{uuid4()}"
        secrets_client.create_secret(Name=secret_name, SecretString=json.dumps({"username": user, "password": password}))
        yield user, secret_name
        secrets_client.delete_secret(SecretId=secret_name, ForceDeleteWithoutRecovery=True)
        _run_ddl(target_driver_connect, conn_utils, f"DROP USER IF EXISTS {user}")

    def test_connect_with_fetched_secret(self, test_driver, conn_utils, create_secret, props, get_secret_value_calls):
        secret_name, _ = create_secret
        props["secrets_manager_secret_id"] = secret_name
        props["secrets_manager_region"] = TestEnvironment.get_current().get_info().get_region()

        _validate_connection(test_driver, conn_utils, props)

        assert get_secret_value_calls.count == 1

    def test_second_connection_uses_cached_secret(
            self, test_driver, conn_utils, create_secret, props, get_secret_value_calls):
        secret_name, _ = create_secret
        props["secrets_manager_secret_id"] = secret_name
        props["secrets_manager_region"] = TestEnvironment.get_current().get_info().get_region()

        _validate_connection(test_driver, conn_utils, props)
        _validate_connection(test_driver, conn_utils, props)

        assert get_secret_value_calls.count == 1

    def test_connect_with_secret_arn(self, test_driver, conn_utils, create_secret, props):
        _, secret_arn = create_secret
        props["secrets_manager_secret_id"] = secret_arn

        _validate_connection(test_driver, conn_utils, props)

    def test_unknown_secret_fails(self, test_driver, conn_utils, props):
        props["secrets_manager_secret_id"] = f"TestSecret-missing-{uuid4()}"
        props["secrets_manager_region"] = TestEnvironment.get_current().get_info().get_region()

        with pytest.raises(AwsWrapperError):
            _validate_connection(test_driver, conn_utils, props)

    def test_rotated_secret_connects_after_one_fetch(
            self, test_driver, conn_utils, rotating_user, secrets_client, props, get_secret_value_calls):
        user, secret_name = rotating_user
        props["secrets_manager_secret_id"] = secret_name
        props["secrets_manager_region"] = TestEnvironment.get_current().get_info().get_region()
        _validate_connection(test_driver, conn_utils, props)

        new_password = uuid4().hex
        if TestEnvironment.get_current().get_engine() == DatabaseEngine.PG:
            alter_user = f"ALTER USER {user} WITH PASSWORD '{new_password}'"
        else:
            alter_user = f"ALTER USER {user} IDENTIFIED BY '{new_password}'"
        _run_ddl(DriverHelper.get_connect_func(test_driver), conn_utils, alter_user)
        secrets_client.put_secret_value(
            SecretId=secret_name, SecretString=json.dumps({"username": user, "password": new_password}))
        assert retry_until(
            lambda: _secret_password(secrets_client, secret_name) == new_password,
            SECRETS_MANAGER_READ_AFTER_WRITE_TIMEOUT_SEC, SECRETS_MANAGER_READ_AFTER_WRITE_POLL_SEC)
        get_secret_value_calls.count = 0

        _validate_connection(test_driver, conn_utils, props)

        assert get_secret_value_calls.count == 1

    def test_stale_secret_connects_without_waiting_for_refresh(
            self, test_driver, conn_utils, create_secret, props, get_secret_value_calls):
        secret_name, _ = create_secret
        props["secrets_manager_secret_id"] = secret_name
        props["secrets_manager_region"] = TestEnvironment.get_current().get_info().get_region()
        props["secrets_manager_expiration"] = SECRETS_MANAGER_V2_SHORT_EXPIRATION_SEC
        with patch("aws_advanced_python_wrapper.aws_secrets_manager_v2_plugin.MIN_EXPIRATION_SEC", 0):
            _validate_connection(test_driver, conn_utils, props)
            time.sleep(SECRETS_MANAGER_V2_STALE_WAIT_SEC)
            get_secret_value_calls.delay_sec = SECRETS_MANAGER_V2_SLOW_FETCH_SEC

            start = time.perf_counter()
            _validate_connection(test_driver, conn_utils, props)
            elapsed_sec = time.perf_counter() - start
            _join_refresh_threads()

        assert elapsed_sec < SECRETS_MANAGER_V2_SLOW_FETCH_SEC
        assert get_secret_value_calls.count == 2
