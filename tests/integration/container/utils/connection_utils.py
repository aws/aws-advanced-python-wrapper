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

from typing import TYPE_CHECKING, Any, Dict, Optional

from .database_engine import DatabaseEngine
from .database_engine_deployment import DatabaseEngineDeployment
from .driver_helper import DriverHelper
from .test_environment import TestEnvironment

if TYPE_CHECKING:
    from .test_driver import TestDriver


class ConnectionUtils:

    @property
    def user(self) -> str:
        return TestEnvironment.get_current().get_database_info().get_username()

    @property
    def admin_user(self) -> str:
        """The login that can create users and change server settings, with the test password: root on a Docker
        MySQL server, else the test user (on Aurora, the cluster's admin user)."""
        env = TestEnvironment.get_current()
        if env.get_engine() == DatabaseEngine.MYSQL and env.get_deployment() == DatabaseEngineDeployment.DOCKER:
            return "root"
        return self.user

    @property
    def iam_user(self) -> str:
        return TestEnvironment.get_current().get_info().get_iam_user_name()

    @property
    def password(self) -> str:
        return TestEnvironment.get_current().get_database_info().get_password()

    @property
    def dbname(self) -> str:
        return TestEnvironment.get_current().get_database_info().get_default_db_name()

    @property
    def port(self) -> int:
        return TestEnvironment.get_current().get_writer().get_port()

    @property
    def writer_host(self) -> str:
        return TestEnvironment.get_current().get_writer().get_host()

    @property
    def writer_cluster_host(self) -> str:
        return TestEnvironment.get_current().get_database_info().get_cluster_endpoint()

    @property
    def reader_cluster_host(self) -> str:
        return TestEnvironment.get_current().get_database_info().get_cluster_read_only_endpoint()

    def get_connect_params(
            self,
            host: Optional[str] = None,
            port: Optional[int] = None,
            user: Optional[str] = None,
            password: Optional[str] = None,
            dbname: Optional[str] = None,
            test_driver: Optional[TestDriver] = None,
            use_pure: bool = True) -> Dict[str, Any]:
        host = self.writer_host if host is None else host
        port = self.port if port is None else port
        user = self.user if user is None else user
        password = self.password if password is None else password
        dbname = self.dbname if dbname is None else dbname
        params = DriverHelper.get_connect_params(host, port, user, password, dbname, test_driver, use_pure)
        # Aurora's IAM authentication is implemented as a PAM auth provider in
        # PostgreSQL; its default pg_hba.conf contains `hostssl ... pam` and
        # `host ... reject`, so an IAM connection over plaintext is rejected
        # with "pg_hba.conf rejects connection ... no encryption". The setup
        # path (addAuroraAwsIamUser) creates the IAM user fine over the admin
        # connection, but the per-test psycopg connect call still needs ssl
        # explicitly. Only applies to PG (mysql uses different param keys).
        if user is not None and user == self.iam_user and "dbname" in params:
            params["sslmode"] = "require"
        if user == self.iam_user:
            # The iam plugin builds its own aiomysql TLS context; keep that path under test.
            params.pop("ssl", None)
        return params

    @property
    def proxy_port(self) -> int:
        return TestEnvironment.get_current().get_proxy_writer().get_port()

    @property
    def proxy_writer_host(self) -> str:
        return TestEnvironment.get_current().get_proxy_writer().get_host()

    @property
    def proxy_writer_cluster_host(self) -> str:
        return TestEnvironment.get_current().get_proxy_database_info().get_cluster_endpoint()

    @property
    def proxy_reader_cluster_host(self) -> str:
        return TestEnvironment.get_current().get_proxy_database_info().get_cluster_read_only_endpoint()

    def get_proxy_connect_params(
            self,
            host: Optional[str] = None,
            port: Optional[int] = None,
            user: Optional[str] = None,
            password: Optional[str] = None,
            dbname: Optional[str] = None) -> Dict[str, Any]:
        host = self.proxy_writer_host if host is None else host
        port = self.proxy_port if port is None else port
        user = self.user if user is None else user
        password = self.password if password is None else password
        dbname = self.dbname if dbname is None else dbname
        return DriverHelper.get_connect_params(host, port, user, password, dbname)
