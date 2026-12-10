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

import ssl
from typing import Any, Callable, Dict, Optional

import aiomysql
import mysql.connector
import psycopg

from aws_advanced_python_wrapper.errors import UnsupportedOperationError
from aws_advanced_python_wrapper.utils.messages import Messages
from .test_driver import TestDriver
from .test_environment import TestEnvironment


class DriverHelper:

    @staticmethod
    def get_connect_func(test_driver: TestDriver) -> Callable:
        d: Optional[TestDriver] = test_driver
        if d is None:
            d = TestEnvironment.get_current().get_current_driver()

        if d is None:
            raise Exception(Messages.get("Testing.RequiredTestDriver"))

        if d == TestDriver.PG:
            return psycopg.Connection.connect
        if d == TestDriver.MYSQL:
            return mysql.connector.connect
        if d == TestDriver.PG_ASYNC:
            return psycopg.AsyncConnection.connect
        if d == TestDriver.MYSQL_ASYNC:
            return aiomysql.connect
        raise UnsupportedOperationError(
            Messages.get_formatted("Testing.FunctionNotImplementedForDriver", "get_connect_func", d.value))

    @staticmethod
    def get_connect_params(host, port, user, password, db, test_driver: Optional[TestDriver] = None,
                           use_pure: bool = True) -> Dict[str, Any]:
        d: Optional[TestDriver] = test_driver
        if d is None:
            d = TestEnvironment.get_current().get_current_driver()

        if d is None:
            raise Exception(Messages.get("Testing.RequiredTestDriver"))

        if d == TestDriver.PG:
            return {"host": host, "port": port, "dbname": db, "user": user, "password": password}
        if d == TestDriver.MYSQL:
            return {
                "host": host, "port": int(port), "database": db, "user": user, "password": password, "use_pure": use_pure}
        if d == TestDriver.PG_ASYNC:
            # psycopg AsyncConnection.connect takes the same kwargs as sync.
            return {"host": host, "port": port, "dbname": db, "user": user, "password": password}
        if d == TestDriver.MYSQL_ASYNC:
            # aiomysql uses 'db' (not 'database'); no use_pure equivalent.
            return {"host": host, "port": int(port), "db": db, "user": user, "password": password, "ssl": DriverHelper.get_aiomysql_ssl_context()}
        raise UnsupportedOperationError(
            Messages.get_formatted("Testing.FunctionNotImplementedForDriver", "get_connection_string", d.value))

    @staticmethod
    def get_aiomysql_ssl_context() -> ssl.SSLContext:
        # aiomysql uses TLS only when it gets a context, and Aurora MySQL 8.4 refuses unencrypted connections.
        # The test container has no RDS CA bundle, so encrypt without verifying, as mysql-connector does by default.
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        return context
