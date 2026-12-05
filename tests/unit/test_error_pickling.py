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

import inspect
import pickle

import pytest
from mysql.connector.errors import get_mysql_exception
from psycopg.errors import SerializationFailure
from psycopg.pq import DiagnosticField

import aws_advanced_python_wrapper
from aws_advanced_python_wrapper import errors

PACKAGE_ROOT_ERRORS = [
    cls for _, cls in inspect.getmembers(errors, inspect.isclass)
    if issubclass(cls, Exception) and cls.__module__ == "aws_advanced_python_wrapper"
]


@pytest.mark.parametrize("error_class", PACKAGE_ROOT_ERRORS)
def test_error_is_exported_from_package_root(error_class):
    assert getattr(aws_advanced_python_wrapper, error_class.__name__) is error_class
    assert error_class.__name__ in aws_advanced_python_wrapper.__all__


@pytest.mark.parametrize("error_class", PACKAGE_ROOT_ERRORS)
def test_error_round_trips_through_pickle(error_class):
    restored = pickle.loads(pickle.dumps(error_class("message")))

    assert type(restored) is error_class
    assert str(restored) == "message"


@pytest.mark.parametrize("error", [
    errors.DecryptionError("message", algorithm="AES-256-GCM", data_type="text"),
    errors.UnauthorizedMasterKeyError("message", operation="DECRYPT_DATA_KEY"),
    errors.MetadataError("message", table_name="key_storage", column_name="key_spec"),
], ids=lambda error: type(error).__name__)
def test_error_attributes_survive_pickle(error):
    restored = pickle.loads(pickle.dumps(error))

    assert vars(restored) == vars(error)


def test_wrapper_error_keeps_mysql_error_codes_through_pickle():
    driver_error = get_mysql_exception(1213, "Deadlock found", "40001")

    restored = pickle.loads(pickle.dumps(errors.AwsWrapperError("message", driver_error)))

    assert type(restored.driver_error) is type(driver_error)
    assert restored.driver_error.errno == 1213
    assert restored.driver_error.sqlstate == "40001"


def test_wrapper_error_keeps_pg_error_code_through_pickle():
    driver_error = SerializationFailure(
        "could not serialize access",
        info={DiagnosticField.SQLSTATE: b"40001", DiagnosticField.MESSAGE_PRIMARY: b"could not serialize access"})

    restored = pickle.loads(pickle.dumps(errors.AwsWrapperError("message", driver_error)))

    assert type(restored.driver_error) is SerializationFailure
    assert restored.driver_error.diag.sqlstate == "40001"
    assert restored.driver_error.diag.message_primary == "could not serialize access"
