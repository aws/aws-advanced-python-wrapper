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

import socket
import threading

import psycopg
import pytest
from mysql.connector import MySQLConnection
from mysql.connector import cursor as mysql_cursor
from mysql.connector.cursor import MySQLCursor

from aws_advanced_python_wrapper.errors import (AwsWrapperError,
                                                QueryTimeoutError,
                                                UnsupportedOperationError)
from aws_advanced_python_wrapper.hostinfo import HostInfo
from aws_advanced_python_wrapper.mysql_driver_dialect import MySQLDriverDialect
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)


@pytest.fixture
def dialect():
    return MySQLDriverDialect(Properties())


@pytest.fixture
def mock_conn(mocker):
    return mocker.MagicMock(spec=MySQLConnection)


@pytest.fixture
def mock_invalid_conn(mocker):
    return mocker.MagicMock(spec=psycopg.Connection)


def test_is_closed(dialect, mock_conn, mock_invalid_conn):
    mock_conn.unread_result = False
    mock_conn.is_connected.return_value = False
    assert dialect.is_closed(mock_conn)

    mock_conn.is_connected.return_value = True
    assert not dialect.is_closed(mock_conn)

    with pytest.raises(AwsWrapperError):
        dialect.is_closed(mock_invalid_conn)


def test_is_closed_pings_on_calling_thread(dialect, mock_conn):
    # Regression for the env-4 SIGSEGV: the liveness ping must run on the CALLING
    # thread, never a worker/pool thread. mysql.connector connections are not safe
    # for concurrent use; offloading is_connected() (a ping == SSL I/O) to a pool
    # let an abandoned ping run concurrently with the caller's use of the same
    # connection -> two threads on one SSLSocket -> OpenSSL use-after-free.
    import threading

    mock_conn.unread_result = False
    caller_tid = threading.get_ident()
    seen = {}

    def record():
        seen["tid"] = threading.get_ident()
        return True

    mock_conn.is_connected.side_effect = record
    assert dialect.is_closed(mock_conn) is False  # is_connected True -> not closed
    assert seen["tid"] == caller_tid


def test_is_in_transaction(dialect, mock_conn, mock_invalid_conn):
    mock_conn.in_transaction = True
    assert dialect.is_in_transaction(mock_conn)

    with pytest.raises(AwsWrapperError):
        dialect.is_in_transaction(mock_invalid_conn)


def test_read_only(dialect, mock_conn):
    assert not dialect.is_read_only(mock_conn)

    dialect.set_read_only(mock_conn, True)
    assert dialect.is_read_only(mock_conn)

    dialect.set_read_only(mock_conn, False)
    assert not dialect.is_read_only(mock_conn)


def test_autocommit(dialect, mock_conn, mock_invalid_conn):
    mock_conn.autocommit = False
    assert not dialect.get_autocommit(mock_conn)

    dialect.set_autocommit(mock_conn, True)
    assert dialect.get_autocommit(mock_conn)

    dialect.set_autocommit(mock_conn, False)
    assert not dialect.get_autocommit(mock_conn)

    with pytest.raises(AwsWrapperError):
        dialect.get_autocommit(mock_invalid_conn)

    with pytest.raises(AwsWrapperError):
        dialect.set_autocommit(mock_invalid_conn, True)


def test_transfer_session_state(dialect, mocker, mock_conn):
    mock_conn.autocommit = False
    new_conn = mocker.MagicMock(spec=MySQLConnection)

    new_conn.autocommit = True
    dialect.transfer_session_state(mock_conn, new_conn)

    assert new_conn.autocommit is False


def test_get_connection_from_obj(dialect, mocker, mock_conn, mock_invalid_conn):
    assert dialect.get_connection_from_obj(mock_conn) == mock_conn

    mock_cursor = mocker.MagicMock(spec=MySQLCursor)
    mock_cursor._connection = mock_conn
    assert dialect.get_connection_from_obj(mock_cursor) == mock_conn

    assert dialect.get_connection_from_obj(mock_invalid_conn) is None


def test_prepare_connect_info(dialect):
    host_info = HostInfo("localhost", 3306)
    original_props = Properties({
        WrapperProperties.DATABASE.name: "default_db",
        WrapperProperties.CONNECT_TIMEOUT_SEC.name: "30",
        WrapperProperties.PLUGINS.name: "failover",
        "some_driver_prop": "45"
    })
    expected_props = Properties({
        "host": host_info.host,
        "port": str(host_info.port),
        "database": "default_db",
        "connect_timeout": "30",
        "some_driver_prop": "45"
    })

    result = dialect.prepare_connect_info(host_info, original_props)
    assert result == expected_props


def test_abort_connection_shuts_down_socket(dialect, mock_conn, mocker):
    # Pure-Python connector exposes the raw socket at conn._socket.sock. abort
    # must shut it down (SHUT_RDWR) -- the thread-safe interrupt -- WITHOUT
    # closing/freeing the connection (the owning thread does that).
    mock_conn._socket = mocker.MagicMock()
    dialect.abort_connection(mock_conn)
    mock_conn._socket.sock.shutdown.assert_called_once_with(socket.SHUT_RDWR)


def test_abort_connection_no_socket_is_noop(dialect, mock_conn):
    # C-extension connections expose no raw socket -> best-effort no-op, no raise.
    mock_conn._socket = None
    dialect.abort_connection(mock_conn)  # must not raise


def test_abort_connection_swallows_shutdown_oserror(dialect, mock_conn, mocker):
    mock_conn._socket = mocker.MagicMock()
    mock_conn._socket.sock.shutdown.side_effect = OSError("already shut down")
    dialect.abort_connection(mock_conn)  # must not raise


def test_abort_connection_rejects_non_mysql_connection(dialect, mock_invalid_conn):
    with pytest.raises(UnsupportedOperationError):
        dialect.abort_connection(mock_invalid_conn)


def test_metadata_key_lower_cases(dialect):
    assert dialect.metadata_key("Users") == "users"


def test_fold_identifier_keeps_case(dialect):
    assert dialect.fold_identifier("Users", quoted=False) == "Users"


def test_upsert_clause(dialect):
    assert dialect.upsert_clause(["id"], ["name"], ["updated_at = NOW()"]) == \
        "ON DUPLICATE KEY UPDATE name = VALUES(name), updated_at = NOW()"


def test_insert_returning_id(dialect, mocker):
    conn = mocker.MagicMock()
    cursor = conn.cursor.return_value
    cursor.lastrowid = 7
    assert dialect.insert_returning_id(conn, "INSERT INTO t (name) VALUES (%s)", ("a",)) == 7
    cursor.execute.assert_called_once_with("INSERT INTO t (name) VALUES (%s)", ("a",))


def test_analyzable_sql_bytes(dialect, mocker, mock_conn):
    mock_conn.python_charset = "utf8"
    cursor = mocker.MagicMock(spec=MySQLCursor)
    cursor._connection = mock_conn
    assert dialect.analyzable_sql(b"SELECT 1", cursor) == ("SELECT 1", "utf8")
    assert dialect.analyzable_sql("SELECT 'é'".encode("utf-8"), cursor) == (None, "utf8")
    assert dialect.analyzable_sql("SELECT 1", cursor) == ("SELECT 1", None)


def test_analyzable_sql_bytes_unknown_charset(dialect, mocker, mock_conn):
    mock_conn.python_charset = "swe7"
    cursor = mocker.MagicMock(spec=MySQLCursor)
    cursor._connection = mock_conn
    with pytest.raises(LookupError):
        dialect.analyzable_sql(b"SELECT 1", cursor)


def test_analyzable_sql_bytes_without_connection(dialect, mocker):
    assert dialect.analyzable_sql(b"SELECT 1", mocker.MagicMock()) == (None, None)


def test_binary_placeholder_prefix_none_on_prepared_cursors(mocker, dialect):
    prepared = {"MySQLCursorPrepared", "MySQLCursorPreparedDict", "CMySQLCursorPrepared", "CMySQLCursorPreparedDict"}

    def check(module, prefix):
        classes = [getattr(module, n) for n in dir(module) if n.startswith(prefix) and isinstance(getattr(module, n), type)]
        assert len(classes) > 2
        for cls in classes:
            expected = None if cls.__name__ in prepared else "_binary "
            assert dialect.binary_placeholder_prefix(mocker.MagicMock(spec=cls)) == expected

    check(mysql_cursor, "MySQLCursor")
    check(pytest.importorskip("mysql.connector.cursor_cext"), "CMySQLCursor")


def test_insert_returning_id_times_out_with_socket_timeout(mocker):
    dialect = MySQLDriverDialect(Properties({WrapperProperties.SOCKET_TIMEOUT_SEC.name: "0.05"}))
    event = threading.Event()
    # The abort ends the cursor call that waits, so no worker is left running.
    mocker.patch.object(dialect, "abort_connection", side_effect=lambda conn: event.set())
    conn = mocker.MagicMock()
    conn.cursor.return_value.execute.side_effect = lambda *args: event.wait(timeout=1) and None
    conn.cursor.return_value.lastrowid = 7
    with pytest.raises(QueryTimeoutError):
        dialect.insert_returning_id(conn, "INSERT INTO t (name) VALUES (%s)", ("a",))


@pytest.mark.parametrize("params, binds", [
    (None, False), ({}, False), ([], False), ((), False), ({"a": 1}, True), ([1], True)])
def test_binds_parameters_non_empty_dict_list_or_tuple(params, binds):
    assert MySQLDriverDialect.binds_parameters(params) is binds


def test_reencrypt_sql_members():
    assert MySQLDriverDialect.greater_than_operator == ">"
    assert MySQLDriverDialect.quote_identifier("users") == "`users`"
    assert MySQLDriverDialect.key_column_type_sql is None
