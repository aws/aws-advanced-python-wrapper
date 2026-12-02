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

import logging
import threading
import time
from dataclasses import replace
from typing import Any, Callable, Dict, List, Optional, Tuple
from unittest.mock import MagicMock, create_autospec

import boto3
import psycopg
import pytest
from botocore.stub import Stubber
from mysql.connector import MySQLConnection
from mysql.connector.pooling import PooledMySQLConnection

from aws_advanced_python_wrapper.driver_dialect_codes import DriverDialectCodes
from aws_advanced_python_wrapper.driver_dialect_manager import \
    DriverDialectManager
from aws_advanced_python_wrapper.encryption import \
    key_management_utility as kmu_module
from aws_advanced_python_wrapper.encryption.config import EncryptionConfig
from aws_advanced_python_wrapper.encryption.encryption_service import \
    EncryptionService
from aws_advanced_python_wrapper.encryption.key_management_utility import \
    KeyManagementUtility
from aws_advanced_python_wrapper.encryption.key_manager import (
    GeneratedDataKey, KeyManager)
from aws_advanced_python_wrapper.encryption.metadata_manager import \
    MetadataManager
from aws_advanced_python_wrapper.encryption.models import (
    ColumnEncryptionConfig, KeyMetadata, KeyOperation, mask_arn)
from aws_advanced_python_wrapper.errors import (AwsWrapperError,
                                                EncryptionConfigError,
                                                InvalidAlgorithmError,
                                                KeyManagementError,
                                                QueryTimeoutError)
from aws_advanced_python_wrapper.mysql_driver_dialect import MySQLDriverDialect
from aws_advanced_python_wrapper.pg_driver_dialect import PgDriverDialect
from aws_advanced_python_wrapper.utils.messages import Messages
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.utils.utils import Utils
from aws_advanced_python_wrapper.wrapper import AwsWrapperConnection

ARN = "arn:aws:kms:us-east-1:123456789012:key/1234abcd-12ab-34cd-56ef-1234567890ab"
ALIAS_ARN = "arn:aws:kms:us-east-1:123456789012:alias/python-kms-encryption-1700000000000"
ROLE_SESSION_ARN = "arn:aws:sts::123456789012:assumed-role/test-admin-role/test-admin-session"


class RecordingConnection:
    """A raw-driver-shaped connection that records SQL and must never be
    committed, rolled back, or closed by the utility."""

    def __init__(self):
        self.executed: List[Tuple[str, Tuple[Any, ...]]] = []
        self.rowcount = 1
        self.rows: List[Tuple[Any, ...]] = []
        self.commit = MagicMock(side_effect=AssertionError("utility must not commit"))
        self.rollback = MagicMock(side_effect=AssertionError("utility must not roll back"))
        self.close = MagicMock(side_effect=AssertionError("utility must not close"))

    def cursor(self):
        conn = self

        class Cursor:
            description = [("table_name",), ("column_name",)]

            def execute(self, sql, params=()):
                conn.executed.append((sql, tuple(params)))
                self.rowcount = conn.rowcount

            def fetchall(self):
                return conn.rows

            def close(self):
                pass

        return Cursor()


@pytest.fixture
def conn():
    return RecordingConnection()


def config(restricted=False):
    return EncryptionConfig(kms_region="us-east-1",
                            allowed_master_key_arns=frozenset({ARN}) if restricted else frozenset(),
                            kms_endpoint=None, metadata_schema="encrypt", metadata_cache_enabled=True,
                            metadata_cache_expiration_sec=3600.0, metadata_cache_refresh_interval_sec=300.0, data_key_cache_enabled=True,
                            data_key_cache_max_size=1000, data_key_cache_expiration_sec=300.0, key_management_max_retries=3,
                            key_management_retry_backoff_base_sec=0.1, audit_logging_enabled=False, return_unverified_data=False)


def utility(conn, restricted=False, driver=DriverDialectCodes.PSYCOPG):
    kms = MagicMock()
    u = KeyManagementUtility(conn, kms, config(restricted), props={WrapperProperties.DRIVER_DIALECT.name: driver})
    # Autospec, so a misspelled method fails here as it would in production.
    u._key_manager = create_autospec(KeyManager, instance=True)
    u._key_manager.generate_data_key.return_value = GeneratedDataKey(
        bytearray(b"P" * 32), "ZWRr", b"h" * 32, "AES_256")
    u._key_manager.store_key_metadata.side_effect = lambda km: KeyMetadata(**{**km.__dict__, "id": 11})
    u._metadata = create_autospec(MetadataManager, instance=True)
    u._metadata.is_column_encrypted.return_value = False
    return u, kms


class TestInitialize:
    def test_generates_stores_and_upserts_metadata(self, conn):
        u, _ = utility(conn)
        assert u.initialize_encryption_for_column("users", "ssn", ARN) == 11
        stored = u._key_manager.store_key_metadata.call_args[0][0]
        assert stored.master_key_arn == ARN
        assert stored.key_spec == "AES_256"
        assert stored.key_name.startswith("key-users-ssn-")
        sql, params = conn.executed[-1]
        assert sql.startswith("INSERT INTO encrypt.encryption_metadata")
        assert "ON CONFLICT (table_name, column_name) DO UPDATE SET encryption_algorithm = " \
               "EXCLUDED.encryption_algorithm, key_id = EXCLUDED.key_id, updated_at = CURRENT_TIMESTAMP" in sql
        assert params == ("users", "ssn", "AES-256-GCM", 11)

    def test_wipes_generated_plaintext(self, conn):
        u, _ = utility(conn)
        u.initialize_encryption_for_column("users", "ssn", ARN)
        generated = u._key_manager.generate_data_key.return_value
        assert generated.plaintext == bytearray(32)

    def test_wipes_plaintext_when_store_fails(self, conn):
        u, _ = utility(conn)
        u._key_manager.store_key_metadata.side_effect = KeyManagementError("x")
        with pytest.raises(KeyManagementError):
            u.initialize_encryption_for_column("users", "ssn", ARN)
        assert u._key_manager.generate_data_key.return_value.plaintext == bytearray(32)

    def test_mysql_upsert_grammar(self, conn):
        u, _ = utility(conn, driver=DriverDialectCodes.MYSQL_CONNECTOR_PYTHON)
        u.initialize_encryption_for_column("users", "ssn", ARN)
        sql = conn.executed[-1][0]
        assert "ON DUPLICATE KEY UPDATE encryption_algorithm = VALUES(encryption_algorithm), " \
               "key_id = VALUES(key_id), updated_at = CURRENT_TIMESTAMP" in sql
        u._key_manager.generate_data_key.assert_called_with(ARN, "AES-256-GCM")

    def test_already_encrypted_column_raises(self, conn):
        u, _ = utility(conn)
        u._metadata.is_column_encrypted.return_value = True
        with pytest.raises(KeyManagementError, match="already encrypted"):
            u.initialize_encryption_for_column("users", "ssn", ARN)
        u._key_manager.generate_data_key.assert_not_called()

    def test_unsupported_algorithm(self, conn):
        u, _ = utility(conn)
        with pytest.raises(InvalidAlgorithmError):
            u.initialize_encryption_for_column("users", "ssn", ARN, "DES")

    @pytest.mark.parametrize("method", ["initialize_encryption_for_column", "generate_and_store_data_key"])
    def test_aes_128_gcm_refused_before_any_kms_call(self, conn, method):
        u, _ = utility(conn, restricted=True)
        with pytest.raises(InvalidAlgorithmError) as info:
            getattr(u, method)("users", "ssn", ARN.replace("1234abcd", "eeeeeeee"), "AES-128-GCM")
        assert str(info.value) == Messages.get_formatted("KeyManagementUtility.UnsupportedAlgorithm", "AES-128-GCM")
        u._key_manager.generate_data_key.assert_not_called()
        u._key_manager.store_key_metadata.assert_not_called()
        assert conn.executed == []

    def test_refused_algorithm_message_replaces_control_characters(self, conn):
        u, _ = utility(conn)
        with pytest.raises(InvalidAlgorithmError) as info:
            u.initialize_encryption_for_column("users", "ssn", ARN, "AES-256-GCM\x1b[2J\u202e")
        assert "'AES-256-GCM?[2J?'" in str(info.value)
        assert "\x1b" not in str(info.value)
        assert "\u202e" not in str(info.value)

    @pytest.mark.parametrize("args", [(None, "c", ARN), ("t", "", ARN), ("t", "c", None)])
    def test_required_arguments(self, conn, args):
        u, _ = utility(conn)
        with pytest.raises(ValueError):
            u.initialize_encryption_for_column(*args)

    def test_statement_failure_is_wrapped(self, conn):
        u, _ = utility(conn)
        conn.cursor = MagicMock(side_effect=RuntimeError("fk violation"))
        with pytest.raises(KeyManagementError, match="fk violation"):
            u.initialize_encryption_for_column("users", "ssn", ARN)


class TestRotate:
    def _current(self, u, arn=ARN, algorithm="AES-256-GCM"):
        km = KeyMetadata(id=4, master_key_arn=arn, encrypted_data_key="e", hmac_key=b"h")
        u._metadata.column_config.return_value = ColumnEncryptionConfig(
            "users", "ssn", algorithm, 4, km if arn else None)

    def test_rotate_onto_current_master_key_needs_allow_list(self, conn):
        u, _ = utility(conn, restricted=False)
        with pytest.raises(ValueError, match="encryption_allowed_master_key_arns"):
            u.rotate_data_key("users", "ssn")

    def test_rotate_keeps_current_master_key(self, conn):
        u, _ = utility(conn, restricted=True)
        self._current(u)
        assert u.rotate_data_key("users", "ssn") == 11
        u._key_manager.generate_data_key.assert_called_with(ARN, "AES-256-GCM")
        sql, params = conn.executed[-1]
        assert sql.startswith("UPDATE encrypt.encryption_metadata SET key_id = %s")
        assert params == (11, "users", "ssn")

    def test_rotate_onto_new_master_key(self, conn):
        u, _ = utility(conn)
        self._current(u)
        other = ARN.replace("1234abcd", "eeeeeeee")
        u.rotate_data_key("users", "ssn", other)
        u._key_manager.generate_data_key.assert_called_with(other, "AES-256-GCM")

    def test_rotate_aes_128_gcm_column_refused_with_nothing_written(self, conn):
        u, _ = utility(conn, restricted=True)
        self._current(u, algorithm="AES-128-GCM")
        with pytest.raises(InvalidAlgorithmError) as info:
            u.rotate_data_key("users", "ssn")
        assert str(info.value) == Messages.get_formatted(
            "KeyManagementUtility.RotateUnsupportedAlgorithm", "users", "ssn", "AES-128-GCM")
        u._key_manager.generate_data_key.assert_not_called()
        assert conn.executed == []

    def test_rotate_column_with_data_refused_before_any_change(self, conn):
        u, _ = utility(conn, restricted=True)
        self._current(u)
        conn.rows = [(1,)]
        with pytest.raises(KeyManagementError) as info:
            u.rotate_data_key("users", "ssn")
        assert str(info.value) == Messages.get_formatted("KeyManagementUtility.RotateColumnHasData", "users", "ssn")
        assert conn.executed == [('SELECT 1 FROM "users" WHERE "ssn" IS NOT NULL LIMIT 1', ())]
        u._key_manager.generate_data_key.assert_not_called()

    def test_rotate_unknown_column(self, conn):
        u, _ = utility(conn)
        u._metadata.column_config.return_value = None
        with pytest.raises(KeyManagementError, match="No kms_encryption configuration"):
            u.rotate_data_key("users", "ssn", ARN)

    def test_rotate_with_missing_key_row_and_no_new_arn(self, conn):
        u, _ = utility(conn, restricted=True)
        self._current(u, arn=None)
        with pytest.raises(KeyManagementError, match="no current master key"):
            u.rotate_data_key("users", "ssn")

    def test_rotate_fails_if_no_row_was_updated(self, conn):
        u, _ = utility(conn)
        self._current(u)
        conn.rowcount = 0
        with pytest.raises(KeyManagementError):
            u.rotate_data_key("users", "ssn", ARN)


OLD_DATA_KEY = bytes(range(32))
OLD_HMAC = bytes(range(32, 64))
NEW_DATA_KEY = bytes(range(64, 96))
NEW_HMAC = bytes(range(96, 128))
OLDER_DATA_KEY = bytes(range(128, 160))
OLDER_HMAC = bytes(range(160, 192))
DATA_KEYS = {"b2xk": OLD_DATA_KEY, "bmV3": NEW_DATA_KEY, "b2xkZXI=": OLDER_DATA_KEY}
OLD_ROW = KeyMetadata(id=4, master_key_arn=ARN, encrypted_data_key="b2xk", hmac_key=OLD_HMAC)
NEW_ROW = KeyMetadata(id=11, master_key_arn=ARN, encrypted_data_key="bmV3", hmac_key=NEW_HMAC)
OLDER_ROW = KeyMetadata(id=3, master_key_arn=ARN, encrypted_data_key="b2xkZXI=", hmac_key=OLDER_HMAC)


class DriverError(Exception):
    sqlstate = "40001"


class TableCursor:
    def __init__(self, conn: "TableConnection"):
        self._conn = conn
        self.description: Optional[List[Tuple[str]]] = None
        self.rowcount = -1
        self._rows: List[Tuple[Any, ...]] = []

    def execute(self, sql, params=()):
        conn = self._conn
        params = tuple(params)
        conn.executed.append((sql, params))
        if conn.hook is not None:
            conn.hook(sql, params)
        self.description, self.rowcount, self._rows = [("id",), ("ssn",)], 0, []
        if conn.fail is not None and sql.startswith(conn.fail):
            raise DriverError("near 'SECRET-ROW-BYTES'")
        if sql.startswith("SELECT 1 FROM"):
            self._rows = [(1,)] if any(v is not None for v in conn.rows.values()) else []
        elif "ORDER BY" in sql:
            last = params[0] if len(params) == 2 else None
            found = sorted((pk, v) for pk, v in conn.rows.items() if v is not None and (last is None or pk > last))
            self._rows = found[:params[-1]]
        elif sql.startswith("UPDATE encrypt.encryption_metadata"):
            new, _, _, old = params
            if conn.key_id == old:
                conn.key_id, self.rowcount = new, 1
        elif sql.startswith(('UPDATE "users"', "UPDATE `users`")):
            new, pk, old = params
            if conn.rows.get(pk) == old:
                conn.rows[pk], self.rowcount = new, 1
        elif "pg_catalog.format_type" in sql:
            self.description = [("type_name",), ("built_in",)]
            if conn.key_type is not None:
                self._rows = [(conn.key_type, conn.key_type in ("integer", "bigint"))]
        if conn.autocommit:
            conn.commit()

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class TableConnection:
    """A psycopg-shaped connection over ``users (id, ssn)``: a rollback restores the rows and the column's key id
    of the last commit."""

    def __init__(self, rows: Dict[int, Optional[bytes]], key_id: int = 4):
        self.rows = dict(rows)
        self.key_id = key_id
        self.autocommit = True
        self.executed: List[Tuple[str, Tuple[Any, ...]]] = []
        self.commits = 0
        self.rollbacks = 0
        self.fail: Optional[str] = None
        self.hook: Optional[Callable[[str, Tuple[Any, ...]], None]] = None
        self.key_type: Optional[str] = "integer"
        self._saved = (dict(self.rows), key_id)

    def cursor(self):
        return TableCursor(self)

    def commit(self):
        self.commits += 1
        self._saved = (dict(self.rows), self.key_id)

    def rollback(self):
        self.rollbacks += 1
        self.rows, self.key_id = dict(self._saved[0]), self._saved[1]


def payload(value: str, key: Any) -> Any:
    return EncryptionService.encrypt(value, DATA_KEYS[key.encrypted_data_key], key.hmac_key, key_id=key.id)


def opened(stored: Any) -> Any:
    key: Any = {4: OLD_ROW, 11: NEW_ROW, 3: OLDER_ROW}.get(EncryptionService.key_id_from_payload(stored) or 0)
    return EncryptionService.decrypt(stored, DATA_KEYS[key.encrypted_data_key], key.hmac_key)


def reencrypting(mocker, rows: Dict[int, Optional[bytes]], restricted=True, driver=DriverDialectCodes.PSYCOPG):
    conn = TableConnection(rows)
    u, _ = utility(conn, restricted=restricted, driver=driver)
    mocker.patch.object(u._driver_dialect, "get_autocommit", side_effect=lambda c: c.autocommit)
    mocker.patch.object(u._driver_dialect, "set_autocommit", side_effect=lambda c, value: setattr(c, "autocommit", value))
    u._metadata.column_config.return_value = ColumnEncryptionConfig("users", "ssn", "AES-256-GCM", 4, OLD_ROW)
    u._key_manager.generate_data_key.return_value = GeneratedDataKey(bytearray(NEW_DATA_KEY), "bmV3", NEW_HMAC, "AES_256")
    u._key_manager.decrypt_data_key.side_effect = lambda edk, arn: bytearray(DATA_KEYS[edk])
    u._key_manager.key_metadata_by_id.side_effect = {4: OLD_ROW, 11: NEW_ROW, 3: OLDER_ROW}.get
    return u, conn


def writes(conn: TableConnection) -> List[str]:
    return [sql for sql, _ in conn.executed if not sql.startswith("SELECT")]


class TestReencrypt:
    def test_rotate_and_reencrypt_moves_every_value_to_new_key(self, mocker):
        rows = {i: payload(f"v{i}", OLD_ROW) for i in range(1, 6)}
        rows[6] = None
        u, conn = reencrypting(mocker, rows)
        result = u.rotate_data_key_and_reencrypt("users", "ssn", "id", batch_size=2)
        assert (result.reencrypted_count, result.already_current_count, result.unmatched_count) == (5, 0, 0)
        assert result.key_id == 11
        assert result.old_key_ids == (4,)
        assert conn.key_id == 11
        assert {pk: EncryptionService.key_id_from_payload(v) for pk, v in conn.rows.items() if v} == dict.fromkeys(range(1, 6), 11)
        assert [opened(conn.rows[i]) for i in range(1, 6)] == [f"v{i}" for i in range(1, 6)]
        assert conn.autocommit is True
        page = [sql for sql, _ in conn.executed if "FOR UPDATE" in sql][0]
        assert page == ('SELECT "id", "ssn" FROM "users" WHERE "ssn" IS NOT NULL AND "id" IS NOT NULL '
                        'ORDER BY "id" LIMIT %s FOR UPDATE')

    def test_failed_batch_keeps_committed_batches_and_names_old_key_id(self, mocker):
        u, conn = reencrypting(mocker, {i: payload(f"v{i}", OLD_ROW) for i in range(1, 6)})
        updates = []

        def fail_third_update(sql, params):
            if sql.startswith('UPDATE "users"'):
                updates.append(params)
                if len(updates) == 3:
                    raise DriverError("near 'SECRET-ROW-BYTES'")

        conn.hook = fail_third_update
        with pytest.raises(KeyManagementError) as info:
            u.rotate_data_key_and_reencrypt("users", "ssn", "id", batch_size=2)
        assert str(info.value) == Messages.get_formatted(
            "KeyManagementUtility.ReencryptFailed", "users", "ssn", 2, 2, "DriverError, sqlstate 40001", 11, "4")
        assert [EncryptionService.key_id_from_payload(conn.rows[i]) for i in range(1, 6)] == [11, 11, 4, 4, 4]
        assert conn.key_id == 11

    def test_reencrypt_remaining_rows_skips_current_and_counts_unmatched(self, mocker, caplog):
        rows = {1: payload("a", NEW_ROW), 2: payload("b", OLD_ROW), 3: payload("c", OLDER_ROW), 4: b"\x01" * 70}
        u, conn = reencrypting(mocker, rows)
        u._metadata.column_config.return_value = ColumnEncryptionConfig("users", "ssn", "AES-256-GCM", 11, NEW_ROW)
        with caplog.at_level(logging.WARNING):
            result = u.reencrypt_remaining_rows("users", "ssn", "id", [4])
        assert (result.reencrypted_count, result.already_current_count, result.unmatched_count) == (1, 1, 2)
        assert result.unmatched_primary_keys == (3, 4)
        assert [EncryptionService.key_id_from_payload(conn.rows[i]) for i in (1, 2, 3)] == [11, 11, 3]
        assert opened(conn.rows[2]) == "b"
        assert u.reencrypt_remaining_rows("users", "ssn", "id", [4]).reencrypted_count == 0
        assert [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING][0] == Messages.get_formatted(
            "KeyManagementUtility.UnmatchedRows", "users", "ssn", 2, 11, "4")

    def test_precheck_refuses_values_not_under_current_key(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW), 2: payload("b", OLDER_ROW)})
        with pytest.raises(KeyManagementError) as info:
            u.rotate_data_key_and_reencrypt("users", "ssn", "id")
        assert str(info.value) == Messages.get_formatted(
            "KeyManagementUtility.RotationPrecheckFailed", "users", "ssn", 1, 4)
        assert writes(conn) == []
        u._key_manager.generate_data_key.assert_not_called()
        assert conn.key_id == 4

    def test_wrapper_connection_refused_with_nothing_written(self, mocker):
        wrapper = MagicMock(spec=AwsWrapperConnection)
        wrapper.target_connection = MagicMock(spec=psycopg.Connection)
        u, _ = utility(wrapper)
        for call in (lambda: u.rotate_data_key_and_reencrypt("users", "ssn", "id", ARN),
                     lambda: u.reencrypt_remaining_rows("users", "ssn", "id", [4])):
            with pytest.raises(KeyManagementError) as info:
                call()
            assert str(info.value) == Messages.get("KeyManagementUtility.PluginConnectionNotAllowed")
        u._metadata.column_config.assert_not_called()
        u._key_manager.generate_data_key.assert_not_called()

    def test_changed_row_fails_batch_nothing_overwritten(self, mocker):
        first, second, changed = payload("a", OLD_ROW), payload("b", OLD_ROW), payload("changed", OLD_ROW)
        u, conn = reencrypting(mocker, {1: first, 2: second})
        u._metadata.column_config.return_value = ColumnEncryptionConfig("users", "ssn", "AES-256-GCM", 11, NEW_ROW)

        def concurrent_change(sql, params):
            if sql.startswith('UPDATE "users"') and params[1] == 2:
                conn.rows[2] = changed
                conn._saved[0][2] = changed

        conn.hook = concurrent_change
        with pytest.raises(KeyManagementError) as info:
            u.reencrypt_remaining_rows("users", "ssn", "id", [4])
        assert Messages.get("KeyManagementUtility.RowUpdateMissed") in str(info.value)
        assert conn.rows[2] == changed

    def test_moved_key_id_stops_switch(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        conn.key_id = 7
        conn.commit()
        with pytest.raises(KeyManagementError) as info:
            u.rotate_data_key_and_reencrypt("users", "ssn", "id")
        assert str(info.value) == Messages.get_formatted(
            "KeyManagementUtility.RotationSwitchConflict", "users", "ssn", 4, 11)
        assert conn.key_id == 7
        assert EncryptionService.key_id_from_payload(conn.rows[1]) == 4
        assert conn.rollbacks == 1

    def test_aes_128_gcm_column_refused_with_nothing_written(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        u._metadata.column_config.return_value = ColumnEncryptionConfig("users", "ssn", "AES-128-GCM", 4, OLD_ROW)
        for call in (lambda: u.rotate_data_key_and_reencrypt("users", "ssn", "id"),
                     lambda: u.reencrypt_remaining_rows("users", "ssn", "id", [3])):
            with pytest.raises(InvalidAlgorithmError):
                call()
        assert writes(conn) == []
        u._key_manager.generate_data_key.assert_not_called()
        u._key_manager.decrypt_data_key.assert_not_called()

    @pytest.mark.parametrize("table, column, key", [
        ('users"; DROP TABLE users; --', "ssn", "id"),
        ("users", "ssn`", "id"),
        ("users", "ssn", "id OR 1=1"),
        ("a.b.users", "ssn", "id"),
        ("users", "s" * 65, "id"),
        ("users", "ssn", "SSN"),
    ])
    def test_hostile_identifier_refused_before_any_statement(self, mocker, table, column, key):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        for call in (lambda: u.rotate_data_key_and_reencrypt(table, column, key),
                     lambda: u.reencrypt_remaining_rows(table, column, key, [3])):
            with pytest.raises(ValueError):
                call()
        assert conn.executed == []
        u._metadata.column_config.assert_not_called()

    def test_value_naming_unlisted_row_unmatched_no_kms_call(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLDER_ROW)})
        u._metadata.column_config.return_value = ColumnEncryptionConfig("users", "ssn", "AES-256-GCM", 11, NEW_ROW)
        result = u.reencrypt_remaining_rows("users", "ssn", "id", [4])
        assert (result.reencrypted_count, result.unmatched_count) == (0, 1)
        u._key_manager.decrypt_data_key.assert_not_called()
        assert EncryptionService.key_id_from_payload(conn.rows[1]) == 3

    def test_tampered_value_stops_precheck(self, mocker):
        tampered = bytearray(payload("a", OLD_ROW))
        tampered[-1] ^= 1
        u, conn = reencrypting(mocker, {1: payload("b", OLD_ROW), 2: bytes(tampered)})
        with pytest.raises(KeyManagementError) as info:
            u.rotate_data_key_and_reencrypt("users", "ssn", "id")
        assert str(info.value) == Messages.get_formatted(
            "KeyManagementUtility.RotationPrecheckFailed", "users", "ssn", 1, 4)
        assert writes(conn) == []
        u._key_manager.decrypt_data_key.assert_not_called()

    @pytest.mark.parametrize("old_key_ids, key, message", [
        ([4], "OldKeyIsCurrent", (4, "users", "ssn")),
        ([5], "OldKeyNotFound", (5,)),
        ([12], "KeyRowUnusable", (12,)),
    ])
    def test_old_key_ids_refused_before_table_statements(self, mocker, old_key_ids, key, message):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        unusable = replace(OLD_ROW, id=12, hmac_key=None)
        u._key_manager.key_metadata_by_id.side_effect = {4: OLD_ROW, 12: unusable}.get
        with pytest.raises(KeyManagementError) as info:
            u.reencrypt_remaining_rows("users", "ssn", "id", old_key_ids)
        assert str(info.value) == Messages.get_formatted(f"KeyManagementUtility.{key}", *message)
        assert conn.executed == []

    @pytest.mark.parametrize("call, error", [
        (lambda u: u.reencrypt_remaining_rows("users", "ssn", "id", []), ValueError),
        (lambda u: u.reencrypt_remaining_rows("users", "ssn", "id", [None]), ValueError),
        (lambda u: u.rotate_data_key_and_reencrypt("users", "ssn", "id", batch_size=0), ValueError),
        (lambda u: u.rotate_data_key_and_reencrypt("users", "ssn", "id", batch_size=100_001), ValueError),
        (lambda u: u.rotate_data_key_and_reencrypt("users", "ssn", "id", batch_size=True), ValueError),
    ], ids=["no-old-key", "none-old-key", "batch-0", "batch-too-big", "batch-bool"])
    def test_arguments_refused_before_any_statement(self, mocker, call, error):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        with pytest.raises(error):
            call(u)
        assert conn.executed == []

    def test_reencrypt_remaining_rows_needs_allow_list(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)}, restricted=False)
        with pytest.raises(ValueError, match="encryption_allowed_master_key_arns"):
            u.reencrypt_remaining_rows("users", "ssn", "id", [3])
        assert conn.executed == []

    @pytest.mark.parametrize("config", [None, ColumnEncryptionConfig("users", "ssn", "AES-256-GCM", 4, None)],
                             ids=["not-encrypted", "no-key-row"])
    def test_column_without_usable_key_refused(self, mocker, config):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        u._metadata.column_config.return_value = config
        with pytest.raises(KeyManagementError):
            u.rotate_data_key_and_reencrypt("users", "ssn", "id")
        assert writes(conn) == []

    def test_new_master_key_checked_against_allow_list(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        other = ARN.replace("1234abcd", "eeeeeeee")
        u._key_manager.authorize_master_key.side_effect = lambda arn: None if arn == ARN else (_ for _ in ()).throw(
            KeyManagementError("unlisted"))
        with pytest.raises(KeyManagementError, match="unlisted"):
            u.rotate_data_key_and_reencrypt("users", "ssn", "id", other)
        assert conn.executed == []
        u.rotate_data_key_and_reencrypt("users", "ssn", "id", ARN)
        u._key_manager.generate_data_key.assert_called_once_with(ARN, "AES-256-GCM")

    def test_missing_table_or_column_refused_before_any_change(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        conn.fail = 'SELECT "id", "ssn" FROM "users" WHERE FALSE'
        with pytest.raises(KeyManagementError) as info:
            u.rotate_data_key_and_reencrypt("users", "ssn", "id")
        assert str(info.value) == Messages.get_formatted(
            "KeyManagementUtility.RelationCheckFailed", "users", "ssn", "id", "DriverError, sqlstate 40001")
        assert info.value.__context__ is None
        assert writes(conn) == []

    def test_pg_key_column_of_user_defined_type_refused(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        conn.key_type = "app.money_id"
        with pytest.raises(KeyManagementError) as info:
            u.rotate_data_key_and_reencrypt("app.users", "ssn", "id")
        assert str(info.value) == Messages.get_formatted(
            "KeyManagementUtility.UnsupportedPrimaryKeyType", "users", "id", "app.money_id")
        type_check = [params for sql, params in conn.executed if "pg_catalog.format_type" in sql]
        assert type_check == [('"app"."users"', "id")]
        u._metadata.column_config.assert_called_with("users", "ssn")

    def test_pg_key_column_type_not_found_refused_before_any_change(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        conn.key_type = None
        with pytest.raises(KeyManagementError) as info:
            u.rotate_data_key_and_reencrypt("users", "ssn", "id")
        assert str(info.value) == Messages.get_formatted(
            "KeyManagementUtility.UnsupportedPrimaryKeyType", "users", "id", "unknown")
        assert writes(conn) == []
        u._key_manager.generate_data_key.assert_not_called()

    def test_mysql_needs_no_key_type_check_and_prefixes_binary(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)}, driver=DriverDialectCodes.MYSQL_CONNECTOR_PYTHON)
        conn.executed.clear()
        mocker.patch.object(MySQLDriverDialect, "binary_placeholder_prefix", return_value="_binary ")
        u._metadata.column_config.return_value = ColumnEncryptionConfig("users", "ssn", "AES-256-GCM", 11, NEW_ROW)
        assert u.reencrypt_remaining_rows("users", "ssn", "id", [4]).reencrypted_count == 1
        assert not [sql for sql, _ in conn.executed if "format_type" in sql]
        assert [sql for sql, _ in conn.executed if sql.startswith("UPDATE")] == [
            "UPDATE `users` SET `ssn` = _binary %s WHERE `id` = %s AND `ssn` = _binary %s"]

    def test_text_value_refused_by_precheck_and_unmatched_after(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW), 2: "123-45-6789"})
        with pytest.raises(KeyManagementError) as info:
            u.rotate_data_key_and_reencrypt("users", "ssn", "id")
        assert str(info.value) == Messages.get_formatted(
            "KeyManagementUtility.RotationPrecheckFailed", "users", "ssn", 1, 4)
        u._metadata.column_config.return_value = ColumnEncryptionConfig("users", "ssn", "AES-256-GCM", 11, NEW_ROW)
        result = u.reencrypt_remaining_rows("users", "ssn", "id", [4])
        assert (result.reencrypted_count, result.unmatched_count, result.unmatched_primary_keys) == (1, 1, (2,))
        assert conn.rows[2] == "123-45-6789"

    def test_empty_table_counts_no_batch(self, mocker):
        u, _ = reencrypting(mocker, {})
        result = u.rotate_data_key_and_reencrypt("users", "ssn", "id")
        assert (result.reencrypted_count, result.batch_count) == (0, 0)

    def test_rollback_failure_logged_and_original_error_kept(self, mocker, caplog):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW), 2: payload("b", OLDER_ROW)})
        conn.rollback = MagicMock(side_effect=DriverError("near 'SECRET'"))
        with caplog.at_level(logging.WARNING):
            with pytest.raises(KeyManagementError, match="RotationPrecheckFailed|stopped before any change"):
                u.rotate_data_key_and_reencrypt("users", "ssn", "id")
        assert [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING] == [
            Messages.get_formatted("KeyManagementUtility.RollbackFailed", "DriverError, sqlstate 40001")]

    def test_batch_failure_chains_no_driver_error(self, mocker):
        u, conn = reencrypting(mocker, {1: payload("a", OLD_ROW)})
        u._metadata.column_config.return_value = ColumnEncryptionConfig("users", "ssn", "AES-256-GCM", 11, NEW_ROW)
        conn.fail = 'UPDATE "users"'
        with pytest.raises(KeyManagementError) as info:
            u.reencrypt_remaining_rows("users", "ssn", "id", [4])
        assert info.value.__cause__ is None
        assert info.value.__context__ is None
        assert "SECRET" not in str(info.value)
        assert "SECRET" not in repr(info.value.args)


METADATA_COLUMNS = ["table_name", "column_name", "encryption_algorithm", "key_id", "created_at", "updated_at"]
KEY_STORAGE_COLUMNS = ["id", "key_id", "name", "master_key_arn", "encrypted_data_key", "hmac_key", "key_spec",
                       "created_at", "last_used_at"]


class CatalogConnection:
    """Answers the catalog queries from ``tables``, ``keys`` and ``foreign_keys``."""

    def __init__(self, dialect: Any):
        self.dialect = dialect
        self.tables = {"encryption_metadata": list(METADATA_COLUMNS), "key_storage": list(KEY_STORAGE_COLUMNS)}
        self.keys = {"encryption_metadata": [("em_pkey", "PRIMARY KEY", ["table_name", "column_name"])],
                     "key_storage": [("ks_pkey", "PRIMARY KEY", ["id"]), ("ks_key_id_key", "UNIQUE", ["key_id"])]}
        self.foreign_keys = {"encryption_metadata": [("key_id", "key_storage", "id")]}
        self.executed: List[Tuple[str, Tuple[Any, ...]]] = []

    def cursor(self):
        conn = self

        class Cursor:
            description: Optional[List[Tuple[str]]] = None

            def execute(self, sql, params=()):
                conn.executed.append((sql, tuple(params)))
                schema, table = params
                assert schema == "encrypt"
                if sql == conn.dialect.schema_table_sql:
                    self.description, self.rows = [("found",)], [(1,)] if table in conn.tables else []
                elif sql == conn.dialect.schema_columns_sql:
                    self.description, self.rows = [("column_name",)], [(c.upper(),) for c in conn.tables.get(table, [])]
                elif sql == conn.dialect.schema_key_constraints_sql:
                    self.description = [("constraint_name",), ("constraint_type",), ("column_name",)]
                    self.rows = [(name, kind, c) for name, kind, cols in conn.keys.get(table, []) for c in cols]
                elif sql == conn.dialect.schema_foreign_keys_sql:
                    self.description = [("column_name",), ("referenced_table",), ("referenced_column",)]
                    self.rows = list(conn.foreign_keys.get(table, []))
                else:
                    raise AssertionError(sql)

            def fetchall(self):
                return self.rows

            def close(self):
                pass

        return Cursor()


@pytest.fixture(params=[DriverDialectCodes.PSYCOPG, DriverDialectCodes.MYSQL_CONNECTOR_PYTHON], ids=["pg", "mysql"])
def catalog(request):
    dialect = PgDriverDialect if request.param == DriverDialectCodes.PSYCOPG else MySQLDriverDialect
    conn = CatalogConnection(dialect)
    u, kms = utility(conn, driver=request.param)
    return u, conn, kms


def problem(key: str, *args: Any) -> str:
    return Messages.get_formatted(f"KeyManagementUtility.{key}", *args)


class TestValidateSchema:
    def test_guide_schema_has_no_problems(self, catalog):
        u, conn, kms = catalog
        assert u.validate_schema() == []
        assert all(params[0] == "encrypt" for _, params in conn.executed)
        assert kms.method_calls == []

    def test_missing_table_and_column_reported(self, catalog):
        u, conn, _ = catalog
        del conn.tables["encryption_metadata"]
        conn.tables["key_storage"].remove("hmac_key")
        conn.tables["key_storage"].remove("key_spec")
        assert u.validate_schema() == [
            problem("SchemaMissingTable", "encrypt", "encryption_metadata"),
            problem("SchemaMissingColumn", "encrypt", "key_storage", "hmac_key"),
            problem("SchemaMissingColumn", "encrypt", "key_storage", "key_spec"),
        ]

    def test_missing_keys_reported(self, catalog):
        u, conn, _ = catalog
        conn.keys["encryption_metadata"] = [("em_name_key", "UNIQUE", ["table_name"])]
        conn.keys["key_storage"] = [("ks_key_id_key", "UNIQUE", ["id"])]
        conn.foreign_keys = {}
        assert u.validate_schema() == [
            problem("SchemaMissingUniqueKey", "encrypt"),
            problem("SchemaMissingPrimaryKey", "encrypt"),
        ]

    def test_unique_constraint_on_metadata_names_suffices(self, catalog):
        u, conn, _ = catalog
        conn.keys["encryption_metadata"] = [("em_key", "UNIQUE", ["column_name", "table_name"])]
        assert u.validate_schema() == []

    def test_only_foreign_key_reported_on_sound_schema(self, catalog):
        u, conn, _ = catalog
        conn.foreign_keys = {"encryption_metadata": [("key_id", "key_storage", "key_id")]}
        assert u.validate_schema() == [problem("SchemaMissingForeignKey", "encrypt", "encrypt")]

    def test_catalog_failure_chains_no_driver_error(self, catalog):
        u, conn, _ = catalog
        conn.cursor = MagicMock(side_effect=DriverError("near 'SECRET'"))
        with pytest.raises(KeyManagementError) as info:
            u.validate_schema()
        assert info.value.__cause__ is None
        assert info.value.__context__ is None
        assert "SECRET" not in str(info.value)


class TestRemoveAndQuery:
    def test_remove_deletes_only_metadata_row(self, conn):
        u, _ = utility(conn)
        assert u.remove_encryption_for_column("users", "ssn") is True
        assert len(conn.executed) == 1
        sql, params = conn.executed[0]
        assert sql.startswith("DELETE FROM encrypt.encryption_metadata ")
        assert "key_storage" not in sql
        assert params == ("users", "ssn")

    def test_remove_reports_nothing_removed(self, conn):
        u, _ = utility(conn)
        conn.rowcount = 0
        assert u.remove_encryption_for_column("users", "ssn") is False

    def test_columns_using_key(self, conn):
        u, _ = utility(conn)
        conn.rows = [("orders", "card"), ("users", "ssn")]
        assert u.columns_using_key(4) == ["orders.card", "users.ssn"]
        assert conn.executed[0][1] == (4,)


class TestMasterKeys:
    def test_create_master_key_with_alias(self, conn):
        u, kms = utility(conn)
        u._key_manager.create_master_key.return_value = ARN
        assert u.create_master_key("d") == ARN
        alias = kms.create_alias.call_args.kwargs
        assert alias["AliasName"].startswith("alias/python-kms-encryption-")
        assert alias["TargetKeyId"] == ARN

    def test_alias_failure_is_not_fatal(self, conn):
        u, kms = utility(conn)
        u._key_manager.create_master_key.return_value = ARN
        kms.create_alias.side_effect = RuntimeError("AlreadyExists")
        assert u.create_master_key("d") == ARN

    # AWS KMS's own texts: they name the alias, and an access denial names
    # the caller's role session.
    @pytest.mark.parametrize("code, text", [
        pytest.param("AccessDeniedException",
                     f"User: {ROLE_SESSION_ARN} is not authorized to perform: kms:CreateAlias on resource: "
                     f"{ALIAS_ARN} because no identity-based policy allows the kms:CreateAlias action",
                     id="access-denied"),
        pytest.param("AlreadyExistsException", f"An alias with the name {ALIAS_ARN} already exists",
                     id="already-exists"),
    ])
    def test_alias_failure_warning_quotes_no_kms_text(self, conn, caplog, code, text):
        kms = boto3.client("kms", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="x")
        u = KeyManagementUtility(conn, kms, config(), props={WrapperProperties.DRIVER_DIALECT.name: DriverDialectCodes.PSYCOPG})
        u._key_manager = create_autospec(KeyManager, instance=True)
        u._key_manager.create_master_key.return_value = ARN
        with Stubber(kms) as stubber, caplog.at_level(logging.WARNING, logger=kmu_module.__name__):
            stubber.add_client_error("create_alias", code, service_message=text, http_status_code=400)
            assert u.create_master_key("d") == ARN
            stubber.assert_no_pending_responses()
        # By logger name: threads other tests leave behind also log into caplog.
        warnings = [r.getMessage() for r in caplog.records
                    if r.name == kmu_module.__name__ and r.levelno == logging.WARNING]
        assert len(warnings) == 1
        assert warnings[0].startswith(
            f"[KeyManagementUtility] Created master key {mask_arn(ARN)} but could not create an alias for it: ")
        assert warnings[0].endswith(f", error code {code}, HTTP status 400")
        for identifier in (ARN, ALIAS_ARN, ROLE_SESSION_ARN, "123456789012", "test-admin-role", "test-admin-session"):
            assert identifier not in warnings[0]

    def test_no_alias(self, conn):
        u, kms = utility(conn)
        u._key_manager.create_master_key.return_value = ARN
        u.create_master_key("d", create_alias=False)
        kms.create_alias.assert_not_called()


class TestEngineInference:
    def test_requires_arguments(self, conn):
        with pytest.raises(ValueError):
            KeyManagementUtility(None, MagicMock(), config())

    def test_unknown_driver(self, conn):
        with pytest.raises(EncryptionConfigError):
            KeyManagementUtility(conn, MagicMock(), config())

    def test_infers_dialect_from_connection_and_wrapper(self):
        pg_conn = MagicMock(spec=psycopg.Connection)
        mysql_conn = MagicMock(spec=MySQLConnection)
        wrapper = MagicMock(spec=AwsWrapperConnection)
        wrapper.target_connection = mysql_conn
        manager = DriverDialectManager()
        assert isinstance(manager.get_dialect_for_connection(pg_conn, Properties()), PgDriverDialect)
        assert isinstance(manager.get_dialect_for_connection(mysql_conn, Properties()), MySQLDriverDialect)
        assert isinstance(KeyManagementUtility(wrapper, MagicMock(), config())._driver_dialect, MySQLDriverDialect)
        props = Properties({WrapperProperties.DRIVER_DIALECT.name: DriverDialectCodes.PSYCOPG})
        assert isinstance(manager.get_dialect_for_connection(None, props), PgDriverDialect)

    @pytest.mark.parametrize("code", ["oracle", "pg", "postgres", "mysql-connector"])
    def test_unknown_dialect_code_raises(self, conn, code):
        with pytest.raises(AwsWrapperError, match=f"Unknown target driver dialect code: {code}"):
            KeyManagementUtility(conn, MagicMock(), config(), props={WrapperProperties.DRIVER_DIALECT.name: code})

    def test_driver_not_installed(self, mocker):
        pg_path = DriverDialectManager.known_dialects_by_code[DriverDialectCodes.PSYCOPG]
        initialize = Utils.initialize_class
        mocker.patch.object(Utils, "initialize_class",
                            side_effect=lambda path, *args: None if path == pg_path else initialize(path, *args))
        manager = DriverDialectManager()
        assert isinstance(manager.get_dialect_for_connection(MagicMock(spec=MySQLConnection), Properties()), MySQLDriverDialect)
        with pytest.raises(AwsWrapperError, match="unable to initialize the target driver dialect"):
            manager.get_dialect_for_connection(None, Properties({WrapperProperties.DRIVER_DIALECT.name: DriverDialectCodes.PSYCOPG}))

    def test_pooled_mysql_connection_needs_dialect_code(self):
        pooled = PooledMySQLConnection.__new__(PooledMySQLConnection)
        # The pool's wrapper forwards unknown attributes to the connection it holds.
        pooled._cnx = MagicMock(spec=MySQLConnection)
        with pytest.raises(EncryptionConfigError, match="'PooledMySQLConnection'.*wrapper_driver_dialect"):
            KeyManagementUtility(pooled, MagicMock(), config())
        props = {WrapperProperties.DRIVER_DIALECT.name: DriverDialectCodes.MYSQL_CONNECTOR_PYTHON}
        assert isinstance(KeyManagementUtility(pooled, MagicMock(), config(), props=props)._driver_dialect, MySQLDriverDialect)


TIMEOUT_PROPS = {WrapperProperties.DRIVER_DIALECT.name: DriverDialectCodes.PSYCOPG,
                 WrapperProperties.SOCKET_TIMEOUT_SEC.name: "0.05"}


def test_props_socket_timeout_bounds_statements(mocker):
    released = threading.Event()
    pg_conn = MagicMock(spec=psycopg.Connection)
    pg_conn.cursor.return_value.execute.side_effect = lambda *args: released.wait(timeout=1)
    # The abort ends the statement that waits, so no worker is left running.
    abort = mocker.patch.object(PgDriverDialect, "abort_connection", side_effect=lambda c: released.set())
    u = KeyManagementUtility(pg_conn, MagicMock(), config(), props=TIMEOUT_PROPS)
    with pytest.raises(KeyManagementError) as error:
        u.columns_using_key(3)
    assert isinstance(error.value.__cause__, QueryTimeoutError)
    abort.assert_called_once_with(pg_conn)


def test_props_driver_dialect_code_selects_dialect(conn):
    u = KeyManagementUtility(conn, MagicMock(), config(),
                             props={WrapperProperties.DRIVER_DIALECT.name: DriverDialectCodes.MYSQL_CONNECTOR_PYTHON})
    u.columns_using_key(3)
    assert conn.executed[0] == ("SELECT table_name, column_name FROM encrypt.encryption_metadata "
                                "WHERE key_id = %s ORDER BY table_name, column_name", (3,))


def test_props_socket_timeout_dropped_for_wrapper_connection(mocker):
    wrapper = MagicMock(spec=AwsWrapperConnection)
    wrapper.target_connection = MagicMock(spec=psycopg.Connection)
    cursor = wrapper.cursor.return_value
    cursor.execute.side_effect = lambda *args: time.sleep(0.2)
    cursor.description = [("table_name",), ("column_name",)]
    cursor.fetchall.return_value = [("users", "ssn")]
    abort = mocker.spy(PgDriverDialect, "abort_connection")
    u = KeyManagementUtility(wrapper, MagicMock(), config(), props=TIMEOUT_PROPS)
    assert u.columns_using_key(3) == ["users.ssn"]
    assert abort.call_count == 0


def test_pg_statements_pin_built_in_equals_operator(conn):
    u, _ = utility(conn)
    u.columns_using_key(3)
    assert "key_id OPERATOR(pg_catalog.=) %s" in conn.executed[0][0]


def test_columns_using_key_with_dict_rows(conn):
    conn.rows = [{"table_name": "users", "column_name": "ssn"}]  # type: ignore[list-item]
    u, _ = utility(conn)
    assert u.columns_using_key(3) == ["users.ssn"]


def test_create_master_key_without_description_raises(conn):
    u, _ = utility(conn)
    with pytest.raises(ValueError):
        u.create_master_key(None)


def test_columns_using_key_statement_failure_raises(conn, mocker):
    u, _ = utility(conn)
    mocker.patch.object(kmu_module, "fetch_rows", side_effect=RuntimeError("boom"))
    with pytest.raises(KeyManagementError) as error:
        u.columns_using_key(3)
    assert error.value.operation == KeyOperation.SELECT_COLUMNS_USING_KEY.value


def test_is_master_key_valid_delegates_to_key_manager(conn):
    u, _ = utility(conn)
    u._key_manager.is_master_key_valid.return_value = True
    assert u.is_master_key_valid(ARN) is True
    u._key_manager.is_master_key_valid.assert_called_once_with(ARN)
