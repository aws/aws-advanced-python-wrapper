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

import time
from contextlib import closing
from typing import (TYPE_CHECKING, Any, Dict, List, Mapping, NamedTuple,
                    Optional, Sequence, Set, Tuple, Type, cast)

from aws_advanced_python_wrapper.driver_dialect_manager import \
    DriverDialectManager
from aws_advanced_python_wrapper.encryption.algorithm import \
    EncryptionAlgorithm
from aws_advanced_python_wrapper.encryption.buffers import wipe
from aws_advanced_python_wrapper.encryption.config import is_valid_identifier
from aws_advanced_python_wrapper.encryption.connection_source import (
    CallerConnectionSource, describe_failure, fetch_rows, run_statement)
from aws_advanced_python_wrapper.encryption.data_key_cache import DataKeyCache
from aws_advanced_python_wrapper.encryption.key_manager import (
    KeyManager, describe_kms_failure)
from aws_advanced_python_wrapper.encryption.metadata_manager import \
    MetadataManager
from aws_advanced_python_wrapper.encryption.models import (
    ColumnEncryptionConfig, DataKeyReencryptionResult, KeyMetadata,
    KeyOperation, mask_arn, replace_control_characters)
from aws_advanced_python_wrapper.encryption_driver_dialect import \
    EncryptionDriverDialect
from aws_advanced_python_wrapper.errors import (AwsWrapperError,
                                                EncryptionConfigError,
                                                InvalidAlgorithmError,
                                                KeyManagementError)
from aws_advanced_python_wrapper.pep249_methods import DbApiMethod
from aws_advanced_python_wrapper.utils.log import Logger
from aws_advanced_python_wrapper.utils.messages import Messages
from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)
from aws_advanced_python_wrapper.wrapper import AwsWrapperConnection

if TYPE_CHECKING:
    from aws_advanced_python_wrapper.driver_dialect import DriverDialect
    from aws_advanced_python_wrapper.encryption.config import EncryptionConfig
    from aws_advanced_python_wrapper.encryption.encryption_service import \
        EncryptionService

logger = Logger(__name__)

_MAX_REPORTED_UNMATCHED_KEYS = 100
_METADATA_COLUMNS = ("table_name", "column_name", "encryption_algorithm", "key_id", "created_at", "updated_at")
_KEY_STORAGE_COLUMNS = ("id", "key_id", "name", "master_key_arn", "encrypted_data_key", "hmac_key", "key_spec",
                        "created_at", "last_used_at")


def _stored_bytes(value: Any) -> Optional[bytes]:
    """A stored value as ``bytes``, or None for a value of another type, such as text, which can't be a payload."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value)
    return None


class _Target(NamedTuple):
    """The column a re-encryption converts: the names as given, and the table and columns quoted for its SQL."""

    table_name: str
    column_name: str
    primary_key_column: str
    table: str
    column: str
    primary_key: str


class KeyManagementUtility:
    """Administrative operations for the kms_encryption plugin: create master
    keys, turn encryption on or off for a column, and rotate data keys.

    Nothing here runs during normal query execution. Call it from a migration
    or setup script on a plain psycopg / mysql-connector connection (or an
    ``AwsWrapperConnection``) that you own::

        import boto3
        from aws_advanced_python_wrapper.encryption.config import EncryptionConfig
        from aws_advanced_python_wrapper.encryption.key_management_utility import KeyManagementUtility
        from aws_advanced_python_wrapper.encryption.key_manager import KeyManager

        config = EncryptionConfig.from_props(
            {"encryption_kms_region": "us-east-1"}, require_allowed_master_keys=False)
        # create_kms_client turns off botocore's own retries, which would
        # otherwise multiply with the utility's.
        kms = KeyManager.create_kms_client(boto3.Session(), config)
        utility = KeyManagementUtility(conn, kms, config)
        arn = utility.create_master_key("users.ssn encryption")
        utility.initialize_encryption_for_column("users", "ssn", arn)
        conn.commit()

    The connection is never closed, committed, or rolled back here, except by
    :meth:`rotate_data_key_and_reencrypt` and :meth:`reencrypt_remaining_rows`,
    which commit as they go and refuse an ``AwsWrapperConnection``. Each other
    operation's statements run inside your transaction, so a failed setup can
    be rolled back as a unit, and nothing is stored until you commit. A KMS
    master key created before a rollback is not deleted. A statement that runs
    longer than ``socket_timeout`` raises ``KeyManagementError`` or
    ``MetadataError``, and the connection can't be used again.

    Unlike the plugin, the utility works without
    ``encryption_allowed_master_key_arns``. When the allow-list is configured,
    it gates every data-key operation here too (not :meth:`create_master_key`
    or :meth:`is_master_key_valid`). Add every master key a column uses to the
    application's allow-list, or the plugin refuses that column.

    After a change here, running applications pick it up at their next
    metadata refresh, or once their cached metadata expires if that comes
    first (``encryption_metadata_cache_refresh_interval_sec``,
    ``encryption_metadata_cache_expiration_sec``).

    This does not create the database-side HMAC-validation trigger, which is
    required on every encrypted column.
    """

    ALIAS_PREFIX = "alias/python-kms-encryption-"
    DEFAULT_REENCRYPTION_BATCH_SIZE = 1000
    MAX_REENCRYPTION_BATCH_SIZE = 100_000

    def __init__(self, connection: Any, kms_client: Any, config: EncryptionConfig,
                 *, props: Optional[Dict[str, Any]] = None):
        """
        :param props: properties for the utility's own statements.
            ``wrapper_driver_dialect`` (``psycopg`` or ``mysql-connector-python``)
            picks the driver dialect and always wins over detection from
            ``connection``; pass it for a connection the utility doesn't
            recognize, such as mysql-connector's ``PooledMySQLConnection``. An
            unknown code, or a driver that isn't installed, raises
            ``AwsWrapperError``, and an unsupported connection raises
            ``EncryptionConfigError``. ``socket_timeout`` bounds each statement
            only when ``connection`` is a psycopg or mysql-connector connection
            itself. On mysql-connector's C extension it can't stop a statement:
            the error comes after up to twice ``socket_timeout``, and the
            connection must stay open until the statement ends; use
            ``use_pure=True`` or leave ``socket_timeout`` unset.
        """
        if connection is None or kms_client is None or config is None:
            raise ValueError(Messages.get("KeyManagementUtility.MissingArgument"))
        driver_props = Properties(props or {})
        target = connection.target_connection if isinstance(connection, AwsWrapperConnection) else connection
        dialect = DriverDialectManager().get_dialect_for_connection(target, driver_props)
        # The None check comes first so mypy narrows to a dialect that has both bases.
        if dialect is None or not isinstance(dialect, EncryptionDriverDialect):
            raise EncryptionConfigError(
                Messages.get_formatted("KeyManagementUtility.UnsupportedDriver", type(target).__name__))
        if dialect.get_connection_from_obj(connection) is not connection:
            # props' socket_timeout applies only to the driver's own connection, because that is the only connection this dialect can abort.
            # On any other object only its own settings limit a statement, such as the socket_timeout an AwsWrapperConnection was opened with.
            driver_props.pop(WrapperProperties.SOCKET_TIMEOUT_SEC.name, None)
        self._driver_dialect: DriverDialect = dialect
        self._encryption_dialect: EncryptionDriverDialect = dialect
        self._connection = connection
        self._connections = CallerConnectionSource(connection)
        self._kms = kms_client
        self._config = config
        # Interpolated into every statement below.
        self._schema = config.metadata_schema
        # The utility never decrypts a data key, so there is nothing to cache.
        self._key_manager = KeyManager(kms_client, self._connections, self._driver_dialect, self._encryption_dialect, config,
                                       DataKeyCache(1, 1.0, enabled=False))
        # Never started, so every lookup reads the database through the
        # caller's connection and sees this transaction's own changes.
        self._metadata = MetadataManager(self._connections, self._driver_dialect, self._encryption_dialect, config)

    def create_master_key(self, description: str, *, policy: Optional[str] = None,
                          create_alias: bool = True) -> str:
        """Create a symmetric KMS master key and return its ARN. A failure to
        create the alias is logged, not raised: the key works by ARN."""
        if description is None:
            raise ValueError(Messages.get_formatted("KeyManagementUtility.RequiredArgument", "description"))
        arn = self._key_manager.create_master_key(description, policy=policy)
        if create_alias:
            alias = f"{self.ALIAS_PREFIX}{int(time.time() * 1000)}"
            try:
                self._kms.create_alias(AliasName=alias, TargetKeyId=arn)
            except Exception as e:
                logger.warning("KeyManagementUtility.CreateAliasFailed", mask_arn(arn), describe_kms_failure(e))
        logger.info("KeyManagementUtility.CreatedMasterKey", mask_arn(arn))
        return arn

    def initialize_encryption_for_column(self, table_name: str, column_name: str, master_key_arn: str,
                                         algorithm: str = EncryptionAlgorithm.DEFAULT) -> int:
        """Set up encryption for a column that is not encrypted yet.

        :return: the ``key_storage.id`` of the new data key.
        :raises KeyManagementError: if the column is already encrypted or the
            setup fails.
        """
        self._require(table_name=table_name, column_name=column_name, master_key_arn=master_key_arn)
        if self._metadata.is_column_encrypted(table_name, column_name):
            raise KeyManagementError(
                Messages.get_formatted("KeyManagementUtility.AlreadyEncrypted", table_name, column_name),
                operation=KeyOperation.INITIALIZE_COLUMN.value)
        return self.generate_and_store_data_key(table_name, column_name, master_key_arn, algorithm)

    def generate_and_store_data_key(self, table_name: str, column_name: str, master_key_arn: str,
                                    algorithm: str = EncryptionAlgorithm.DEFAULT) -> int:
        """Generate a data key for a column and record it, replacing any
        configuration the column already has (an upsert, so a setup script can
        be re-run).

        :return: the ``key_storage.id`` of the new data key.
        """
        self._require(table_name=table_name, column_name=column_name, master_key_arn=master_key_arn)
        algorithm = algorithm or EncryptionAlgorithm.DEFAULT
        # The plugin still reads and writes an AES-128-GCM column set up before.
        if algorithm != EncryptionAlgorithm.AES_256_GCM:
            raise InvalidAlgorithmError(
                Messages.get_formatted("KeyManagementUtility.UnsupportedAlgorithm", replace_control_characters(algorithm)),
                algorithm=algorithm)

        key_storage_id = self._store_new_data_key(table_name, column_name, master_key_arn, algorithm)
        sql = (f"INSERT INTO {self._schema}.encryption_metadata "
               "(table_name, column_name, encryption_algorithm, key_id) VALUES (%s, %s, %s, %s) "
               + self._encryption_dialect.upsert_clause(("table_name", "column_name"), ("encryption_algorithm", "key_id"),
                                                        extra_assignments=("updated_at = CURRENT_TIMESTAMP",)))
        self._run(KeyOperation.STORE_ENCRYPTION_METADATA, sql, (table_name, column_name, algorithm, key_storage_id))
        logger.info("KeyManagementUtility.StoredDataKey", table_name, column_name, key_storage_id)
        return key_storage_id

    def rotate_data_key(self, table_name: str, column_name: str, new_master_key_arn: Optional[str] = None) -> int:
        """Give an encrypted column that holds no value a new data key. A
        column with a value raises ``KeyManagementError`` before any change,
        because its values would stay under the data key the rotation means
        to retire: use :meth:`rotate_data_key_and_reencrypt` for it.

        Omitting ``new_master_key_arn`` keeps the master key recorded in
        ``key_storage``. That is only allowed with an allow-list configured to
        check it against, since otherwise a row repointed at another key would
        be trusted.

        :return: the ``key_storage.id`` of the new data key.
        """
        self._require(table_name=table_name, column_name=column_name)
        table, column = self._quoted_table(table_name), self._quoted_name(column_name, "column")
        self._require_target_master_key(new_master_key_arn)

        current = self._metadata.column_config(table_name, column_name)
        if current is None:
            raise KeyManagementError(
                Messages.get_formatted("KeyManagementUtility.NotEncrypted", table_name, column_name),
                operation=KeyOperation.ROTATE_DATA_KEY.value)
        if current.algorithm != EncryptionAlgorithm.AES_256_GCM:
            raise InvalidAlgorithmError(
                Messages.get_formatted("KeyManagementUtility.RotateUnsupportedAlgorithm", table_name, column_name,
                                       replace_control_characters(current.algorithm)),
                algorithm=current.algorithm)
        if self._fetch(KeyOperation.ROTATE_DATA_KEY, f"SELECT 1 FROM {table} WHERE {column} IS NOT NULL LIMIT 1"):
            raise KeyManagementError(
                Messages.get_formatted("KeyManagementUtility.RotateColumnHasData", table_name, column_name),
                operation=KeyOperation.ROTATE_DATA_KEY.value)
        master_key_arn = new_master_key_arn or (current.key_metadata.master_key_arn if current.key_metadata else None)
        if not master_key_arn:
            raise KeyManagementError(
                Messages.get_formatted("KeyManagementUtility.NoCurrentMasterKey", table_name, column_name),
                operation=KeyOperation.ROTATE_DATA_KEY.value)

        key_storage_id = self._store_new_data_key(table_name, column_name, master_key_arn, current.algorithm)
        sql = (f"UPDATE {self._schema}.encryption_metadata SET key_id = %s, updated_at = CURRENT_TIMESTAMP "
               f"WHERE table_name {self._encryption_dialect.equals_operator} %s AND column_name {self._encryption_dialect.equals_operator} %s")
        if self._run(KeyOperation.UPDATE_ENCRYPTION_METADATA, sql, (key_storage_id, table_name, column_name)) == 0:
            raise KeyManagementError(
                Messages.get_formatted("KeyManagementUtility.NotEncrypted", table_name, column_name),
                operation=KeyOperation.ROTATE_DATA_KEY.value)
        logger.info("KeyManagementUtility.RotatedDataKey", table_name, column_name, current.key_id, key_storage_id)
        return key_storage_id

    def rotate_data_key_and_reencrypt(self, table_name: str, column_name: str, primary_key_column: str,
                                      new_master_key_arn: Optional[str] = None,
                                      batch_size: int = DEFAULT_REENCRYPTION_BATCH_SIZE) -> DataKeyReencryptionResult:
        """Give an encrypted column a new data key and re-encrypt its values under it, in primary key order,
        ``batch_size`` rows per transaction.

        Before any change, every value must be under the column's current key, and the table and both columns must
        exist. Then the new key row is stored, the column is switched to it and that is committed. A failure before
        that commit rolls everything back. After it, each batch commits on its own: a failed batch is rolled back,
        the committed ones stay, and the error names the earlier key id to finish with
        :meth:`reencrypt_remaining_rows`. The earlier key row and its KMS key are never deleted.

        Run it on the driver's own connection, not on an ``AwsWrapperConnection``, with no open transaction. It
        changes the connection's autocommit setting and sets it back at the end.

        :param table_name: the table, optionally as ``schema.table``. The metadata is looked up by the table alone.
        :param column_name: the encrypted column.
        :param primary_key_column: a unique, ``NOT NULL`` column to page through the table by.
        :param new_master_key_arn: the master key for the new data key; ``None`` keeps the current one, which needs
            ``encryption_allowed_master_key_arns``.
        :param batch_size: the rows per transaction, 1 to 100000.
        :return: the counts of re-encrypted, already current and unmatched values.
        :raises ValueError: for a name that isn't a plain identifier, a bad ``batch_size``, or no master key to check.
        :raises KeyManagementError: if the connection is an ``AwsWrapperConnection``, a value isn't under the current
            key, a master key isn't allowed, or a statement or KMS call fails.
        """
        target = self._reencryption_target(table_name, column_name, primary_key_column, batch_size)
        self._require_target_master_key(new_master_key_arn)
        if new_master_key_arn is not None:
            self._key_manager.authorize_master_key(new_master_key_arn)
        conn = self._connection
        autocommit = self._driver_dialect.get_autocommit(conn)
        self._driver_dialect.set_autocommit(conn, False)
        try:
            switched = False
            try:
                current = self._current_column(target)
                old_key = cast("KeyMetadata", current.key_metadata)
                self._check_target(target)
                self._precheck(target, old_key, batch_size)
                master_key_arn = new_master_key_arn or cast("str", old_key.master_key_arn)
                new_id = self._store_new_data_key(current.table_name, current.column_name, master_key_arn,
                                                  current.algorithm)
                eq = self._encryption_dialect.equals_operator
                sql = (f"UPDATE {self._schema}.encryption_metadata SET key_id = %s, updated_at = CURRENT_TIMESTAMP "
                       f"WHERE table_name {eq} %s AND column_name {eq} %s AND key_id {eq} %s")
                params = (new_id, current.table_name, current.column_name, old_key.id)
                if self._run(KeyOperation.UPDATE_ENCRYPTION_METADATA, sql, params) == 0:
                    raise KeyManagementError(
                        Messages.get_formatted("KeyManagementUtility.RotationSwitchConflict", table_name, column_name,
                                               old_key.id, new_id),
                        operation=KeyOperation.ROTATE_DATA_KEY.value)
                self._commit(conn)
                switched = True
            finally:
                if not switched:
                    self._rollback(conn)
            logger.info("KeyManagementUtility.RotationKeySwitched", table_name, column_name, new_id, old_key.id,
                        old_key.id)
            new_key = self._key_row(new_id)
            return self._reencrypt_rows(conn, target, current.algorithm, new_key, [old_key], batch_size)
        finally:
            self._driver_dialect.set_autocommit(conn, autocommit)

    def reencrypt_remaining_rows(self, table_name: str, column_name: str, primary_key_column: str,
                                 old_key_ids: Sequence[int],
                                 batch_size: int = DEFAULT_REENCRYPTION_BATCH_SIZE) -> DataKeyReencryptionResult:
        """Re-encrypt the values still under one of ``old_key_ids`` into the column's current key, as
        :meth:`rotate_data_key_and_reencrypt` does after its switch. Values already under the current key are
        skipped, and values under no listed key are counted and left as they are, so it can run again. Use it to
        finish a failed re-encryption, or to convert the values that connections wrote with the earlier key before
        their metadata refreshed. Run it on the driver's own connection, with no open transaction.

        :param old_key_ids: the ``key_storage`` ids of the earlier keys; the current key id isn't allowed.
        :return: the counts of re-encrypted, already current and unmatched values.
        :raises ValueError: for a name that isn't a plain identifier, a bad ``batch_size``, no
            ``encryption_allowed_master_key_arns``, or an empty ``old_key_ids``.
        :raises KeyManagementError: if the connection is an ``AwsWrapperConnection``, a key id is the current one or
            isn't in ``key_storage``, a master key isn't allowed, or a statement or KMS call fails.
        """
        target = self._reencryption_target(table_name, column_name, primary_key_column, batch_size)
        if not self._config.restricts_master_keys:
            raise ValueError(Messages.get_formatted(
                "KeyManagementUtility.ReencryptNeedsAllowList", WrapperProperties.ENCRYPTION_ALLOWED_MASTER_KEY_ARNS.name))
        if not old_key_ids or any(key_id is None for key_id in old_key_ids):
            raise ValueError(Messages.get("KeyManagementUtility.OldKeyIdsRequired"))
        conn = self._connection
        autocommit = self._driver_dialect.get_autocommit(conn)
        self._driver_dialect.set_autocommit(conn, False)
        try:
            try:
                current = self._current_column(target)
                current_key = cast("KeyMetadata", current.key_metadata)
                old_keys = []
                for key_id in dict.fromkeys(old_key_ids):
                    if key_id == current_key.id:
                        raise KeyManagementError(
                            Messages.get_formatted("KeyManagementUtility.OldKeyIsCurrent", key_id, table_name, column_name),
                            operation=KeyOperation.REENCRYPT_COLUMN.value)
                    old_keys.append(self._key_row(key_id))
                for key in old_keys:
                    self._key_manager.authorize_master_key(key.master_key_arn)
                self._check_target(target)
            finally:
                self._rollback(conn)
            return self._reencrypt_rows(conn, target, current.algorithm, current_key, old_keys, batch_size)
        finally:
            self._driver_dialect.set_autocommit(conn, autocommit)

    def remove_encryption_for_column(self, table_name: str, column_name: str) -> bool:
        """Stop encrypting a column by deleting its ``encryption_metadata``
        row. The key stays in ``key_storage`` so values already written can
        still be decrypted.

        :return: ``True`` when a configuration row was removed.
        """
        self._require(table_name=table_name, column_name=column_name)
        sql = (f"DELETE FROM {self._schema}.encryption_metadata "
               f"WHERE table_name {self._encryption_dialect.equals_operator} %s AND column_name {self._encryption_dialect.equals_operator} %s")
        removed = self._run(KeyOperation.DELETE_ENCRYPTION_METADATA, sql, (table_name, column_name)) > 0
        if not removed:
            logger.warning("KeyManagementUtility.NothingToRemove", table_name, column_name)
        return removed

    def columns_using_key(self, key_storage_id: int) -> List[str]:
        """The ``"table.column"`` names that use a ``key_storage.id``, to see
        what rotating or retiring that key would affect."""
        sql = (f"SELECT table_name, column_name FROM {self._schema}.encryption_metadata "
               f"WHERE key_id {self._encryption_dialect.equals_operator} %s ORDER BY table_name, column_name")
        try:
            with self._connections.connection() as conn:
                rows = fetch_rows(self._driver_dialect, conn, sql, (key_storage_id,))
        except Exception as e:
            raise KeyManagementError(Messages.get_formatted("KeyManagementUtility.StatementFailed",
                                                            KeyOperation.SELECT_COLUMNS_USING_KEY.value, e),
                                     operation=KeyOperation.SELECT_COLUMNS_USING_KEY.value) from e
        return [f"{r['table_name']}.{r['column_name']}" for r in rows]

    def validate_schema(self) -> List[str]:
        """Check the metadata tables in ``encryption_metadata_schema``: that both exist with their columns, that
        ``encryption_metadata`` has a primary key or unique constraint on ``(table_name, column_name)``, that
        ``key_storage`` has its primary key on ``id`` and, when nothing else is wrong, that
        ``encryption_metadata.key_id`` has a foreign key to ``key_storage.id``. Nothing calls it on its own. It reads
        only the catalog, so a user with ``SELECT`` on the schema can run it.

        :return: one message per problem found, or an empty list when the schema is sound.
        :raises KeyManagementError: if a catalog query fails.
        """
        dialect = self._encryption_dialect
        schema = self._schema.lower()
        problems: List[str] = []
        for table, required in (("encryption_metadata", _METADATA_COLUMNS), ("key_storage", _KEY_STORAGE_COLUMNS)):
            if not self._fetch(KeyOperation.VALIDATE_SCHEMA, dialect.schema_table_sql, (schema, table)):
                problems.append(Messages.get_formatted("KeyManagementUtility.SchemaMissingTable", self._schema, table))
                continue
            found = {str(row["column_name"]).lower()
                     for row in self._fetch(KeyOperation.VALIDATE_SCHEMA, dialect.schema_columns_sql, (schema, table))}
            problems.extend(Messages.get_formatted("KeyManagementUtility.SchemaMissingColumn", self._schema, table, column)
                            for column in required if column not in found)
            if table == "encryption_metadata":
                if not self._has_key(schema, table, ("PRIMARY KEY", "UNIQUE"), {"table_name", "column_name"}):
                    problems.append(Messages.get_formatted("KeyManagementUtility.SchemaMissingUniqueKey", self._schema))
            elif not self._has_key(schema, table, ("PRIMARY KEY",), {"id"}):
                problems.append(Messages.get_formatted("KeyManagementUtility.SchemaMissingPrimaryKey", self._schema))
        if problems:
            return problems
        foreign_keys = self._fetch(KeyOperation.VALIDATE_SCHEMA, dialect.schema_foreign_keys_sql,
                                   (schema, "encryption_metadata"))
        if not any((str(row["column_name"]).lower(), str(row["referenced_table"]).lower(),
                    str(row["referenced_column"]).lower()) == ("key_id", "key_storage", "id") for row in foreign_keys):
            problems.append(Messages.get_formatted("KeyManagementUtility.SchemaMissingForeignKey", self._schema,
                                                   self._schema))
        return problems

    def is_master_key_valid(self, master_key_arn: str) -> bool:
        """``True`` when the master key exists, is enabled, and can encrypt
        and decrypt. ``False`` also covers "could not check"; see
        :meth:`KeyManager.is_master_key_valid`."""
        self._require(master_key_arn=master_key_arn)
        return self._key_manager.is_master_key_valid(master_key_arn)

    def _store_new_data_key(self, table_name: str, column_name: str, master_key_arn: str,
                            algorithm: str) -> int:
        """Generate a data key, store it, and return its ``key_storage.id``."""
        generated = self._key_manager.generate_data_key(master_key_arn, algorithm)
        try:
            # Nothing here encrypts with the plaintext key; only its
            # KMS-encrypted form is stored.
            stored = self._key_manager.store_key_metadata(KeyMetadata(
                key_name=f"key-{table_name}-{column_name}-{int(time.time() * 1000)}",
                master_key_arn=master_key_arn,
                encrypted_data_key=generated.encrypted_data_key,
                hmac_key=generated.hmac_key,
                key_spec=generated.key_spec,
            ))
            return cast("int", stored.id)
        finally:
            wipe(generated.plaintext)

    def _run(self, operation: KeyOperation, sql: str, params: Any) -> int:
        try:
            with self._connections.connection() as conn:
                return run_statement(self._driver_dialect, conn, sql, params)
        except Exception as e:
            raise KeyManagementError(Messages.get_formatted("KeyManagementUtility.StatementFailed", operation.value, e),
                                     operation=operation.value) from e

    def _has_key(self, schema: str, table: str, kinds: Tuple[str, ...], columns: Set[str]) -> bool:
        constraints: Dict[Any, Set[str]] = {}
        for row in self._fetch(KeyOperation.VALIDATE_SCHEMA, self._encryption_dialect.schema_key_constraints_sql,
                               (schema, table)):
            if str(row["constraint_type"]).upper() in kinds:
                constraints.setdefault(row["constraint_name"], set()).add(str(row["column_name"]).lower())
        return columns in constraints.values()

    def _reencryption_target(self, table_name: str, column_name: str, primary_key_column: str,
                             batch_size: int) -> _Target:
        if isinstance(self._connection, AwsWrapperConnection):
            # The plugin on that connection would encrypt the payloads the utility writes a second time.
            raise KeyManagementError(Messages.get("KeyManagementUtility.PluginConnectionNotAllowed"),
                                     operation=KeyOperation.REENCRYPT_COLUMN.value)
        self._require(table_name=table_name, column_name=column_name, primary_key_column=primary_key_column)
        table = self._quoted_table(table_name)
        column = self._quoted_name(column_name, "column")
        primary_key = self._quoted_name(primary_key_column, "primary key column")
        if primary_key_column.lower() == column_name.lower():
            raise ValueError(Messages.get_formatted("KeyManagementUtility.PrimaryKeySameAsColumn", primary_key_column))
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or not (
                1 <= batch_size <= self.MAX_REENCRYPTION_BATCH_SIZE):
            raise ValueError(Messages.get_formatted(
                "KeyManagementUtility.InvalidBatchSize", self.MAX_REENCRYPTION_BATCH_SIZE, batch_size))
        return _Target(table_name.rpartition(".")[2], column_name, primary_key_column, table, column, primary_key)

    def _quoted_table(self, table_name: str) -> str:
        parts = table_name.split(".")
        if len(parts) > 2 or not all(is_valid_identifier(part) for part in parts):
            raise ValueError(Messages.get_formatted(
                "KeyManagementUtility.InvalidName", replace_control_characters(table_name), "table"))
        return ".".join(self._encryption_dialect.quote_identifier(part) for part in parts)

    def _quoted_name(self, name: str, kind: str) -> str:
        if not is_valid_identifier(name):
            raise ValueError(Messages.get_formatted(
                "KeyManagementUtility.InvalidName", replace_control_characters(str(name)), kind))
        return self._encryption_dialect.quote_identifier(name)

    def _require_target_master_key(self, new_master_key_arn: Optional[str]) -> None:
        if new_master_key_arn is None and not self._config.restricts_master_keys:
            raise ValueError(Messages.get_formatted(
                "KeyManagementUtility.RotateNeedsMasterKey", WrapperProperties.ENCRYPTION_ALLOWED_MASTER_KEY_ARNS.name))

    def _current_column(self, target: _Target) -> ColumnEncryptionConfig:
        """The column's configuration, refused unless it is AES-256-GCM with a usable key row under an allowed master
        key."""
        current = self._metadata.column_config(target.table_name, target.column_name)
        if current is None:
            raise KeyManagementError(
                Messages.get_formatted("KeyManagementUtility.NotEncrypted", target.table_name, target.column_name),
                operation=KeyOperation.REENCRYPT_COLUMN.value)
        if current.algorithm != EncryptionAlgorithm.AES_256_GCM:
            raise InvalidAlgorithmError(
                Messages.get_formatted("KeyManagementUtility.RotateUnsupportedAlgorithm", target.table_name,
                                       target.column_name, replace_control_characters(current.algorithm)),
                algorithm=current.algorithm)
        key = current.key_metadata
        if key is None or key.id is None or not key.is_usable:
            raise KeyManagementError(Messages.get_formatted("KeyManagementUtility.KeyRowUnusable", current.key_id),
                                     operation=KeyOperation.REENCRYPT_COLUMN.value)
        self._key_manager.authorize_master_key(key.master_key_arn)
        return current

    def _key_row(self, key_id: int) -> KeyMetadata:
        key = self._key_manager.key_metadata_by_id(key_id)
        if key is None:
            raise KeyManagementError(Messages.get_formatted("KeyManagementUtility.OldKeyNotFound", key_id),
                                     operation=KeyOperation.REENCRYPT_COLUMN.value)
        if key.id is None or not key.is_usable:
            raise KeyManagementError(Messages.get_formatted("KeyManagementUtility.KeyRowUnusable", key_id),
                                     operation=KeyOperation.REENCRYPT_COLUMN.value)
        return key

    def _check_target(self, target: _Target) -> None:
        """Refuse a table or column that doesn't exist and, where the engine needs it, a primary key column whose
        type isn't built in, before any change."""
        sql = f"SELECT {target.primary_key}, {target.column} FROM {target.table} WHERE FALSE"
        failure: Optional[str] = None
        try:
            with self._connections.connection() as conn:
                fetch_rows(self._driver_dialect, conn, sql)
        except Exception as e:
            failure = describe_failure(e)
        if failure is not None:
            raise KeyManagementError(
                Messages.get_formatted("KeyManagementUtility.RelationCheckFailed", target.table_name,
                                       target.column_name, target.primary_key_column, failure),
                operation=KeyOperation.REENCRYPT_COLUMN.value)
        type_sql = self._encryption_dialect.key_column_type_sql
        if type_sql is None:
            return
        rows = self._fetch(KeyOperation.REENCRYPT_COLUMN, type_sql, (target.table, target.primary_key_column))
        if not rows or not rows[0]["built_in"]:
            type_name = rows[0]["type_name"] if rows else "unknown"
            raise KeyManagementError(
                Messages.get_formatted("KeyManagementUtility.UnsupportedPrimaryKeyType", target.table_name,
                                       target.primary_key_column, type_name),
                operation=KeyOperation.REENCRYPT_COLUMN.value)

    def _page_sql(self, target: _Target, after: Any, batch_size: int, for_update: bool) -> Tuple[str, Tuple[Any, ...]]:
        sql = (f"SELECT {target.primary_key}, {target.column} FROM {target.table} WHERE {target.column} IS NOT NULL "
               f"AND {target.primary_key} IS NOT NULL")
        params: Tuple[Any, ...] = (batch_size,)
        if after is not None:
            sql += f" AND {target.primary_key} {self._encryption_dialect.greater_than_operator} %s"
            params = (after, batch_size)
        sql += f" ORDER BY {target.primary_key} LIMIT %s"
        return (sql + " FOR UPDATE" if for_update else sql), params

    def _precheck(self, target: _Target, key: KeyMetadata, batch_size: int) -> None:
        from aws_advanced_python_wrapper.encryption.encryption_service import \
            EncryptionService
        mismatched = 0
        after = None
        while True:
            sql, params = self._page_sql(target, after, batch_size, False)
            rows = [tuple(row.values()) for row in self._fetch(KeyOperation.REENCRYPT_COLUMN, sql, params)]
            for _, value in rows:
                stored = _stored_bytes(value)
                if stored is None or not self._is_under(EncryptionService, stored, key):
                    mismatched += 1
            if len(rows) < batch_size:
                break
            after = rows[-1][0]
        if mismatched:
            raise KeyManagementError(
                Messages.get_formatted("KeyManagementUtility.RotationPrecheckFailed", target.table_name,
                                       target.column_name, mismatched, key.id),
                operation=KeyOperation.ROTATE_DATA_KEY.value)

    def _reencrypt_rows(self, conn: Any, target: _Target, algorithm: str, key: KeyMetadata,
                        old_keys: List[KeyMetadata], batch_size: int) -> DataKeyReencryptionResult:
        """A value under no listed key is never sent to KMS; each value's key id picks the key row its HMAC is checked
        against."""
        # Imported here, as the plugin does, so the utility imports without the encryption extra.
        from aws_advanced_python_wrapper.encryption.encryption_service import \
            EncryptionService
        old_by_id = {old.id: old for old in old_keys}
        old_ids = tuple(cast("int", old.id) for old in old_keys)
        listed = ", ".join(str(key_id) for key_id in old_ids)
        eq = self._encryption_dialect.equals_operator
        data_keys: Dict[Optional[int], bytearray] = {}
        reencrypted = already_current = unmatched = batches = batch = 0
        unmatched_keys: List[Any] = []
        after = None
        logger.info("KeyManagementUtility.ReencryptStarting", target.table_name, target.column_name, key.id, listed,
                    batch_size)
        try:
            while True:
                batch += 1
                converted = current = 0
                skipped: List[Any] = []
                rows: List[Tuple[Any, ...]] = []
                failure: Optional[str] = None
                try:
                    with closing(conn.cursor()) as cursor:
                        sql, params = self._page_sql(target, after, batch_size, True)
                        self._execute(conn, cursor, sql, params)
                        fetched = self._driver_dialect.execute(
                            DbApiMethod.CURSOR_FETCHALL.method_name, lambda: cursor.fetchall(), conn=conn)
                        rows = [tuple(row.values()) if isinstance(row, Mapping) else tuple(row) for row in fetched]
                        prefix = self._encryption_dialect.binary_placeholder_prefix(cursor) or ""
                        update_sql = (f"UPDATE {target.table} SET {target.column} = {prefix}%s WHERE {target.primary_key} "
                                      f"{eq} %s AND {target.column} {eq} {prefix}%s")
                        for primary_key, value in rows:
                            stored = _stored_bytes(value)
                            if stored is not None and self._is_under(EncryptionService, stored, key):
                                current += 1
                                continue
                            old = None if stored is None else old_by_id.get(EncryptionService.key_id_from_payload(stored))
                            if stored is None or old is None or not self._is_under(EncryptionService, stored, old):
                                skipped.append(primary_key)
                                continue
                            sealed = EncryptionService.reencrypt(
                                stored, self._data_key(old, data_keys), cast("bytes", old.hmac_key),
                                self._data_key(key, data_keys), cast("bytes", key.hmac_key), algorithm,
                                new_key_id=cast("int", key.id))
                            self._execute(conn, cursor, update_sql, (sealed, primary_key, stored))
                            if cursor.rowcount != 1:
                                raise KeyManagementError(Messages.get("KeyManagementUtility.RowUpdateMissed"),
                                                         operation=KeyOperation.REENCRYPT_COLUMN.value)
                            converted += 1
                    self._commit(conn)
                except Exception as e:
                    # A driver error can quote the payloads; keep only its type and codes, and chain nothing.
                    failure = str(e) if isinstance(e, AwsWrapperError) else describe_failure(e)
                if failure is not None:
                    self._rollback(conn)
                    raise KeyManagementError(
                        Messages.get_formatted("KeyManagementUtility.ReencryptFailed", target.table_name,
                                               target.column_name, batch, reencrypted, failure, key.id, listed),
                        operation=KeyOperation.REENCRYPT_COLUMN.value)
                if rows:
                    batches += 1
                reencrypted += converted
                already_current += current
                unmatched += len(skipped)
                unmatched_keys.extend(skipped[:_MAX_REPORTED_UNMATCHED_KEYS - len(unmatched_keys)])
                if len(rows) < batch_size:
                    break
                after = rows[-1][0]
        finally:
            for data_key in data_keys.values():
                wipe(data_key)
        if unmatched:
            logger.warning("KeyManagementUtility.UnmatchedRows", target.table_name, target.column_name, unmatched,
                           key.id, listed)
        logger.info("KeyManagementUtility.ReencryptCompleted", target.table_name, target.column_name, reencrypted,
                    already_current, unmatched, batches)
        return DataKeyReencryptionResult(target.table_name, target.column_name, cast("int", key.id), old_ids,
                                         reencrypted, already_current, unmatched, batches, tuple(unmatched_keys))

    @staticmethod
    def _is_under(crypto: Type[EncryptionService], stored: bytes, key: KeyMetadata) -> bool:
        return crypto.key_id_from_payload(stored) == key.id and crypto.verify(stored, cast("bytes", key.hmac_key))

    def _data_key(self, key: KeyMetadata, data_keys: Dict[Optional[int], bytearray]) -> bytearray:
        if key.id not in data_keys:
            data_keys[key.id] = self._key_manager.decrypt_data_key(key.encrypted_data_key, key.master_key_arn)
        return data_keys[key.id]

    def _execute(self, conn: Any, cursor: Any, sql: str, params: Sequence[Any]) -> None:
        self._driver_dialect.execute(DbApiMethod.CURSOR_EXECUTE.method_name, lambda: cursor.execute(sql, params), sql,
                                     conn=conn)

    def _commit(self, conn: Any) -> None:
        self._driver_dialect.execute(DbApiMethod.CONNECTION_COMMIT.method_name, lambda: conn.commit(), conn=conn)

    def _rollback(self, conn: Any) -> None:
        try:
            self._driver_dialect.execute(DbApiMethod.CONNECTION_ROLLBACK.method_name, lambda: conn.rollback(), conn=conn)
        except Exception as e:
            logger.warning("KeyManagementUtility.RollbackFailed", describe_failure(e))

    def _fetch(self, operation: KeyOperation, sql: str, params: Sequence[Any] = ()) -> List[Dict[str, Any]]:
        failure: Optional[str] = None
        try:
            with self._connections.connection() as conn:
                return fetch_rows(self._driver_dialect, conn, sql, params)
        except Exception as e:
            # A driver error can quote the row's values; keep only its type and codes, and chain nothing.
            failure = describe_failure(e)
        raise KeyManagementError(Messages.get_formatted("KeyManagementUtility.StatementFailed", operation.value, failure),
                                 operation=operation.value)

    @staticmethod
    def _require(**arguments: Any) -> None:
        for name, value in arguments.items():
            if value is None or (isinstance(value, str) and not value.strip()):
                raise ValueError(Messages.get_formatted("KeyManagementUtility.RequiredArgument", name))
