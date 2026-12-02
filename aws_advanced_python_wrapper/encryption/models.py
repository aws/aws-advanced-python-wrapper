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

"""Value objects for rows of the ``key_storage`` and ``encryption_metadata``
tables. Their ``repr`` never shows key material, so they are safe to log."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any, List, Mapping, Optional, Tuple, cast

from aws_advanced_python_wrapper.encryption.algorithm import \
    EncryptionAlgorithm
from aws_advanced_python_wrapper.utils.properties import PropertiesUtils

if TYPE_CHECKING:
    from datetime import datetime

REDACTED = "[REDACTED]"
DEFAULT_KEY_SPEC = "AES_256"


class KeyOperation(Enum):
    """The key or metadata operation a ``KeyManagementError`` names."""

    AUTHORIZE_MASTER_KEY = "AUTHORIZE_MASTER_KEY"
    CREATE_MASTER_KEY = "CREATE_MASTER_KEY"
    DECRYPT_DATA_KEY = "DECRYPT_DATA_KEY"
    DELETE_ENCRYPTION_METADATA = "DELETE_ENCRYPTION_METADATA"
    DESCRIBE_MASTER_KEY = "DESCRIBE_MASTER_KEY"
    GENERATE_DATA_KEY = "GENERATE_DATA_KEY"
    GET_KEY_METADATA = "GET_KEY_METADATA"
    INITIALIZE_COLUMN = "INITIALIZE_COLUMN"
    REENCRYPT_COLUMN = "REENCRYPT_COLUMN"
    ROTATE_DATA_KEY = "ROTATE_DATA_KEY"
    SELECT_COLUMNS_USING_KEY = "SELECT_COLUMNS_USING_KEY"
    STORE_ENCRYPTION_METADATA = "STORE_ENCRYPTION_METADATA"
    STORE_KEY_METADATA = "STORE_KEY_METADATA"
    UPDATE_ENCRYPTION_METADATA = "UPDATE_ENCRYPTION_METADATA"
    VALIDATE_SCHEMA = "VALIDATE_SCHEMA"


# An ARN as AWS quotes it in an error message, in any partition. It must name
# an account, so text that is already masked doesn't match. Punctuation that
# ends a sentence or a list is left out of the match; inside the ARN (a role
# session name can hold '.' and ',') it is kept.
_ARN_IN_TEXT = re.compile(
    r"arn:(?P<partition>aws(?:-[a-z]+)*):(?P<service>[a-z0-9-]+):[a-z0-9-]*:\d{12}:"
    r"(?P<resource>[^\s'\"]*[^\s'\".,;:!?)\]])")
# A URL's user info runs to the last '@' before whitespace, '?' or '#'. A
# password with a raw '/' looks like a path, so the match can also take part
# of the host, which keeps such a password out of the text.
_URL_USER_INFO = re.compile(r"://[^\s?#]*@")
# The name of a name=value pair. The lookbehind starts each match at the start of its name, so a long name isn't
# scanned again from every one of its characters.
_PAIR_NAME = re.compile(r"(?<![\w.\-])([\w.\-]+)=")
# A pair's value: a quoted value to its closing quote, or to the end of the text when there is none, and any other
# value to the next ASCII whitespace.
_PAIR_VALUE = re.compile(r"\"[^\"]*\"?|'[^']*'?|\S+", re.ASCII)
# Control, format, line and paragraph separator, and unassigned characters,
# which could forge or hide log text.
_CONTROL_CATEGORIES = frozenset({"Cc", "Cf", "Zl", "Zp", "Cn"})
_MAX_ERROR_TEXT_LENGTH = 200
_CUT_MARK = "..."


def mask_key_id(value: Optional[str]) -> Optional[str]:
    """Keep the first and last four characters of an identifier; one of 8
    characters or fewer becomes ``***``. Control characters in the kept part
    become ``?``."""
    if value is None:
        return None
    if len(value) > 8:
        return replace_control_characters(f"{value[:4]}***{value[-4:]}")
    return "***"


def mask_arn(value: Optional[str]) -> Optional[str]:
    """Mask the region and account of a KMS key ARN, and the middle of its key
    id, for the wrapper's own log and error messages. An alias, as an ARN or
    as an ``alias/`` name, is masked whole, because people choose its name.
    Control characters in the kept part become ``?``."""
    if value is None:
        return None
    lower = value.strip().lower()
    if lower.startswith("alias/") or ":alias/" in lower:
        return "arn:aws:kms:***:***:alias/***"
    _, sep, key = value.rpartition("/")
    return f"arn:aws:kms:***:***:key/{mask_key_id(key) if sep and key else '***'}"


def mask_error_text(text: str) -> str:
    """Mask an error's text in this order: each ARN that names an account (a
    KMS key ARN as :func:`mask_arn` does, any other ARN down to its partition
    and service), the user info of each URL, the value of each ``name=value``
    pair whose name :meth:`PropertiesUtils.is_secret_property` takes for a
    secret or ends in ``key`` (a quoted value to its closing quote, any other
    value to the next ASCII whitespace), and control characters, which become
    ``?``. Text longer than 200 characters keeps its first 197, followed by
    ``...``."""
    masked = _URL_USER_INFO.sub("://***@", _ARN_IN_TEXT.sub(_mask_matched_arn, text))
    masked = replace_control_characters(_mask_secret_pairs(masked))
    if len(masked) > _MAX_ERROR_TEXT_LENGTH:
        return masked[:_MAX_ERROR_TEXT_LENGTH - len(_CUT_MARK)] + _CUT_MARK
    return masked


def _mask_secret_pairs(text: str) -> str:
    parts: List[str] = []
    copied = 0
    for name in _PAIR_NAME.finditer(text):
        # A name inside a value that was just masked isn't a pair of its own. A name that ends in "key", such as
        # api_key, is a secret here, though property logging doesn't mask it.
        if name.start() < copied or not (PropertiesUtils.is_secret_property(name[1]) or name[1].lower().endswith("key")):
            continue
        value = _PAIR_VALUE.match(text, name.end())
        if value is None:
            continue
        parts.extend((text[copied:name.end()], "***"))
        copied = value.end()
    parts.append(text[copied:])
    return "".join(parts)


def replace_control_characters(text: str) -> str:
    return "".join("?" if unicodedata.category(c) in _CONTROL_CATEGORIES else c for c in text)


def _mask_matched_arn(match: re.Match[str]) -> str:
    if match["service"] == "kms" and match["resource"].startswith("key/"):
        return cast("str", mask_arn(match[0]))
    return f"arn:{match['partition']}:{match['service']}:***:***:***"


def _blank(value: Optional[str]) -> bool:
    return value is None or not value.strip()


@dataclass(frozen=True)
class KeyMetadata:
    """One ``key_storage`` row.

    ``id`` is the integer surrogate key, which encrypted payloads record and
    ``encryption_metadata.key_id`` references. ``key_id`` is a separate UUID
    string. ``encrypted_data_key`` is the base64 text of the KMS ciphertext
    blob; ``hmac_key`` is raw bytes. The plaintext data key is never held here.
    """

    id: Optional[int] = None
    key_id: Optional[str] = None
    key_name: Optional[str] = None
    master_key_arn: Optional[str] = None
    encrypted_data_key: Optional[str] = field(default=None, repr=False)
    hmac_key: Optional[bytes] = field(default=None, repr=False)
    key_spec: str = DEFAULT_KEY_SPEC
    created_at: Optional[datetime] = None
    last_used_at: Optional[datetime] = None

    @property
    def is_usable(self) -> bool:
        """``True`` once the row names a master key and carries an encrypted
        data key, an HMAC key, and a key spec."""
        return (not _blank(self.master_key_arn) and not _blank(self.encrypted_data_key)
                and bool(self.hmac_key) and not _blank(self.key_spec))

    @classmethod
    def from_row(cls, row: Mapping[str, Any], prefix: str = "") -> KeyMetadata:
        """Build from a ``key_storage`` row whose columns may carry ``prefix``."""
        hmac_key = row.get(f"{prefix}hmac_key")
        return cls(
            id=None if row.get(f"{prefix}id") is None else int(row[f"{prefix}id"]),
            key_id=row.get(f"{prefix}key_id"),
            key_name=row.get(f"{prefix}name"),
            master_key_arn=row.get(f"{prefix}master_key_arn"),
            encrypted_data_key=row.get(f"{prefix}encrypted_data_key"),
            hmac_key=None if hmac_key is None else bytes(hmac_key),
            key_spec=row.get(f"{prefix}key_spec") or DEFAULT_KEY_SPEC,
            created_at=row.get(f"{prefix}created_at"),
            last_used_at=row.get(f"{prefix}last_used_at"),
        )

    def __repr__(self) -> str:
        return (f"KeyMetadata(id={self.id!r}, key_id={self.key_id!r}, key_name={self.key_name!r}, "
                f"master_key_arn={mask_arn(self.master_key_arn)!r}, encrypted_data_key={REDACTED!r}, "
                f"hmac_key={None if self.hmac_key is None else REDACTED!r}, key_spec={self.key_spec!r}, "
                f"created_at={self.created_at!r}, last_used_at={self.last_used_at!r})")

    __str__ = __repr__


@dataclass(frozen=True)
class ColumnEncryptionConfig:
    """One ``encryption_metadata`` row joined to the key it references.

    ``key_metadata`` is ``None`` when the referenced ``key_storage`` row is
    missing. The column still counts as encrypted, so a write fails closed
    instead of storing plaintext.
    """

    table_name: str
    column_name: str
    algorithm: str = EncryptionAlgorithm.DEFAULT
    key_id: Optional[int] = None
    key_metadata: Optional[KeyMetadata] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None

    @property
    def column_identifier(self) -> str:
        """``table.column`` for a message. The names come from the metadata table, so control characters become ``?``."""
        return replace_control_characters(f"{self.table_name}.{self.column_name}")

    @property
    def is_usable(self) -> bool:
        """``True`` when the algorithm is supported and the key row is usable."""
        return (EncryptionAlgorithm.is_supported(self.algorithm)
                and self.key_metadata is not None and self.key_metadata.is_usable)


@dataclass(frozen=True)
class DataKeyReencryptionResult:
    """What a re-encryption of a column did. ``unmatched_primary_keys`` holds the primary keys of the first 100
    values that matched neither ``key_id`` nor one of ``old_key_ids``."""

    table_name: str
    column_name: str
    key_id: int
    old_key_ids: Tuple[int, ...]
    reencrypted_count: int
    already_current_count: int
    unmatched_count: int
    batch_count: int
    unmatched_primary_keys: Tuple[Any, ...] = ()
