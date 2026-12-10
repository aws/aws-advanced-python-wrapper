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

import math
import re
from dataclasses import dataclass
from typing import (TYPE_CHECKING, Any, FrozenSet, Iterable, Optional, Set,
                    Type, TypeVar)

from aws_advanced_python_wrapper.errors import EncryptionConfigError
from aws_advanced_python_wrapper.utils.concurrent import ConcurrentSet
from aws_advanced_python_wrapper.utils.log import Logger
from aws_advanced_python_wrapper.utils.messages import Messages
from aws_advanced_python_wrapper.utils.properties import (WrapperProperties,
                                                          WrapperProperty)

if TYPE_CHECKING:
    from aws_advanced_python_wrapper.utils.properties import Properties

# Schema names cannot be bound as statement parameters, so they are
# interpolated into the plugin's own SQL. Only plain identifiers are accepted,
# which rules out quoting, whitespace, comments, and statement separators.
_SCHEMA_NAME_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

# The region of a KMS key or alias ARN. An alias name (alias/...) or a bare key id names no region.
_KMS_ARN_REGION = re.compile(r"arn:[^:]+:kms:([^:]+):")

logger = Logger(__name__)

# The configuration is built for every connection, so each region mismatch is warned about once.
_warned_region_mismatches: ConcurrentSet[str] = ConcurrentSet()

# The longest name the key management utility puts in its re-encryption SQL; MySQL's limit for most identifiers.
_MAX_IDENTIFIER_LENGTH = 64

T = TypeVar("T", int, float)


def validate_schema_name(name: Any) -> str:
    """Return ``name`` if it is a plain SQL identifier, else raise
    :class:`EncryptionConfigError`."""
    if not isinstance(name, str) or not _SCHEMA_NAME_PATTERN.fullmatch(name):
        raise EncryptionConfigError(
            Messages.get_formatted("EncryptionConfig.InvalidSchemaName", repr(name)))
    return name


def is_valid_identifier(name: Any) -> bool:
    return isinstance(name, str) and len(name) <= _MAX_IDENTIFIER_LENGTH and bool(_SCHEMA_NAME_PATTERN.fullmatch(name))


def _normalize_arns(value: Any) -> FrozenSet[str]:
    """Accept ``None``, a comma-separated string, or an iterable of strings."""
    if value is None:
        return frozenset()
    entries: Iterable[Any] = value.split(",") if isinstance(value, str) else value
    return frozenset(s for s in (str(e).strip() for e in entries) if s)


@dataclass(frozen=True)
class EncryptionConfig:
    """The plugin's configuration, resolved once from the connection
    properties. Build it with :meth:`from_props`; the constructor validates."""

    kms_region: str
    allowed_master_key_arns: FrozenSet[str]
    kms_endpoint: Optional[str]
    metadata_schema: str
    metadata_cache_enabled: bool
    metadata_cache_expiration_sec: float
    metadata_cache_refresh_interval_sec: float
    data_key_cache_enabled: bool
    data_key_cache_max_size: int
    data_key_cache_expiration_sec: float
    key_management_max_retries: int
    key_management_retry_backoff_base_sec: float
    audit_logging_enabled: bool
    return_unverified_data: bool
    fail_on_unmapped_parameter: bool = True

    def __post_init__(self) -> None:
        if not self.kms_region or not self.kms_region.strip():
            raise EncryptionConfigError(Messages.get_formatted(
                "EncryptionConfig.MissingRegion", WrapperProperties.ENCRYPTION_KMS_REGION.name,
                WrapperProperties.ENCRYPTION_ALLOWED_MASTER_KEY_ARNS.name))
        # Normalize here too, so a directly constructed config gets the same
        # exact-match semantics as one built from properties.
        object.__setattr__(self, "allowed_master_key_arns", _normalize_arns(self.allowed_master_key_arns))
        validate_schema_name(self.metadata_schema)

        wp = WrapperProperties
        # Durations must be finite: an infinite interval or TTL reaches
        # Event.wait(), which rejects it and kills the background thread, and
        # an infinite expiry or backoff is never what was meant.
        self._require(_finite(self.metadata_cache_expiration_sec) and self.metadata_cache_expiration_sec > 0,
                      wp.ENCRYPTION_METADATA_CACHE_EXPIRATION_SEC, "a finite number > 0")
        self._require(_finite(self.metadata_cache_refresh_interval_sec) and self.metadata_cache_refresh_interval_sec >= 0,
                      wp.ENCRYPTION_METADATA_CACHE_REFRESH_INTERVAL_SEC, "a finite number >= 0")
        self._require(self.data_key_cache_max_size > 0, wp.ENCRYPTION_DATA_KEY_CACHE_MAX_SIZE, "> 0")
        self._require(_finite(self.data_key_cache_expiration_sec) and self.data_key_cache_expiration_sec > 0,
                      wp.ENCRYPTION_DATA_KEY_CACHE_EXPIRATION_SEC, "a finite number > 0")
        self._require(self.key_management_max_retries >= 0, wp.ENCRYPTION_KEY_MANAGEMENT_MAX_RETRIES, ">= 0")
        self._require(_finite(self.key_management_retry_backoff_base_sec)
                      and self.key_management_retry_backoff_base_sec > 0,
                      wp.ENCRYPTION_KEY_MANAGEMENT_RETRY_BACKOFF_BASE_SEC, "a finite number > 0")

    @classmethod
    def from_props(cls, props: Properties, *, require_allowed_master_keys: bool = True) -> EncryptionConfig:
        """Build the configuration from connection properties.

        :param require_allowed_master_keys: the plugin refuses to run without
            ``encryption_allowed_master_key_arns``. Only administrative setup
            code that builds a config for :class:`KeyManagementUtility` should
            pass ``False``, so a new master key can be created and used in the
            same setup script.
        :raises EncryptionConfigError: if a value is missing or out of range.
        """
        wp = WrapperProperties
        # Read directly: the value may be a list, which WrapperProperty.get
        # (typed Optional[str]) does not model.
        allowed_master_key_arns = _normalize_arns(props.get(wp.ENCRYPTION_ALLOWED_MASTER_KEY_ARNS.name))
        config = cls(
            kms_region=_kms_region(_stripped(wp.ENCRYPTION_KMS_REGION.get(props)), allowed_master_key_arns),
            kms_endpoint=wp.ENCRYPTION_KMS_ENDPOINT.get(props),
            allowed_master_key_arns=allowed_master_key_arns,
            metadata_schema=wp.ENCRYPTION_METADATA_SCHEMA.get(props) or "",
            metadata_cache_enabled=wp.ENCRYPTION_METADATA_CACHE_ENABLED.get_bool(props),
            metadata_cache_expiration_sec=_number(wp.ENCRYPTION_METADATA_CACHE_EXPIRATION_SEC, props, float),
            metadata_cache_refresh_interval_sec=_number(wp.ENCRYPTION_METADATA_CACHE_REFRESH_INTERVAL_SEC, props, float),
            data_key_cache_enabled=wp.ENCRYPTION_DATA_KEY_CACHE_ENABLED.get_bool(props),
            data_key_cache_max_size=_number(wp.ENCRYPTION_DATA_KEY_CACHE_MAX_SIZE, props, int),
            data_key_cache_expiration_sec=_number(wp.ENCRYPTION_DATA_KEY_CACHE_EXPIRATION_SEC, props, float),
            key_management_max_retries=_number(wp.ENCRYPTION_KEY_MANAGEMENT_MAX_RETRIES, props, int),
            key_management_retry_backoff_base_sec=_number(
                wp.ENCRYPTION_KEY_MANAGEMENT_RETRY_BACKOFF_BASE_SEC, props, float),
            audit_logging_enabled=wp.ENCRYPTION_AUDIT_LOGGING_ENABLED.get_bool(props),
            return_unverified_data=wp.ENCRYPTION_RETURN_UNVERIFIED_DATA.get_bool(props),
            fail_on_unmapped_parameter=wp.ENCRYPTION_FAIL_ON_UNMAPPED_PARAMETER.get_bool(props),
        )

        if require_allowed_master_keys and not config.restricts_master_keys:
            raise EncryptionConfigError(
                Messages.get_formatted("EncryptionConfig.MissingAllowedMasterKeys",
                                       wp.ENCRYPTION_ALLOWED_MASTER_KEY_ARNS.name))
        return config

    @property
    def restricts_master_keys(self) -> bool:
        """``True`` when only the listed master keys may be used."""
        return bool(self.allowed_master_key_arns)

    @property
    def background_refresh_enabled(self) -> bool:
        return self.metadata_cache_enabled and self.metadata_cache_refresh_interval_sec > 0

    def is_master_key_allowed(self, master_key_arn: Optional[str]) -> bool:
        """Exact-match check against the allow-list. With no allow-list
        configured (administrative use only) every key is allowed."""
        if not self.restricts_master_keys:
            return True
        return master_key_arn is not None and master_key_arn in self.allowed_master_key_arns

    @staticmethod
    def _require(condition: bool, prop: WrapperProperty, requirement: str) -> None:
        if not condition:
            raise EncryptionConfigError(Messages.get_formatted("EncryptionConfig.OutOfRange", prop.name, requirement))


def _kms_region(region: str, allowed_master_key_arns: FrozenSet[str]) -> str:
    """``region`` when it is set, else the one region of the KMS key and alias ARNs in the allow-list."""
    arn_regions: Set[str] = set()
    for arn in allowed_master_key_arns:
        match = _KMS_ARN_REGION.match(arn)
        if match is not None:
            arn_regions.add(match[1])
    wp = WrapperProperties
    if region:
        others = ", ".join(sorted(arn_regions - {region}))
        # Reported, not refused: an unused leftover, or a multi-region key's replica listed for a deployment in
        # another region, doesn't stop this one from working.
        if others and f"{region} {others}" not in _warned_region_mismatches:
            _warned_region_mismatches.add(f"{region} {others}")
            logger.warning("EncryptionConfig.RegionMismatch", wp.ENCRYPTION_KMS_REGION.name, region,
                           wp.ENCRYPTION_ALLOWED_MASTER_KEY_ARNS.name, others, region)
        return region
    if len(arn_regions) > 1:
        raise EncryptionConfigError(Messages.get_formatted(
            "EncryptionConfig.AmbiguousRegion", wp.ENCRYPTION_ALLOWED_MASTER_KEY_ARNS.name, wp.ENCRYPTION_KMS_REGION.name))
    return next(iter(arn_regions), "")


def _stripped(value: Optional[str]) -> str:
    return (value or "").strip()


def _finite(value: float) -> bool:
    return isinstance(value, (int, float)) and math.isfinite(value)


def _number(prop: WrapperProperty, props: Properties, kind: Type[T]) -> T:
    """Read a numeric property, naming it if the value is not a number.
    Property values are configuration, not secrets, so chaining is fine."""
    value = props.get(prop.name)
    # int() drops the fraction, so 1.5 would become 1 without an error.
    if kind is int and isinstance(value, float) and not value.is_integer():
        raise EncryptionConfigError(Messages.get_formatted("EncryptionConfig.InvalidValue", prop.name, value))
    try:
        return prop.get_type(props, kind)
    except (TypeError, ValueError) as e:
        raise EncryptionConfigError(Messages.get_formatted("EncryptionConfig.InvalidValue", prop.name, e)) from e
