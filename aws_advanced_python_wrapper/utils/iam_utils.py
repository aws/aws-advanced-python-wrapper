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

import base64
import hashlib
import hmac
import secrets
import warnings
from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, Optional, Sequence

from aws_advanced_python_wrapper.aws_credentials_manager import \
    AwsCredentialsManager
from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.utils.log import Logger
from aws_advanced_python_wrapper.utils.messages import Messages
from aws_advanced_python_wrapper.utils.rds_url_type import RdsUrlType
from aws_advanced_python_wrapper.utils.rds_utils import RdsUtils
from aws_advanced_python_wrapper.utils.telemetry.telemetry import \
    TelemetryTraceLevel

if TYPE_CHECKING:
    from aws_advanced_python_wrapper.hostinfo import HostInfo
    from aws_advanced_python_wrapper.plugin_service import PluginService
    from boto3 import Session

from aws_advanced_python_wrapper.utils.properties import (Properties,
                                                          WrapperProperties)

logger = Logger(__name__)

_CACHE_KEY_HMAC_SECRET = secrets.token_bytes(32)


class IamAuthUtils:
    NO_CREDENTIALS = "none"

    CACHE_KEY_SCOPE_IAM = "iam"
    CACHE_KEY_SCOPE_FEDERATED_AUTH = "federatedAuth"
    CACHE_KEY_SCOPE_OKTA = "okta"

    @staticmethod
    def get_iam_host(props: Properties, host_info: HostInfo):
        host = WrapperProperties.IAM_HOST.get(props) if WrapperProperties.IAM_HOST.get(props) else host_info.host
        IamAuthUtils.validate_iam_host(host)
        return host

    @staticmethod
    def validate_iam_host(host: str | None):
        if host is None:
            raise AwsWrapperError(Messages.get_formatted("IamAuthPlugin.InvalidHost", "[No host provided]"))

        utils = RdsUtils()
        rds_type = utils.identify_rds_type(host)
        if rds_type == RdsUrlType.OTHER or rds_type == RdsUrlType.IP_ADDRESS:
            raise AwsWrapperError(Messages.get_formatted("IamAuthPlugin.InvalidHost", host))

    @staticmethod
    def get_port(props: Properties, host_info: HostInfo, dialect_default_port: int) -> int:
        default_port: int = WrapperProperties.IAM_DEFAULT_PORT.get_int(props)
        if default_port > 0:
            return default_port

        if host_info.is_port_specified():
            return host_info.port

        return dialect_default_port

    @staticmethod
    def get_cache_key(user: Optional[str], hostname: Optional[str], port: int, region: Optional[str]) -> str:
        """Builds a token cache key that is not scoped to a signing identity.

        .. deprecated::
            A token cached under this key can be served to a connection that signs with different
            credentials, which the token was never generated for. Use
            :meth:`get_identity_cache_key` instead.
        """
        warnings.warn(
            "IamAuthUtils.get_cache_key does not scope a cached token to the identity that signed it; "
            "use IamAuthUtils.get_identity_cache_key",
            DeprecationWarning,
            stacklevel=2)
        return f"{region}:{hostname}:{port}:{user}"

    @staticmethod
    def get_identity_cache_key(
            scope: str,
            identity: Sequence[Any],
            user: Optional[str],
            hostname: Optional[str],
            port: int,
            region: Optional[str]) -> str:
        """Builds an authentication token cache key that is scoped to the identity that signs the token.

        A token is only valid for the AWS identity that signed it. Two connections that target the same
        region, host, port and database user but sign with different identities, for example different
        AWS credentials or different federated users or roles, must not share a cached token, because
        each token is only accepted for the identity it was generated for.

        :param scope: the plugin that owns the token, so that two plugins never share an entry.
        :param identity: the components that identify the signing identity, as configured for the connection.
        :param user: the database user.
        :param hostname: the host the token is generated for.
        :param port: the port the token is generated for.
        :param region: the region the token is generated for.
        :return: the cache key.
        """
        components = [IamAuthUtils._escape_cache_key_component(scope),
                      str(region),
                      IamAuthUtils._escape_cache_key_component(hostname),
                      str(port),
                      IamAuthUtils._escape_cache_key_component(user)]
        components.extend(IamAuthUtils._escape_cache_key_component(component) for component in identity)
        return ":".join(components)

    @staticmethod
    def _escape_cache_key_component(component: Any) -> str:
        if component is None:
            return ""
        return str(component).replace("\\", "\\\\").replace(":", "\\:")

    @staticmethod
    def get_credentials_identity(
            access_key_id: Optional[str],
            secret_access_key: Optional[str],
            session_token: Optional[str]) -> str:
        """Returns a value that identifies the given AWS credentials, for use as a cache key component.

        It covers the access key id, the secret access key and, for temporary credentials, the session
        token, so it changes whenever different credentials are used, for example after the profile in
        the credentials file is edited, or when temporary credentials are refreshed. The secret is
        included because the access key id alone is not secret: without it, a connection presenting the
        right access key id and a wrong secret would be handed a token signed with the real secret.
        The values go through an HMAC, so none of them is kept in the cache key.
        """
        mac = hmac.new(_CACHE_KEY_HMAC_SECRET, digestmod=hashlib.sha256)
        mac.update((access_key_id or "").encode("utf-8"))
        mac.update(b"\0")
        mac.update((secret_access_key or "").encode("utf-8"))
        if session_token:
            mac.update(b"\0")
            mac.update(session_token.encode("utf-8"))
        return base64.b64encode(mac.digest()).decode("ascii")

    @staticmethod
    def hash_cache_key_secret(secret: Optional[str]) -> Optional[str]:
        """Hashes a secret cache key component, such as a password, so it can be part of the key
        without being kept in it."""
        if secret is None:
            return None
        mac = hmac.new(_CACHE_KEY_HMAC_SECRET, secret.encode("utf-8"), hashlib.sha256)
        return base64.b64encode(mac.digest()).decode("ascii")

    @staticmethod
    def get_session_credentials_identity(session: Session) -> str:
        """The identity of the credentials the given session currently resolves to.

        The credentials are read here rather than at signing time so that the key and the signature
        describe the same credentials even if the session refreshes in between. A session that
        resolves none gets :data:`NO_CREDENTIALS`: there is nothing to tell one such session from
        another, and what they produce is not signed with anyone's credentials.
        """
        credentials = session.get_credentials()
        if credentials is None:
            return IamAuthUtils.NO_CREDENTIALS
        frozen = credentials.get_frozen_credentials()
        return IamAuthUtils.get_credentials_identity(frozen.access_key, frozen.secret_key, frozen.token)

    @staticmethod
    def get_credentials_dict_identity(credentials: Optional[Dict[str, str]]) -> str:
        """The identity of credentials held as the dict shape the STS clients return."""
        if credentials is None:
            return IamAuthUtils.NO_CREDENTIALS
        return IamAuthUtils.get_credentials_identity(
            credentials.get("AccessKeyId"),
            credentials.get("SecretAccessKey"),
            credentials.get("SessionToken"))

    @staticmethod
    def generate_authentication_token(
            plugin_service: PluginService,
            user: Optional[str],
            host_name: Optional[str],
            port: Optional[int],
            region: Optional[str],
            client_session: Session,
            credentials: Optional[Dict[str, str]] = None) -> str:
        telemetry_factory = plugin_service.get_telemetry_factory()
        context = telemetry_factory.open_telemetry_context("fetch authentication token", TelemetryTraceLevel.NESTED)

        try:
            if credentials is not None:
                client = client_session.client(
                    'rds',
                    region_name=region,
                    aws_access_key_id=credentials.get('AccessKeyId'),
                    aws_secret_access_key=credentials.get('SecretAccessKey'),
                    aws_session_token=credentials.get('SessionToken')
                )
            else:
                client = AwsCredentialsManager.get_client("rds", client_session, host_name, region)

            token = client.generate_db_auth_token(
                DBHostname=host_name,
                Port=port,
                DBUsername=user
            )

            client.close()

            logger.debug("IamAuthUtils.GeneratedNewAuthToken")
            return token
        except Exception as ex:
            if context is not None:
                context.set_success(False)
                context.set_exception(ex)
            raise ex
        finally:
            if context is not None:
                context.close_context()


class TokenInfo:
    @property
    def token(self):
        return self._token

    @property
    def expiration(self):
        return self._expiration

    def __init__(self, token: str, expiration: datetime):
        self._token = token
        self._expiration = expiration

    def is_expired(self) -> bool:
        return datetime.now() > self._expiration
