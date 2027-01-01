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

from typing import Any, Dict, Optional, Type, TypeVar
from urllib.parse import unquote

from aws_advanced_python_wrapper.errors import AwsWrapperError
from aws_advanced_python_wrapper.utils.messages import Messages


class Properties(Dict[str, Any]):
    def __repr__(self) -> str:
        return dict.__repr__(PropertiesUtils.mask_properties(self))

    def put_if_absent(self, key: str, value: Any):
        if self.get(key) is None:
            self[key] = value


T = TypeVar('T')


class WrapperProperty:
    def __init__(
        self, name: str, description: str, default_value: Optional[Any] = None
    ):
        self.name = name
        self.default_value = default_value
        self.description = description

    def __str__(self):
        return f"WrapperProperty(name={self.name}, default_value={self.default_value})"

    def get(self, props: Properties, return_default: bool = True) -> Optional[str]:
        """Retrieve this property's value from the given properties.

        :param props: the :class:`Properties` collection to read the value from.
        :param return_default: if ``True``, fall back to this property's
            ``default_value`` when the property is not present in ``props``.
            If ``False``, the default value is ignored.
        :return: the property's value, the default value when missing and
            ``return_default`` is ``True``, or ``None`` if the property is
            absent and no default applies.
        """
        if self.default_value and return_default:
            return props.get(self.name, self.default_value)
        return props.get(self.name)

    def get_type(self, props: Properties, type_class: Type[T]) -> T:
        # Runtime dispatch by ``type_class``: mypy can't prove that the
        # concrete returned value matches the generic T, so narrow each
        # branch's suppression to [return-value] rather than a bare
        # ``# type: ignore`` -- that way new type errors elsewhere in
        # the function still get surfaced.
        value = props.get(self.name, self.default_value) if self.default_value else props.get(self.name)
        if value is None:
            if type_class == int:
                return -1  # type: ignore[return-value]
            elif type_class == float:
                return -1.0  # type: ignore[return-value]
            elif type_class == bool:
                return False  # type: ignore[return-value]
            else:
                return None  # type: ignore[return-value]
        if type_class == bool:
            if isinstance(value, bool):
                return value  # type: ignore[return-value]
            return value.lower() == "true" if isinstance(value, str) else bool(value)  # type: ignore[return-value]
        return type_class(value)  # type: ignore[call-arg]

    def get_int(self, props: Properties) -> int:
        return self.get_type(props, int)

    def get_float(self, props: Properties) -> float:
        return self.get_type(props, float)

    def get_bool(self, props: Properties) -> bool:
        return self.get_type(props, bool)

    def set(self, props: Properties, value: Any):
        props[self.name] = value


class WrapperProperties:
    DEFAULT_PLUGINS = "initial_connection,aurora_connection_tracker,failover_v2,host_monitoring_v2"
    MYSQL_CONNECTOR_DEFAULT_PLUGINS = "initial_connection,aurora_connection_tracker,failover_v2"
    _DEFAULT_TOKEN_EXPIRATION_SEC = 15 * 60

    PROFILE_NAME = WrapperProperty(
        "profile_name", "Driver configuration profile name", None
    )
    PLUGINS = WrapperProperty(
        "plugins", "Comma separated list of connection plugin codes", DEFAULT_PLUGINS
    )
    USER = WrapperProperty("user", "Driver user name")
    PASSWORD = WrapperProperty("password", "Driver password")
    DATABASE = WrapperProperty("database", "Driver database name")

    CONNECT_TIMEOUT_SEC = WrapperProperty(
        "connect_timeout",
        "Max number of seconds to wait for a connection to be established before timing out.",
    )
    SOCKET_TIMEOUT_SEC = WrapperProperty(
        "socket_timeout",
        "Max number of seconds to wait for a SQL query to complete before timing out.",
    )
    TCP_KEEPALIVE = WrapperProperty(
        "tcp_keepalive", "Enable TCP keepalive functionality."
    )
    TCP_KEEPALIVE_TIME_SEC = WrapperProperty(
        "tcp_keepalive_time",
        "Number of seconds to wait before sending an initial keepalive probe.",
    )
    TCP_KEEPALIVE_INTERVAL_SEC = WrapperProperty(
        "tcp_keepalive_interval",
        "Number of seconds to wait before sending additional keepalive probes after the initial probe has been sent.",
    )
    TCP_KEEPALIVE_PROBES = WrapperProperty(
        "tcp_keepalive_probes",
        "Number of keepalive probes to send before concluding that the connection is invalid.",
    )
    TRANSFER_SESSION_STATE_ON_SWITCH = WrapperProperty(
        "transfer_session_state_on_switch",
        "Enables session state transfer to a new connection",
        True,
    )
    RESET_SESSION_STATE_ON_CLOSE = WrapperProperty(
        "reset_session_state_on_close",
        "Enables to reset connection session state before closing it.",
        True,
    )
    ROLLBACK_ON_SWITCH = WrapperProperty(
        "rollback_on_switch",
        "Enables to rollback a current transaction being in progress when switching to a new connection.",
        True,
    )

    # RdsHostListProvider
    TOPOLOGY_REFRESH_MS = WrapperProperty(
        "topology_refresh_ms",
        """Cluster topology refresh rate in milliseconds. The cached topology for the cluster will be invalidated after the
        specified time, after which it will be updated during the next interaction with the connection.""",
        30_000,
    )
    CLUSTER_ID = WrapperProperty(
        "cluster_id",
        """A unique identifier for the cluster. Connections with the same cluster id share a cluster topology cache. If
        unspecified, cluster id will be '1'.""",
        "1",
    )
    CLUSTER_INSTANCE_HOST_PATTERN = WrapperProperty(
        "cluster_instance_host_pattern",
        """The cluster instance DNS pattern that will be used to build a complete instance endpoint. A "?" character in
        this pattern should be used as a placeholder for cluster instance names. This pattern is required to be
        specified for IP address or custom domain connections to AWS RDS clusters. Otherwise, if unspecified, the
        pattern will be automatically created for AWS RDS clusters.""",
    )
    GLOBAL_CLUSTER_INSTANCE_HOST_PATTERNS = WrapperProperty(
        "global_cluster_instance_host_patterns",
        """Comma-separated list of the cluster instance DNS patterns that will be used to build complete instance
        endpoints. A "?" character in these patterns should be used as a placeholder for cluster instance names.
        This parameter is required for Global Aurora Databases. Each region in the Global Aurora Database should be
        specified in the list in the format: region:host:port or region:host.""",
    )

    AWS_PROFILE = WrapperProperty(
        "aws_profile", "Name of the AWS Profile to use for AWS authentication."
    )

    IAM_HOST = WrapperProperty(
        "iam_host", "Overrides the host that is used to generate the IAM token."
    )
    IAM_DEFAULT_PORT = WrapperProperty(
        "iam_default_port",
        "Overrides default port that is used to generate the IAM token.",
    )
    IAM_REGION = WrapperProperty(
        "iam_region", "Overrides AWS region that is used to generate the IAM token."
    )
    IAM_EXPIRATION = WrapperProperty(
        "iam_expiration",
        "IAM token cache expiration in seconds",
        _DEFAULT_TOKEN_EXPIRATION_SEC,
    )
    SECRETS_MANAGER_SECRET_ID = WrapperProperty(
        "secrets_manager_secret_id", "The name or the ARN of the secret to retrieve."
    )
    SECRETS_MANAGER_SECRET_USERNAME_KEY = WrapperProperty(
        "secrets_manager_secret_username_key",
        "The key of the secret to retrieve, which contains the username.",
        "username",
    )
    SECRETS_MANAGER_SECRET_PASSWORD_KEY = WrapperProperty(
        "secrets_manager_secret_password_key",
        "The key of the secret to retrieve, which contains the password.",
        "password",
    )
    SECRETS_MANAGER_REGION = WrapperProperty(
        "secrets_manager_region", "The region of the secret to retrieve.", "us-east-1"
    )
    SECRETS_MANAGER_ENDPOINT = WrapperProperty(
        "secrets_manager_endpoint", "The endpoint of the secret to retrieve."
    )
    SECRETS_MANAGER_EXPIRATION = WrapperProperty(
        "secrets_manager_expiration",
        "Secret cache expiration in seconds",
        60 * 60 * 24 * 365,
    )

    # KMS encryption plugin.
    ENCRYPTION_KMS_REGION = WrapperProperty(
        "encryption_kms_region",
        "AWS region for KMS calls made by the kms_encryption plugin. Falls back to the AWS_REGION, then "
        "AWS_DEFAULT_REGION environment variable; the connection is rejected if none is set.",
    )
    ENCRYPTION_KMS_ENDPOINT = WrapperProperty(
        "encryption_kms_endpoint", "Endpoint URL override for KMS."
    )
    ENCRYPTION_ALLOWED_MASTER_KEY_ARNS = WrapperProperty(
        "encryption_allowed_master_key_arns",
        "The KMS master keys the kms_encryption plugin may use, as a comma-separated string or a list. Required by "
        "the plugin. Each entry must match a key_storage.master_key_arn value exactly; a data key naming any other "
        "master key, or none, is refused before KMS is called.",
    )
    ENCRYPTION_METADATA_SCHEMA = WrapperProperty(
        "encryption_metadata_schema",
        "Schema (database, on MySQL) holding the encryption_metadata and key_storage tables.",
        "encrypt",
    )
    ENCRYPTION_METADATA_CACHE_ENABLED = WrapperProperty(
        "encryption_metadata_cache_enabled",
        "Cache the kms_encryption metadata in memory instead of querying it per statement.",
        True,
    )
    ENCRYPTION_METADATA_CACHE_EXPIRATION_SEC = WrapperProperty(
        "encryption_metadata_cache_expiration_sec",
        "How long cached kms_encryption metadata stays valid, in seconds.",
        3600.0,
    )
    ENCRYPTION_METADATA_CACHE_REFRESH_INTERVAL_SEC = WrapperProperty(
        "encryption_metadata_cache_refresh_interval_sec",
        "How often the kms_encryption metadata is refreshed in the background, in seconds. 0 disables it.",
        300.0,
    )
    ENCRYPTION_DATA_KEY_CACHE_ENABLED = WrapperProperty(
        "encryption_data_key_cache_enabled",
        "Cache decrypted data keys in memory to avoid a KMS Decrypt call for every encrypted value written or read.",
        True,
    )
    ENCRYPTION_DATA_KEY_CACHE_MAX_SIZE = WrapperProperty(
        "encryption_data_key_cache_max_size",
        "Maximum number of decrypted data keys held in memory.",
        1000,
    )
    ENCRYPTION_DATA_KEY_CACHE_EXPIRATION_SEC = WrapperProperty(
        "encryption_data_key_cache_expiration_sec",
        "How long a decrypted data key stays cached, in seconds.",
        300.0,
    )
    ENCRYPTION_KEY_MANAGEMENT_MAX_RETRIES = WrapperProperty(
        "encryption_key_management_max_retries",
        "Maximum number of retries for throttled or failed KMS calls. Creating a master key is retried only "
        "when KMS did not act on the request.",
        3,
    )
    ENCRYPTION_KEY_MANAGEMENT_RETRY_BACKOFF_BASE_SEC = WrapperProperty(
        "encryption_key_management_retry_backoff_base_sec",
        "Base delay in seconds for the exponential backoff between KMS retries.",
        0.1,
    )
    ENCRYPTION_AUDIT_LOGGING_ENABLED = WrapperProperty(
        "encryption_audit_logging_enabled",
        "Accepted by the kms_encryption plugin, which writes no audit records; when True, the plugin logs one "
        "warning per connection saying so.",
        False,
    )
    ENCRYPTION_RETURN_UNVERIFIED_DATA = WrapperProperty(
        "encryption_return_unverified_data",
        "Do not enable in production. On read, return a value as stored instead of raising when it cannot be "
        "confirmed to be this column's encrypted data: too short to be a payload, or a failed HMAC. Intended "
        "only for reading data written before the column was encrypted (used by the kms_encryption plugin).",
        False,
    )
    ENCRYPTION_FAIL_ON_UNMAPPED_PARAMETER = WrapperProperty(
        "encryption_fail_on_unmapped_parameter",
        "Refuse a statement with parameters on a table with encrypted columns when the kms_encryption plugin can't pair "
        "each parameter with its column, such as an INSERT without a column list. False runs it unchanged, with a "
        "warning when it writes; a COPY the plugin can't parse that can write the table is still refused.",
        True,
    )

    DIALECT = WrapperProperty(
        "wrapper_dialect", "A unique identifier for the supported database dialect."
    )
    AUXILIARY_QUERY_TIMEOUT_SEC = WrapperProperty(
        "auxiliary_query_timeout_sec",
        """Network timeout, in seconds, used for auxiliary queries to the database.
        This timeout applies to queries executed by the wrapper driver to gain info about the connected database.
        It does not apply to queries requested by the driver client.""",
        5,
    )

    # HostMonitoringPlugin
    FAILURE_DETECTION_ENABLED = WrapperProperty(
        "failure_detection_enabled",
        "Enable failure detection logic in the HostMonitoringPlugin.",
        True,
    )
    FAILURE_DETECTION_TIME_MS = WrapperProperty(
        "failure_detection_time_ms",
        "Interval in milliseconds between sending SQL to the server and the first connection check.",
        30_000,
    )
    FAILURE_DETECTION_INTERVAL_MS = WrapperProperty(
        "failure_detection_interval_ms",
        "Interval in milliseconds between consecutive connection checks.",
        5_000,
    )
    FAILURE_DETECTION_COUNT = WrapperProperty(
        "failure_detection_count",
        "Number of failed connection checks before considering the database host unavailable.",
        3,
    )
    MONITOR_DISPOSAL_TIME_MS = WrapperProperty(
        "monitor_disposal_time_ms",
        "Interval in milliseconds after which a monitor should be considered inactive and marked for disposal.",
        600_000,
    )  # 10 minutes

    # Failover
    ENABLE_FAILOVER = WrapperProperty(
        "enable_failover", "Enable/disable cluster-aware failover logic", True
    )
    FAILOVER_MODE = WrapperProperty(
        "failover_mode",
        "Decide which host role (writer, reader, or either) to connect to during failover.",
    )
    FAILOVER_TIMEOUT_SEC = WrapperProperty(
        "failover_timeout_sec",
        "Maximum allowed time in seconds for the failover process.",
        300,
    )  # 5 minutes
    FAILOVER_CLUSTER_TOPOLOGY_REFRESH_RATE_SEC = WrapperProperty(
        "failover_cluster_topology_refresh_rate_sec",
        """Cluster topology refresh rate in seconds during a writer failover process.
        During the writer failover process,
        cluster topology may be refreshed at a faster pace than normal to speed up discovery of the newly promoted writer.""",
        2,
    )
    FAILOVER_WRITER_RECONNECT_INTERVAL_SEC = WrapperProperty(
        "failover_writer_reconnect_interval_sec",
        "Interval of time in seconds to wait between attempts to reconnect to a failed writer during a writer failover process.",
        2,
    )
    FAILOVER_READER_CONNECT_TIMEOUT_SEC = WrapperProperty(
        "failover_reader_connect_timeout_sec",
        "Reader connection attempt timeout in seconds during a reader failover process.",
        30,
    )
    PRESERVE_DRIVER_EXCEPTION_TYPE = WrapperProperty(
        "preserve_driver_exception_type",
        """Re-raise a target driver exception unchanged when it does not trigger a connection switch,
        instead of replacing it with an AwsWrapperError. The driver's exception class is what SQLAlchemy,
        Django and similar libraries use to classify a failure, so preserving it keeps a duplicate key
        reaching the application as an integrity error rather than a generic database error.""",
        False,
    )

    # Failover2Plugin properties
    FAILOVER_READER_HOST_SELECTOR_STRATEGY = WrapperProperty(
        "failover_reader_host_selector_strategy",
        "The strategy that should be used to select a new reader host while opening a new connection.",
        "random")
    ENABLE_CONNECT_FAILOVER = WrapperProperty(
        "enable_connect_failover",
        "Enable/disable cluster-aware failover if the initial connection to the database fails due to a network exception.",
        False)

    # GdbFailoverPlugin properties
    FAILOVER_HOME_REGION = WrapperProperty(
        "failover_home_region",
        """Defines the home region for Global Database failover. Examples: 'us-west-2', 'us-east-1'.
        If omitted, the value is parsed from the connection url when the endpoint includes a region.
        This parameter is required when connecting using an IP address, custom domain, or Global Database
        endpoint that has no region.""")
    ACTIVE_HOME_FAILOVER_MODE = WrapperProperty(
        "active_home_failover_mode",
        """The failover mode to use when the Global Database primary region is the home region.
        Possible values: strict-writer, strict-home-reader, strict-out-of-home-reader, strict-any-reader,
        home-reader-or-writer, out-of-home-reader-or-writer, any-reader-or-writer. If omitted, the default
        depends on the connection url (strict-writer for a writer/global writer cluster endpoint, otherwise
        home-reader-or-writer).""")
    INACTIVE_HOME_FAILOVER_MODE = WrapperProperty(
        "inactive_home_failover_mode",
        """The failover mode to use when the Global Database primary region is not the home region.
        Possible values are the same as for active_home_failover_mode. If omitted, the default depends on
        the connection url (strict-writer for a writer/global writer cluster endpoint, otherwise
        home-reader-or-writer).""")

    # ClusterTopologyMonitor properties
    CLUSTER_TOPOLOGY_HIGH_REFRESH_RATE_MS = WrapperProperty(
        "cluster_topology_high_refresh_rate_ms",
        "Cluster topology high refresh rate in milliseconds.",
        100)

    # CustomEndpointPlugin
    CUSTOM_ENDPOINT_INFO_REFRESH_RATE_MS = WrapperProperty(
        "custom_endpoint_info_refresh_rate_ms",
        "Controls how frequently custom endpoint monitors fetch custom endpoint info, in milliseconds.",
        30_000,
    )
    CUSTOM_ENDPOINT_IDLE_MONITOR_EXPIRATION_MS = WrapperProperty(
        "custom_endpoint_idle_monitor_expiration_ms",
        "Controls how long a monitor should run without use before expiring and being removed, in milliseconds.",
        900_000,
    )  # 15 minutes
    WAIT_FOR_CUSTOM_ENDPOINT_INFO = WrapperProperty(
        "wait_for_custom_endpoint_info",
        """Controls whether to wait for custom endpoint info to become available before connecting or executing a
        method. Waiting is only necessary if a connection to a given custom endpoint has not been opened or used
        recently. Note that disabling this may result in occasional connections to instances outside of the custom
        endpoint.""",
        True,
    )
    WAIT_FOR_CUSTOM_ENDPOINT_INFO_TIMEOUT_MS = WrapperProperty(
        "wait_for_custom_endpoint_info_timeout_ms",
        """Controls the maximum amount of time that the plugin will wait for custom endpoint info to be made
        available by the custom endpoint monitor, in milliseconds.""",
        5_000,
    )

    # ConnectionLifetimePlugin
    CONNECTION_LIFETIME_MS = WrapperProperty(
        "connection_lifetime_ms",
        """Maximum lifetime of a physical connection, in milliseconds. Required by the connection_lifetime
        plugin, and must be at least 1.""",
    )
    CONNECTION_LIFETIME_ACTION = WrapperProperty(
        "connection_lifetime_action",
        """Action to take once a physical connection reaches its configured lifetime. Supported values are
        'close' and 'reconnect'.""",
        "reconnect",
    )

    # Host Availability Strategy
    DEFAULT_HOST_AVAILABILITY_STRATEGY = WrapperProperty(
        "default_host_availability_strategy",
        "An override for specifying the default host availability change strategy.",
        "",
    )

    HOST_AVAILABILITY_STRATEGY_MAX_RETRIES = WrapperProperty(
        "host_availability_strategy_max_retries",
        "Max number of retries for checking a host's availability.",
        "5",
    )

    HOST_AVAILABILITY_STRATEGY_INITIAL_BACKOFF_TIME = WrapperProperty(
        "host_availability_strategy_initial_backoff_time",
        "The initial backoff time in seconds.",
        "30",
    )

    # Driver Dialect
    DRIVER_DIALECT = WrapperProperty(
        "wrapper_driver_dialect", "A unique identifier for the target driver dialect."
    )

    # Read/Write Splitting
    READER_HOST_SELECTOR_STRATEGY = WrapperProperty(
        "reader_host_selector_strategy",
        "The strategy that should be used to select a new reader host.",
        "random",
    )

    # Plugin Sorting
    AUTO_SORT_PLUGIN_ORDER = WrapperProperty(
        "auto_sort_wrapper_plugin_order",
        "This flag is enabled by default, meaning that the plugins order will be automatically adjusted. "
        "Disable it at your own risk or if you really need plugins to be executed in a particular order.",
        True,
    )

    # Host Selector
    ROUND_ROBIN_DEFAULT_WEIGHT = WrapperProperty(
        "round_robin_default_weight",
        "The default weight for any hosts that have not been "
        + "configured with the `round_robin_host_weight_pairs` parameter.",
        1,
    )

    ROUND_ROBIN_HOST_WEIGHT_PAIRS = WrapperProperty(
        "round_robin_host_weight_pairs",
        "Comma separated list of database host-weight pairs in the format of `<host>:<weight>`.",
        "",
    )

    WEIGHTED_RANDOM_DEFAULT_WEIGHT = WrapperProperty(
        "weighted_random_default_weight",
        "The default weight for any hosts that have not been "
        + "configured with the `weighted_random_host_weight_pairs` parameter.",
        1,
    )

    WEIGHTED_RANDOM_HOST_WEIGHT_PAIRS = WrapperProperty(
        "weighted_random_host_weight_pairs",
        "Comma separated list of database host-weight pairs in the format of `<host>:<weight>`.",
        "",
    )

    # Federated Auth Plugin
    IDP_ENDPOINT = WrapperProperty(
        "idp_endpoint", "The hosting URL of the Identity Provider", None
    )

    IDP_PORT = WrapperProperty(
        "idp_port", "The hosting port of the Identity Provider", 443
    )

    RELAYING_PARTY_ID = WrapperProperty(
        "rp_identifier", "The relaying party identifier", "urn:amazon:webservices"
    )

    IAM_ROLE_ARN = WrapperProperty(
        "iam_role_arn", "The ARN of the IAM Role that is to be assumed.", None
    )

    IAM_IDP_ARN = WrapperProperty(
        "iam_idp_arn", "The ARN of the Identity Provider", None
    )

    IAM_TOKEN_EXPIRATION = WrapperProperty(
        "iam_token_expiration", "IAM token cache expiration in seconds", 15 * 60 - 30
    )

    IDP_USERNAME = WrapperProperty("idp_username", "The federated user name", None)

    IDP_PASSWORD = WrapperProperty("idp_password", "The federated user password", None)

    HTTP_REQUEST_TIMEOUT = WrapperProperty(
        "http_request_connect_timeout",
        "The timeout value in seconds to send the HTTP request data used by the FederatedAuthPlugin",
        60,
    )

    SSL_SECURE = WrapperProperty(
        "ssl_secure",
        "Whether the SSL session is to be secure and the server's certificates will be verified."
        " We do not recommend disabling this for production use.",
        True,
    )

    IDP_NAME = WrapperProperty(
        "idp_name", "The name of the Identity Provider implementation used", "adfs"
    )

    DB_USER = WrapperProperty(
        "db_user", "The database user used to access the database", None
    )

    # Okta

    APP_ID = WrapperProperty(
        "app_id", "The ID of the AWS application configured on Okta", None
    )

    # Fastest Response Strategy
    RESPONSE_MEASUREMENT_INTERVAL_MS = WrapperProperty(
        "response_measurement_interval_ms",
        "Interval in milliseconds between measuring response time to a database host",
        30_000,
    )

    # Limitless
    LIMITLESS_MONITOR_DISPOSAL_TIME_MS = WrapperProperty(
        "limitless_transaction_router_monitor_disposal_time_ms",
        "Interval in milliseconds for an Limitless router monitor to be "
        "considered inactive and to be disposed.",
        600_000,
    )

    LIMITLESS_INTERVAL_MILLIS = WrapperProperty(
        "limitless_transaction_router_monitor_interval_ms",
        "Interval in millis between polling for Limitless Transaction Routers to the database.",
        7_500,
    )

    WAIT_FOR_ROUTER_INFO = WrapperProperty(
        "limitless_wait_for_transaction_router_info",
        "If the cache of transaction router info is empty "
        "and a new connection is made, this property toggles whether "
        "the plugin will wait and synchronously fetch transaction router info before selecting a transaction "
        "router to connect to, or to fall back to using the provided DB Shard Group endpoint URL.",
        True,
    )

    GET_ROUTER_RETRY_INTERVAL_MS = WrapperProperty(
        "limitless_get_transaction_router_retry_interval_ms",
        "Interval in milliseconds between retries fetching Limitless Transaction Router information.",
        300,
    )

    GET_ROUTER_MAX_RETRIES = WrapperProperty(
        "limitless_get_transaction_router_max_retries",
        "Max number of connection retries the Limitless Connection Plugin will attempt.",
        5,
    )

    MAX_RETRIES_MS = WrapperProperty(
        "limitless_max_retries_ms",
        "Interval in milliseconds between polling for Limitless Transaction Routers to the database.",
        7_500,
    )

    # Blue/Green
    BG_CONNECT_TIMEOUT_MS = WrapperProperty(
        "bg_connect_timeout_ms",
        "Connect timeout (in msec) during Blue/Green Deployment switchover.",
        30_000,
    )
    BG_ID = WrapperProperty(
        "bg_id",
        "Blue/Green Deployment identifier that helps the driver to distinguish different deployments.",
        "1",
    )
    BG_INTERVAL_BASELINE_MS = WrapperProperty(
        "bg_interval_baseline_ms",
        "Baseline Blue/Green Deployment status checking interval (in msec).",
        60_000,
    )
    BG_INTERVAL_INCREASED_MS = WrapperProperty(
        "bg_interval_increased_ms",
        "Increased Blue/Green Deployment status checking interval (in msec).",
        1_000,
    )
    BG_INTERVAL_HIGH_MS = WrapperProperty(
        "bg_interval_high_ms",
        "High Blue/Green Deployment status checking interval (in msec).",
        100,
    )
    BG_SWITCHOVER_TIMEOUT_MS = WrapperProperty(
        "bg_switchover_timeout_ms",
        "Blue/Green Deployment switchover timeout (in msec).",
        180_000,
    )  # 3 minutes
    BG_SUSPEND_NEW_BLUE_CONNECTIONS = WrapperProperty(
        "bg_suspend_new_blue_connections",
        "Deprecated and has no effect in the synchronous wrapper, which always suspends new blue connection requests "
        "while the switchover is in progress. In the asynchronous wrapper, enables that suspension.",
        False,
    )

    # Telemetry
    ENABLE_TELEMETRY = WrapperProperty(
        "enable_telemetry", "Enables telemetry and observability of the driver.", False
    )

    TELEMETRY_SUBMIT_TOPLEVEL = WrapperProperty(
        "telemetry_submit_toplevel",
        "Force submitting traces related to Python calls as top level traces.",
        False,
    )

    TELEMETRY_TRACES_BACKEND = WrapperProperty(
        "telemetry_traces_backend",
        "Method to export telemetry traces of the driver.",
        None,
    )

    TELEMETRY_METRICS_BACKEND = WrapperProperty(
        "telemetry_metrics_backend",
        "Method to export telemetry metrics of the driver.",
        None,
    )

    TELEMETRY_FAILOVER_ADDITIONAL_TOP_TRACE = WrapperProperty(
        "telemetry_failover_additional_top_trace",
        "Post an additional top-level trace for failover process.",
        False,
    )

    # Deprecated. Use INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY instead.
    READER_INITIAL_HOST_SELECTOR_STRATEGY = WrapperProperty(
        "reader_initial_connection_host_selector_strategy",
        "The strategy that should be used to select a new reader host while opening a new connection.",
        "random",
    )

    INITIAL_CONNECTION_HOST_SELECTOR_STRATEGY = WrapperProperty(
        "initial_connection_host_selector_strategy",
        "The strategy that should be used to select a host while opening a new connection.",
        "random",
    )

    ENDPOINT_SUBSTITUTION_ROLE = WrapperProperty(
        "endpoint_substitution_role",
        "Defines whether or not the initial connection URL should be replaced with an instance URL from the "
        "topology info when available, and if so, the role of the instance URL that should be selected. "
        "Valid values are 'writer', 'reader', 'any', or 'none'.",
        None,
    )

    INACTIVE_CLUSTER_WRITER_SUBSTITUTION_ROLE = WrapperProperty(
        "inactive_cluster_writer_endpoint_substitution_role",
        "Defines whether or not the inactive cluster writer endpoint in the initial connection URL should "
        "be replaced with a writer instance URL from the topology info when available. "
        "Valid values are 'writer' or 'none'.",
        "writer",
    )

    VERIFY_OPENED_CONNECTION_TYPE = WrapperProperty(
        "verify_opened_connection_type",
        "Defines whether an opened connection should be verified to be a writer or reader, "
        "or if no role verification should be performed. Valid values are 'writer', 'reader', or 'none'.",
        None,
    )

    VERIFY_INACTIVE_CLUSTER_WRITER_CONNECTION_ROLE = WrapperProperty(
        "verify_inactive_cluster_writer_endpoint_connection_type",
        "Defines whether inactive cluster writer connection should be verified to be a writer, "
        "or if no role verification should be performed. Valid values are 'writer' or 'none'.",
        "writer",
    )

    OPEN_CONNECTION_RETRY_TIMEOUT_MS = WrapperProperty(
        "open_connection_retry_timeout_ms",
        "Maximum allowed time for the retries opening a connection.",
        30000,
    )

    OPEN_CONNECTION_RETRY_INTERVAL_MS = WrapperProperty(
        "open_connection_retry_interval_ms",
        "Time between each retry of opening a connection.",
        1000,
    )

    WAIT_FOR_INITIAL_TOPOLOGY_MS = WrapperProperty(
        "wait_for_initial_topology_ms",
        "Maximum allowed time, in milliseconds, to wait for the cluster topology to be fetched before opening a new "
        "connection. When set to a value greater than 0 and the topology is not yet available, the plugin will block "
        "until the topology has been discovered (or this timeout is reached) instead of falling back to connecting via "
        "the initial endpoint in the connection string. This ensures host selection strategies such as 'round_robin' "
        "distribute concurrent and connection-pool prefill connections across instances rather than routing them all "
        "to a single instance resolved through DNS. The wait is scoped to the cluster the connection belongs to; "
        "connections to other clusters are not affected. When set to 0 (the default) the previous behavior is "
        "preserved.",
        0,
    )

    # Simple Read/Write Splitting
    SRW_READ_ENDPOINT = WrapperProperty(
        "srw_read_endpoint",
        "The read-only endpoint that should be used to connect to a reader.",
        None,
    )

    SRW_WRITE_ENDPOINT = WrapperProperty(
        "srw_write_endpoint",
        "The read-write/cluster endpoint that should be used to connect to the writer.",
        None,
    )

    SRW_VERIFY_NEW_CONNECTIONS = WrapperProperty(
        "srw_verify_new_connections",
        "Enables role-verification for new connections made by the Simple Read/Write Splitting Plugin.",
        True,
    )

    SRW_VERIFY_INITIAL_CONNECTION_TYPE = WrapperProperty(
        "srw_verify_initial_connection_type",
        "The role of the initial connection. Valid values are 'reader' or 'writer'. If this value is set, " +
        "the wrapper will verify whether the initial connection matches the specified type.",
        None,
    )

    SRW_CONNECT_RETRY_TIMEOUT_MS = WrapperProperty(
        "srw_connect_retry_timeout_ms",
        "Maximum allowed time in milliseconds for the plugin to retry opening a connection.",
        60000,
    )

    SRW_CONNECT_RETRY_INTERVAL_MS = WrapperProperty(
        "srw_connect_retry_interval_ms",
        "Time in milliseconds between each retry of opening a connection.",
        1000,
    )

    # Global Database Read/Write Splitting
    GDB_RW_HOME_REGION = WrapperProperty(
        "gdb_rw_home_region",
        "Specifies the home region for read/write splitting in a Global Database setup.",
        None,
    )

    GDB_RW_RESTRICT_WRITER_TO_HOME_REGION = WrapperProperty(
        "gdb_rw_restrict_writer_to_home_region",
        "Prevents connections to a writer instance outside of the defined home region.",
        True,
    )

    GDB_RW_RESTRICT_READER_TO_HOME_REGION = WrapperProperty(
        "gdb_rw_restrict_reader_to_home_region",
        "Prevents connections to a reader instance outside of the defined home region.",
        True,
    )

    GDB_ENABLE_GLOBAL_WRITE_FORWARDING = WrapperProperty(
        "gdb_enable_global_write_forwarding",
        "Set to True to enable Global Write Forwarding when connected to a "
        "reader connection in a secondary global region.",
        False,
    )

    GDB_ACCESSIBLE_REGIONS = WrapperProperty(
        "gdb_accessible_regions",
        "Comma-separated list of AWS regions accessible by the application. "
        "When set, failover, topology monitoring, and read/write splitting "
        "will only consider hosts in these regions.",
        None,
    )

    MONITORING_CONNECTION_PRIORITY = WrapperProperty(
        "monitoring_connection_priority",
        "Comma-separated priority list for the topology monitor's background "
        "connection. Values: 'strict-writer', 'strict-reader', "
        "'writer-or-reader'. The monitor accepts any connection initially, "
        "then asynchronously upgrades to a higher-priority one.",
        "strict-writer",
    )

    GDB_MONITORING_CONNECTION_PRIORITY = WrapperProperty(
        "gdb_monitoring_connection_priority",
        "Comma-separated, region-aware priority list for the Global Database "
        "topology monitor's background connection. Values combine role, region, "
        "and primary/secondary awareness, e.g. 'strict-writer-primary', "
        "'strict-reader-secondary', 'strict-reader-us-east-1', 'us-west-2' ",
        "strict-writer-primary",
    )


class PropertiesUtils:
    _MONITORING_PROPERTY_PREFIX = "monitoring-"
    _TOPOLOGY_MONITORING_PROPERTY_PREFIX = "topology-monitoring-"

    @staticmethod
    def parse_properties(conn_info: str, **kwargs: Any) -> Properties:
        if conn_info.startswith("postgresql://") or conn_info.startswith("postgres://"):
            props = PropertiesUtils.parse_pg_scheme_url(conn_info)
        else:
            props = PropertiesUtils.parse_key_values(conn_info)

        for key, value in kwargs.items():
            props[key] = value
        return props

    @staticmethod
    def parse_pg_scheme_url(conn_info: str) -> Properties:
        props = Properties()
        if conn_info.startswith("postgresql://"):
            to_parse = conn_info[len("postgresql://"):]
        elif conn_info.startswith("postgres://"):
            to_parse = conn_info[len("postgres://"):]
        else:
            raise AwsWrapperError(
                Messages.get_formatted("PropertiesUtils.InvalidPgSchemeUrl", conn_info)
            )

        # Example URL: postgresql://user:password@host:port/dbname?some_prop=some_value
        # More examples here: https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING
        host_separator = to_parse.find("@")
        if host_separator >= 0:
            user_spec = to_parse[:host_separator]
            password_separator = user_spec.find(":")
            if password_separator >= 0:
                props[WrapperProperties.USER.name] = user_spec[:password_separator]
                props[WrapperProperties.PASSWORD.name] = user_spec[
                    password_separator + 1: host_separator
                ]
            else:
                props[WrapperProperties.USER.name] = user_spec
            to_parse = to_parse[host_separator + 1:]

        db_separator = to_parse.find("/")
        props_separator = to_parse.find("?")
        if db_separator >= 0:
            host_spec = to_parse[:db_separator]
            to_parse = to_parse[db_separator + 1:]
            props_separator = to_parse.find("?")
        elif props_separator >= 0:
            host_spec = to_parse[:props_separator]
            to_parse = to_parse[props_separator + 1:]
        else:
            host_spec = to_parse

        if host_spec.find(",") >= 0:
            raise AwsWrapperError(
                Messages.get_formatted(
                    "PropertiesUtils.MultipleHostsNotSupported", conn_info
                )
            )

        # host_spec may be a percent-encoded unix domain socket, eg '%2Fvar%2Flib%2Fpostgresql'.
        # When stored as a kwarg instead of a connection string property, it should be decoded.
        host_spec = unquote(host_spec)
        if host_spec.startswith("["):
            # IPv6 addresses should be enclosed in square brackets, eg 'postgresql://[2001:db8::1234]/dbname'
            host_end = host_spec.find("]")
            props["host"] = host_spec[: host_end + 1]
            host_spec = host_spec[host_end + 1:]
            if len(host_spec) > 0:
                props["port"] = host_spec[1:]
        else:
            port_separator = host_spec.find(":")
            if port_separator >= 0:
                props["host"] = host_spec[:port_separator]
                props["port"] = host_spec[port_separator + 1:]
            else:
                if len(host_spec) > 0:
                    props["host"] = host_spec

        if db_separator >= 0:
            if props_separator >= 0:
                props[WrapperProperties.DATABASE.name] = to_parse[:props_separator]
                to_parse = to_parse[props_separator + 1:]
            else:
                props[WrapperProperties.DATABASE.name] = to_parse
                return props

        if props_separator >= 0:
            # Connection string properties must be percent-decoded when stored as kwargs
            props.update(
                PropertiesUtils.parse_key_values(
                    to_parse, separator="&", percent_decode=True
                )
            )
        return props

    @staticmethod
    def parse_key_values(
        conn_info: str, separator: str = " ", percent_decode: bool = False
    ) -> Properties:
        props = Properties()
        to_parse = conn_info

        while to_parse.strip() != "":
            to_parse = to_parse.strip()
            sep_i = to_parse.find(separator)
            equals_i = to_parse.find("=")
            key_end = sep_i if -1 < sep_i < equals_i else equals_i
            if key_end == -1:
                raise AwsWrapperError(
                    Messages.get_formatted(
                        "PropertiesUtils.ErrorParsingConnectionString", conn_info
                    )
                )

            key = to_parse[0:key_end]
            to_parse = to_parse[equals_i + 1:].lstrip()
            sep_i = to_parse.find(separator)

            value_end = sep_i if sep_i > -1 else len(to_parse)
            value = to_parse[0:value_end]
            to_parse = to_parse[value_end + 1:]

            if percent_decode:
                value = unquote(value)
            props[key] = value

        return props

    @staticmethod
    def remove_wrapper_props(props: Properties):
        persisting_properties = [
            WrapperProperties.USER.name,
            WrapperProperties.PASSWORD.name,
        ]

        for attr_name, attr_val in WrapperProperties.__dict__.items():
            if isinstance(attr_val, WrapperProperty):
                # Don't remove credentials
                if attr_val.name not in persisting_properties:
                    props.pop(attr_val.name, None)

        monitor_prop_keys = [
            key
            for key in props
            if key.startswith(PropertiesUtils._MONITORING_PROPERTY_PREFIX) or
            key.startswith(PropertiesUtils._TOPOLOGY_MONITORING_PROPERTY_PREFIX)
        ]
        for key in monitor_prop_keys:
            props.pop(key, None)

    @staticmethod
    def get_url(props: Properties) -> str:
        host = props.get("host")
        port = props.get("port")

        if host is None:
            raise AwsWrapperError(Messages.get("PropertiesUtils.NoHostDefined"))

        return host if port is None else f"{host}:{port}"

    @staticmethod
    def log_properties(props: Properties):
        if not props:
            return "<empty>"

        return f"\n{props}"

    _SECRET_NAME_MARKERS = ("password", "passwd", "pwd", "secret", "token", "credential")

    @staticmethod
    def is_secret_property(key: str) -> bool:
        lowered = key.lower()
        # The allowed key ARNs name the AWS account.
        if lowered in ("key", WrapperProperties.ENCRYPTION_ALLOWED_MASTER_KEY_ARNS.name):
            return True
        return any(marker in lowered for marker in PropertiesUtils._SECRET_NAME_MARKERS)

    @staticmethod
    def mask_properties(props: Properties) -> Properties:
        masked_properties = Properties(props.copy())
        for key in masked_properties:
            if PropertiesUtils.is_secret_property(key):
                masked_properties[key] = "***"

        return masked_properties

    @staticmethod
    def create_filtered_properties(props: Properties, prefix: str) -> Properties:
        monitoring_properties = Properties(props)
        for property_key in list(monitoring_properties.keys()):
            if property_key.startswith(prefix):
                monitoring_properties[
                    property_key[len(prefix):]
                ] = monitoring_properties.pop(property_key)
        return monitoring_properties

    @staticmethod
    def create_monitoring_properties(props: Properties) -> Properties:
        return PropertiesUtils.create_filtered_properties(props,
                                                          PropertiesUtils._MONITORING_PROPERTY_PREFIX)

    @staticmethod
    def create_topology_monitoring_properties(props: Properties) -> Properties:
        return PropertiesUtils.create_filtered_properties(props,
                                                          PropertiesUtils._TOPOLOGY_MONITORING_PROPERTY_PREFIX)
