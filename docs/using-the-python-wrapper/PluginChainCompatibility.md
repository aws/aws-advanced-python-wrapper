# Plugin Chain Compatibility

Some plugins depend on or conflict with others. This page captures
non-obvious pairings that aren't enforced by code but will silently
degrade behavior at runtime if violated.

If a plugin's combination is **incompatible**, the wrapper does not raise
at construction time — the chain is accepted but behavior at runtime is
incorrect (silent fallback to a writer-only connection, monitor threads
that can't abort, etc.). Check the relevant row below before composing
a chain you haven't used before.

## Required pairings

| Plugin              | Requires                          | Why |
|---------------------|-----------------------------------|-----|
| `read_write_splitting` | `failover_v2` (not `failover`) | `failover_v2` starts the cluster topology monitor on the **initial** connect. With plain `failover`, the host list stays at `{writer-only}` until a later failover signal fires, and `conn.read_only = True` flips silently fall back to the writer rather than splitting to a reader. |
| `kms_encryption` | to run before `failover`, `failover_v2` and `gdb_failover` (the default order while `auto_sort_wrapper_plugin_order` is on) | Listed after a failover plugin with auto-sort off, the errors it raises from `execute()` and the fetch methods reach the application wrapped in the failover plugin's `AwsWrapperError` instead of their own classes. With the failover plugin's `preserve_driver_exception_type` on, they keep their own classes. |

## Host-selection interactions

| Plugin                | Interacts with                                  | Why |
|-----------------------|-------------------------------------------------|-----|
| `connection_lifetime` | `read_write_splitting`, `srw`, `gdb_rw`, `failover`, `failover_v2` | With `connection_lifetime_action=reconnect` the replacement connection always goes to the host the application originally supplied, never to the reader a splitting plugin switched to or the writer a failover landed on. An expired reader connection therefore returns to the original endpoint. Use `connection_lifetime_action=close` if the application should pick its own host again. |

## Driver-specific incompatibilities

| Plugin                       | Incompatible with                              | Why |
|------------------------------|------------------------------------------------|-----|
| `host_monitoring` (EFM v1)   | sync MySQL (`mysql-connector-python`)          | EFM requires a thread-based connection abort that `mysql-connector-python` doesn't expose. Symptoms: monitor threads hang on shutdown, "Python hangs on exit" when a host is unreachable. Use the chain **without EFM**, or switch to the async driver (`aiomysql`). |
| `host_monitoring_v2` (EFM v2) | sync MySQL (`mysql-connector-python`)          | Same root cause as v1 — EFM v2 still depends on thread-based abort. |
| `iam`         | MySQL `use_pure=True` (pure-Python connector)  | The pure-Python connector truncates passwords at 255 chars; IAM tokens are typically longer. Expect `int1store requires 0 <= i <= 255` or `struct.error: ubyte format requires 0 <= number <= 255`. See README "Known Limitations". |

## Endpoint incompatibilities

Two preview endpoint types reach no fixed set of database instances, so the
plugins that discover a cluster topology have nothing to act on. Neither
incompatibility is enforced in code, and the default plugin list is
topology-based, so set `plugins` explicitly when connecting to either one.

| Endpoint | Pattern | Incompatible plugins | Why |
|----------|---------|----------------------|-----|
| [Aurora DB cluster group routing endpoint](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-connection-management.html) | `<cluster-group>.rw-<xyz>.db-cluster-group.<region>.rds.amazonaws.com`, `.ro-` for reads | `failover`, `failover_v2`, `gdb_failover`, `host_monitoring`, `host_monitoring_v2`, `read_write_splitting`, `srw`, `gdb_rw`, `fastest_response_strategy`, `aurora_connection_tracker`, `custom_endpoint`, `stale_dns`, `initial_connection`, `bg`, `limitless` | The endpoint connects to an AWS-managed routing layer rather than to a database instance. The routing layer sends each statement to the writer instance of the member cluster that holds the data and exposes no instance topology. It runs a statement only when it can resolve the statement to one member cluster, and a catalog read runs only in a session pinned to one member cluster, so even the role check `srw` makes with `srw_verify_new_connections` has nothing to read. To fail over or split reads inside one member cluster, connect to that member cluster's own endpoints. See [Limitations and considerations](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-limitations.html). |
| [Aurora data group endpoint](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-data-groups-endpoints.html) | `<data-group-endpoint>.<xyz>.data-group.<region>.rds.amazonaws.com`, `.ro-<xyz>.` for reads | the same list | The endpoint follows its data group when the data group moves to another DB cluster, so the instances behind it change with every move. A topology plugin records the instances of the DB cluster holding the data group at connect time, and after a move those instance endpoints reach the wrong cluster. A move also ends every open session in the data group's databases, so reconnect through the data group endpoint. See [Data group endpoints](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-data-groups-endpoints.html). |

Authentication at these endpoints:

- At a **routing endpoint**, IAM database authentication is not available yet, so `iam`, `federated_auth` and `okta` cannot sign in. Router users sign in with a password, so use a static password or `aws_secrets_manager`. See [IAM and API permissions](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-iam.html).
- At a **data group endpoint**, the wrapper parses the AWS region from the host name, so `iam`, `federated_auth` and `okta` need no `iam_region`.

The routing layer also closes every connection 12 hours after it opens, whether or not the connection is in use. See [Aurora DB Cluster Group Routing Endpoints](./using-plugins/UsingTheConnectionLifetimePlugin.md#aurora-db-cluster-group-routing-endpoints) for retiring connections before that limit.

## Recommended canonical chains

| Use case                                                       | Sync chain                                              | Async chain                                              |
|----------------------------------------------------------------|---------------------------------------------------------|----------------------------------------------------------|
| Aurora PG — R/W splitting + failover + EFM                     | `read_write_splitting,failover_v2,host_monitoring_v2`   | `read_write_splitting,failover_v2,host_monitoring_v2`    |
| Aurora MySQL (sync, `mysql-connector-python`) — R/W splitting + failover | `read_write_splitting,failover_v2` *(no EFM)*  | —                                                        |
| Aurora MySQL (async, `aiomysql`) — R/W splitting + failover + EFM | —                                                    | `read_write_splitting,failover_v2,host_monitoring_v2`    |
| Aurora PG — failover only                                       | `failover_v2,host_monitoring_v2`                       | `failover_v2,host_monitoring_v2`                         |
| Aurora MySQL (sync) — failover only                             | `failover_v2`                                          | —                                                        |

> **Note (async federated/Okta auth):** the async `federated_auth` and `okta` plugins perform their
> IdP HTTP round-trips with [`aiohttp`](https://docs.aiohttp.org/), which is not a runtime dependency
> of this package — install it alongside your async driver (`pip install aiohttp`) when using either
> plugin in an asyncio application. The sync plugins use `requests` and are unaffected.

## Related docs

- [UsingTheReadWriteSplittingPlugin.md](./using-plugins/UsingTheReadWriteSplittingPlugin.md)
- [UsingTheFailover2Plugin.md](./using-plugins/UsingTheFailover2Plugin.md)
- [UsingTheFailoverPlugin.md](./using-plugins/UsingTheFailoverPlugin.md) (v1, not recommended for new code per the table above)
- [UsingTheHostMonitoringPlugin.md](./using-plugins/UsingTheHostMonitoringPlugin.md)
- [UsingTheIamAuthenticationPlugin.md](./using-plugins/UsingTheIamAuthenticationPlugin.md)
- [FailoverConfigurationGuide.md](./FailoverConfigurationGuide.md) — retry-budget knobs at the SQLAlchemy / Django boundary
