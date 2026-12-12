# Using Short-Lived Connections

The default plugins assume a long-lived process that keeps a few connections open for many transactions.
If your process opens a connection, runs one transaction and closes it, most of that machinery never pays off.
This page shows a smaller plugin set for that case.

> [!NOTE]
> This page covers the synchronous API (`AwsWrapperConnection`).
> With `aws_advanced_python_wrapper.aio`, the `failover` code is an alias of `failover_v2` and does not check for stale DNS records, so add `stale_dns` to `plugins`.
> Background monitors there are asyncio tasks, and you call `await release_resources_async()` before the event loop closes.

## What changes and what doesn't

There's no single switch for this.
You pick a smaller plugin set and leave most settings at their defaults.

The setup on this page keeps:

- The failover errors: `FailoverSuccessError`, `FailoverFailedError` and `TransactionResolutionUnknownError`.
- Failover itself.
  When the writer fails during a query, the wrapper connects the same connection object to the new writer and then raises the error.
- IAM authentication, if you add `iam` to `plugins`.

It drops:

- The Host Monitoring Plugin v2 (`host_monitoring_v2`), which is in the default plugins for psycopg.
- The Aurora Initial Connection Strategy Plugin and the Aurora Connection Tracker Plugin.
- Dialect detection, because it sets `wrapper_dialect`.

Some state lives for the whole process, whatever you set:

- The topology, dialect and IAM token caches.
  Later connections in the same process reuse them.
- Two internal threads that start when you import the wrapper.
- A cluster topology monitor thread with its own database connection.
  With this setup it starts when the wrapper needs the cluster topology, for example during failover, and it runs until you call `release_resources()` or the process exits.

## When to use it

Use this setup when all of these are true:

- Connections live for seconds, not minutes (Spark partition tasks, Lambda invocations that open a new connection each time, Glue PySpark `mapPartitions`, Step Functions iterations).
- You don't reuse one connection for many transactions.
- You don't need read/write splitting.
  You connect to the writer or a reader, not both, on the same connection.
- You're willing to retry at a higher layer (Spark task retry, Step Functions retry, your own loop).

Use the default plugins when:

- The connection lives for minutes or hours and serves many transactions.
- You run statements long enough for host monitoring to matter (longer than `failure_detection_time_ms`, 30 seconds by default), and you want it to detect a dead host faster than TCP keepalives would.
- You use the Read/Write Splitting Plugin to switch between the writer and readers on the same connection.

## How to enable it

Set `plugins` and a few failover settings:

```python
import psycopg

from aws_advanced_python_wrapper import AwsWrapperConnection

SHORT_LIVED_PROPS = {
    "plugins": "failover_v2",
    # Skips dialect detection. Set it to the engine you connect to.
    "wrapper_dialect": "aurora-pg",
    "failover_mode": "strict_writer",
    "failover_timeout_sec": 30,
}

conn = AwsWrapperConnection.connect(
    psycopg.Connection.connect,
    "host=mycluster.cluster-xyz.us-east-1.rds.amazonaws.com dbname=mydb user=appuser",
    **SHORT_LIVED_PROPS,
)
```

A few things to watch:

- The failover settings are in seconds, not milliseconds.
  A short `failover_timeout_sec` turns a failover into a failed task, so keep it at 30 seconds or more, the value the [Failover Configuration Guide](./FailoverConfigurationGuide.md) uses for its aggressive profile.
- `failover_mode` takes `strict_writer`, `strict_reader` or `reader_or_writer`, with underscores.
  The wrapper reads any other value, including `strict-writer`, as `reader_or_writer`.
- Don't set `topology_refresh_ms` to `0` to turn topology refresh off.
  No setting turns the topology monitor off, and `0` makes it query the cluster without a pause.
- Set `wrapper_dialect` only to the engine you connect to.
  With the wrong value, every topology query fails.
- Unknown keys go to psycopg, which rejects them with `invalid connection option`.

## What you get and what you don't

| Feature | Default plugins | This setup |
|---|---|---|
| Failover errors (`FailoverSuccessError`, `FailoverFailedError`, `TransactionResolutionUnknownError`) | Yes | Yes |
| Failover reconnects the same connection object | Yes | Yes |
| Host monitoring | Yes (`host_monitoring_v2`, psycopg only) | No |
| Read/write splitting | Only if you add `read_write_splitting` | No |
| Dialect detection on the first connect to each URL | Yes | No (`wrapper_dialect` is set) |
| Topology cache | Per process, shared by connections with the same [`cluster_id`](./ClusterId.md) | Same |
| IAM token cache | Per process, if you use `iam` | Same |
| Topology monitor thread | Starts at the first connect | Starts when the topology is needed, for example during failover |
| Other background threads | 2 from import, plus 2 per monitored host | 2 from import |
| Suitable for `mapPartitions` and other per-task connections | No | Yes |

## Error handling

The errors mean the same thing as with the default plugins.
The [Failover Plugin v2](./using-plugins/UsingTheFailover2Plugin.md) page has the full table.

- `FailoverSuccessError`: the connection failed outside a transaction, and the wrapper connected the same connection object to the new writer.
  Session state is lost.
  Rerun the statement.
- `TransactionResolutionUnknownError`: the connection failed inside a transaction.
  The wrapper tried to roll back and connected the same object to the new writer, but it can't tell what happened to the transaction.
  Rerun it only if the work is idempotent.
- `FailoverFailedError`: the wrapper couldn't reach a writer within `failover_timeout_sec`.
  The connection is unusable.

In a short task it's usually simplest to close the connection and retry the whole unit of work on a new one.
Retry connect errors too: during a failover, the connect itself can fail with `psycopg.OperationalError`.

```python
import time

import psycopg

from aws_advanced_python_wrapper.errors import (
    FailoverFailedError, FailoverSuccessError, TransactionResolutionUnknownError)


def run_with_retry(work, idempotent=False, retries=3, backoff_sec=2.0):
    last_error = None
    for attempt in range(retries):
        if attempt:
            time.sleep(backoff_sec)
        try:
            conn = open_connection()
        except psycopg.OperationalError as e:
            last_error = e
            continue
        try:
            with conn.cursor() as cur:
                work(cur)
            conn.commit()
            return
        except (FailoverSuccessError, FailoverFailedError) as e:
            last_error = e
        except TransactionResolutionUnknownError as e:
            if not idempotent:
                raise
            last_error = e
        finally:
            conn.close()
    raise RuntimeError("transaction did not complete after retries") from last_error
```

In a Spark partition task, the equivalent is to let the task fail.
Spark retries it up to `spark.task.maxFailures` times, and the retried task opens a fresh connection.
Cluster endpoint DNS can take 15 to 20 seconds or more to point at the new writer, and the sync failover plugins check for this when they connect.

## Cleaning up

The wrapper's threads are daemon threads, so they don't keep a process from exiting.
In a process that keeps running, such as a reused Spark Python worker or a warm Lambda container, they keep running too, and the topology monitor keeps its database connection open.

To stop them, close every wrapper connection and then call `release_resources()`:

```python
from aws_advanced_python_wrapper import release_resources

try:
    run_with_retry(work)
finally:
    release_resources()
```

> [!WARNING]
> Call `release_resources()` only after you close every wrapper connection in the process.
> Don't use a connection that you opened before the call.

## Limitations

- No proactive failure detection.
  Without host monitoring, the wrapper learns about a failure only when a query fails.
  If your connection is idle when failover happens, the next query takes the latency hit.
- No read/write splitting.
  If you add `read_write_splitting`, you bring back the writer and reader switching that this setup avoids.
- Per-task connection cost.
  Each new connection still does the TCP and TLS handshakes.
  The first one in each process also gets an IAM token (if you use `iam`).
  For very short tasks (less than a second of work), this cost can dominate.
  RDS Proxy can help, see below.

## RDS Proxy

RDS Proxy pools connections and handles failover on its side, which suits short tasks.
The wrapper's failover plugins turn themselves off when you connect to an RDS Proxy endpoint, so you don't get the failover errors there.
With RDS Proxy, use psycopg directly and retry on `psycopg.OperationalError`:

```
PySpark executor → psycopg → RDS Proxy → Aurora
```

During a failover, RDS Proxy cancels connections that are in the middle of a transaction or SQL statement, so keep your writes idempotent.

## See also

- [Using the AWS Advanced Python Wrapper from AWS Glue PySpark](./UsingFromGluePySpark.md)
- [Not For Executors: When the Python Wrapper Doesn't Fit](./NotForExecutors.md)
- [Failover Plugin v2](./using-plugins/UsingTheFailover2Plugin.md)
- [Failover Configuration Guide](./FailoverConfigurationGuide.md)
