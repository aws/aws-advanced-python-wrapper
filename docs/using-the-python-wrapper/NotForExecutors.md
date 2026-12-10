# Not For Executors: When the Python Wrapper Doesn't Fit

If you're thinking about using the AWS Advanced Python Wrapper inside Spark executors, AWS Lambda functions with very short timeouts, or any other short-lived per-task process, read this first.

## The runtime assumption

The wrapper's headline features (failover handling, host monitoring, read/write splitting, topology caching) were designed for a runtime that looks like this:

- One process that lives for minutes to hours.
- A small number of connections, each used for many transactions.
- Background threads are welcome (topology monitoring, host monitoring).
- In-process caches pay off because they're hit many times.

That's an application server, an ECS task, a long-running EC2 process, the driver of a Glue Spark job, or a Lambda function with a lot of warm-container reuse.

It isn't:

- A Spark executor running partition tasks, each with a few seconds of database work.
- A Glue PySpark `mapPartitions` / `foreachPartition` callback.
- A Lambda function that opens and closes a connection per invocation on cold containers.
- An AWS Batch container that runs one job and exits.

## What goes wrong at executor scale

### Host monitoring never gets to act

The Host Monitoring Plugin v2 (`host_monitoring_v2`) is in the default plugins for psycopg.
It checks a host only for a statement that is still running after `failure_detection_time_ms` (30 seconds by default).
A partition task whose statements finish in a second or two never gets there, so you get no detection.
You still pay for the monitor: two threads per database instance in each Python worker, which stay for a minute or two after the last use.

### Topology caches are per process, so they start cold N times

Each executor JVM and each Python worker has its own topology cache.
With the default plugins, the first connection in each Python worker queries the cluster topology and starts a topology monitor thread that holds its own database connection.
A 100-worker job means 100 topology queries within seconds of each other, and 100 extra connections that stay open until the worker exits or calls `release_resources()`.
Spark reuses Python workers by default (`spark.python.worker.reuse`), so those connections outlive the task.

### Read/write splitting needs a long-lived connection

The Read/Write Splitting Plugin is useful when one connection switches between the writer and readers as your code moves between writes and reads.
That assumes the connection sees many such switches.
In a partition task you connect, do one thing (write or read, rarely both) and disconnect, so the plugin's machinery never gets used.

### Failover reconnection overlaps with task retry

When the wrapper sees a failover, it connects the same connection object to the new writer and raises `FailoverSuccessError` (or `TransactionResolutionUnknownError` inside a transaction) so you can rerun your work.
In a long-lived process that's the right behavior: the connection object survives and you rerun the transaction.

In a Spark task it's usually simpler to let the error fail the task.
Spark counts the failure toward `spark.task.maxFailures`, retries the task, and the retry opens a fresh connection.
The wrapper still earns something on that new connection: cluster endpoint DNS can point at the old writer for 15 to 20 seconds or more, and the sync failover plugins check for that when they connect.

### Connections aren't shareable across executors

You can't open a connection on the driver and broadcast it.
Connections aren't picklable, and the wrapper's per-process caches don't travel with them.
Every Python worker, and in PySpark every partition-function call, opens its own connection.

## What the symptoms look like

If you run the Python wrapper with the default plugins inside Spark executors, you'll typically see one or more of:

- Extra latency on the first connect in each Python worker, from topology discovery.
- A burst of topology queries (`aurora_replica_status()` on Aurora PostgreSQL, `information_schema.replica_host_status` on Aurora MySQL) at job start, one per worker.
- One extra database connection per worker, held by the topology monitor, for as long as the worker lives.
- Database sessions left open when a partition task fails before `close()` runs.
  No wrapper thread closes them; they close when Python's garbage collector frees the connection objects.
- `FailoverSuccessError` raised by the wrapper, then turned into a task failure and a Spark retry.

## What to use instead

| Problem | Recommendation |
|---|---|
| Bulk read/write from PySpark to Aurora | JDBC wrapper via `--extra-jars`. Spark's JDBC data source runs in the executor JVM and takes only a JDBC driver, so that's where a wrapper has to sit for bulk I/O. It has the same kind of per-process caches and monitor threads, but you pay for them once per executor JVM. |
| Per-partition queries that need failover-aware error handling | Python wrapper with the [short-lived connection setup](./UsingShortLivedConnections.md). Same failover errors, no host monitoring. |
| Per-partition queries where you'd rather not think about it | RDS Proxy and psycopg, no wrapper. The proxy handles failover and pools connections. You lose the failover errors and read/write splitting. |
| Driver-side control queries (watermarks, manifests, DDL) | Python wrapper with the default plugins. The Spark driver is one long-lived process, which is the shape the wrapper was built for. |

## Two rules of thumb

Leave host monitoring out of `plugins` when your statements finish well under `failure_detection_time_ms` (30 seconds by default).
It's a default plugin for psycopg, so you have to set `plugins` yourself to drop it.
Keep it (or `efm2` in the JDBC wrapper) for long statements, such as partition-sized bulk reads.

If you find yourself wanting the Read/Write Splitting Plugin inside a partition task, you probably want two separate connections, or two separate jobs, instead.

## Where the Python wrapper fits in Glue

The Glue Spark driver is a Python process.
Anything you run before or after `spark.read` / `df.write` runs on the driver, and the driver lives for the whole job.
That's the natural home for the Python wrapper: lookups, watermarks, manifests, DDL and post-load checks.

Glue Python shell jobs can't run the wrapper.
They support Python 3.6 and 3.9, and the wrapper needs Python 3.10 or later.
On Python 3.9, pip quietly installs the last release that supports it (1.4.0), which has no Failover Plugin v2.
For Spark jobs, use AWS Glue 4.0 or later.

## See also

- [Using Short-Lived Connections](./UsingShortLivedConnections.md)
- [Using the AWS Advanced Python Wrapper from AWS Glue PySpark](./UsingFromGluePySpark.md)
- [AWS Advanced JDBC Wrapper](https://github.com/aws/aws-advanced-jdbc-wrapper), the tool for bulk I/O in the executors
