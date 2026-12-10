# Using the AWS Advanced Python Wrapper from AWS Glue PySpark

This guide is opinionated.
It tells you what works, what doesn't, and where to use the AWS Advanced JDBC Wrapper instead of the Python one.

> [!NOTE]
> The wrapper needs Python 3.10 or later, so use AWS Glue 4.0 or later for Spark jobs.
> Glue Python shell jobs (Python 3.6 and 3.9) can't run it.

## Decision matrix: which wrapper, where

| Workload in your Glue job | Use |
|---|---|
| Bulk read from Aurora into a DataFrame (`spark.read.format("jdbc")`) | JDBC wrapper via `--extra-jars` |
| Bulk write from a DataFrame to Aurora (`df.write.format("jdbc")`) | JDBC wrapper via `--extra-jars` |
| Glue DynamicFrame read/write to Aurora (`glueContext.create_dynamic_frame.from_options`) | JDBC wrapper, with `customJdbcDriverS3Path` and `customJdbcDriverClassName` in the connection options |
| Driver-side queries: look up a watermark, write a manifest, read config rows | Python wrapper on the driver |
| Per-partition queries inside `mapPartitions` / `foreachPartition` | Python wrapper with the [short-lived connection setup](./UsingShortLivedConnections.md) |
| Streaming jobs that keep a connection open across microbatches | Python wrapper with the default plugins (the connection lives long enough) |

**For bulk movement of data, use the JDBC wrapper.**
The Python wrapper is for control-plane code on the driver and for short per-partition work.
See [Not For Executors](./NotForExecutors.md) for why.

## Setup

### Option A: bulk I/O through the JDBC wrapper (recommended for reads and writes at scale)

Add the JDBC wrapper and the PostgreSQL JDBC driver in your Glue job parameters:

```
--extra-jars  s3://your-bucket/jars/aws-advanced-jdbc-wrapper-<version>.jar,s3://your-bucket/jars/postgresql-<version>.jar
```

The JDBC wrapper's IAM Authentication Plugin also needs the AWS Java SDK RDS v2 jar and its dependencies.
See the JDBC wrapper's [Getting Started](https://github.com/aws/aws-advanced-jdbc-wrapper/blob/main/docs/GettingStarted.md) guide for the current version and requirements.

Then in your job:

```python
df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:aws-wrapper:postgresql://"
                   "mycluster.cluster-xyz.us-east-1.rds.amazonaws.com:5432/mydb")
    .option("driver", "software.amazon.jdbc.Driver")
    .option("user", "appuser")
    .option("dbtable", "(select id, payload from events where ts > '2026-01-01') t")
    # JDBC wrapper plugins
    .option("wrapperPlugins", "initialConnection,failover2,efm2,iam")
    .option("wrapperDialect", "aurora-pg")
    .load()
)
```

Spark's JDBC data source runs in the executor JVMs, so this is where a wrapper has to sit for bulk I/O.
Each task gets its own JDBC connection, and all tasks in an executor JVM share the JDBC wrapper's caches and monitors.

### Option B: driver-side control queries through the Python wrapper

Useful for looking up a value before the run, writing a manifest after it, or running DDL.

```
--additional-python-modules  aws-advanced-python-wrapper,psycopg[binary]
```

```python
import psycopg

from aws_advanced_python_wrapper import AwsWrapperConnection

# Runs on the Spark driver, one long-lived process, so host monitoring is worth keeping.
conn = AwsWrapperConnection.connect(
    psycopg.Connection.connect,
    f"host={cluster_endpoint} dbname=mydb user=appuser",
    plugins="failover_v2,host_monitoring_v2,iam",
    wrapper_dialect="aurora-pg",
    iam_region="us-east-1",
)
try:
    with conn.cursor() as cur:
        cur.execute("SELECT max(processed_ts) FROM watermarks WHERE job = %s", (JOB_ID,))
        watermark = cur.fetchone()[0]
finally:
    conn.close()
```

### Option C: per-partition queries through the Python wrapper

Sometimes you need to look up something per row or per partition that isn't worth a Spark join (for example, per-partition external API calls plus a quick database write).
Use the Python wrapper with the [short-lived connection setup](./UsingShortLivedConnections.md):

```
--additional-python-modules  aws-advanced-python-wrapper,psycopg[binary]
```

```python
import psycopg

from aws_advanced_python_wrapper import AwsWrapperConnection, release_resources

SHORT_LIVED_PROPS = {
    "plugins": "failover_v2,iam",
    "wrapper_dialect": "aurora-pg",
    "failover_mode": "strict_writer",
    "failover_timeout_sec": 30,
    "iam_region": "us-east-1",
}


def write_partition(rows):
    conn = AwsWrapperConnection.connect(
        psycopg.Connection.connect,
        f"host={CLUSTER_ENDPOINT} dbname=mydb user=appuser",
        **SHORT_LIVED_PROPS,
    )
    try:
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO sink (id, payload) VALUES (%s, %s) ON CONFLICT (id) DO NOTHING",
                [(row.id, row.payload) for row in rows],
            )
        conn.commit()
    finally:
        conn.close()
        # Spark reuses Python workers, so stop the wrapper's threads after each partition.
        release_resources()


df.foreachPartition(write_partition)
```

The sync wrapper supports psycopg 3 and mysql-connector-python as target drivers.
Other DB-API drivers, such as pg8000, fail at connect.
`psycopg[binary]` ships prebuilt wheels, so it installs through `--additional-python-modules` without a native build.

## Configuration that matters in Glue

### Job role to database user (IAM authentication)

Don't put database passwords in job parameters.
Use the `iam` plugin and let your Glue job's IAM role become the database principal:

```python
conn = AwsWrapperConnection.connect(
    psycopg.Connection.connect,
    f"host={CLUSTER_ENDPOINT} dbname=mydb user=appuser",
    plugins="failover_v2,iam",
    iam_region="us-east-1",
)
```

`user` is the database user mapped to the IAM role, so you don't need a password.
The Glue job role needs `rds-db:connect` on the resource ARN of your database user.
See the [IAM Authentication Plugin](./using-plugins/UsingTheIamAuthenticationPlugin.md) page for the database side of the setup.

### Secrets, if you must

If you can't use IAM authentication, let the [AWS Secrets Manager Plugin](./using-plugins/UsingTheAwsSecretsManagerPlugin.md) fetch the secret for each connection:

```python
conn = AwsWrapperConnection.connect(
    psycopg.Connection.connect,
    f"host={CLUSTER_ENDPOINT} dbname=mydb",
    plugins="failover_v2,aws_secrets_manager",
    secrets_manager_secret_id="my-db-secret",
    secrets_manager_region="us-east-1",
)
```

If you'd rather fetch it yourself, do it on the driver and broadcast it.
Never put the password in `--default-arguments`:

```python
secret = boto3.client("secretsmanager").get_secret_value(SecretId="...")
broadcast_pw = sc.broadcast(json.loads(secret["SecretString"])["password"])
```

### Pick the right cluster endpoint

- The writer cluster endpoint for jobs that write or need read-after-write.
- The reader cluster endpoint for read-only bulk loads.
  DNS spreads connections across the readers, so per-executor connections spread out too.
- A custom endpoint if you want to pin the job to a specific set of readers.

## Failover handling in PySpark

The failover errors are the same as anywhere else in the Python wrapper, but the unit of retry is the Spark task, not your Python loop.
Don't try to retry a transaction inside `mapPartitions`.
Let it fail, and let Spark retry the task.

Spark retries a failed task up to `spark.task.maxFailures` times (4 by default).
To change it in Glue, pass it with the `--conf` job parameter:

```
--conf  spark.task.maxFailures=8
```

Inside the partition function, let the failover errors propagate:

```python
from aws_advanced_python_wrapper.errors import (
    FailoverFailedError, FailoverSuccessError, TransactionResolutionUnknownError)


def write_partition(rows):
    conn = open_short_lived_connection()
    try:
        ...
        conn.commit()
    except (FailoverSuccessError, FailoverFailedError):
        # Let the task fail. Spark retries it, and the retry opens a new connection.
        raise
    except TransactionResolutionUnknownError:
        # COMMIT may or may not have applied. Make your write idempotent
        # (INSERT ... ON CONFLICT, MERGE, partitioned by run ID) and re-raise
        # to let Spark retry.
        raise
    finally:
        conn.close()
```

**Make every per-partition write idempotent.**
Spark task retry is at-least-once, and with `TransactionResolutionUnknownError` you can see the same partition apply twice.
Handle it in SQL with `ON CONFLICT DO NOTHING`, `MERGE`, or dedup by run ID.

## Things that don't work the way you'd hope

- Sharing one Python wrapper connection across executors.
  You can't.
  Connections aren't picklable, and even if they were, the wrapper's caches are per process.
  Open a connection per partition.
- The Read/Write Splitting Plugin in `mapPartitions`.
  Its value is reusing one connection for both roles over time, and partition tasks are short.
  You pay its overhead for none of its benefit.
- Host monitoring per partition.
  Monitors are per database instance and per Python worker, and they check only statements that run longer than `failure_detection_time_ms` (30 seconds by default).
  For short statements they never act.
  Set `plugins` without `host_monitoring_v2`.
- Setting `topology_refresh_ms` low to react faster.
  Each Python worker has its own topology monitor, so a lower value multiplies topology queries against your cluster, and `0` makes the monitor query without a pause.
  If you want fast detection, use RDS Proxy.

## RDS Proxy as an alternative

For PySpark workloads where the failover errors are more contract than you need, point Spark at RDS Proxy instead of the cluster.
The proxy handles failover at the connection layer, and Spark sees a connection drop and a reconnect.
You lose read/write splitting and the failover errors, and you get a runtime model that matches Spark's lifecycle.

```python
df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:postgresql://my-proxy.proxy-xyz.us-east-1.rds.amazonaws.com:5432/mydb")
    # ...
)
```

This path needs neither wrapper, so pick it if your team prefers fewer moving parts.
Don't put the wrappers' failover plugins in front of an RDS Proxy endpoint: they turn themselves off for proxy endpoints.

## Sample job: end-to-end

```python
import sys

import psycopg
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import col, lit

from aws_advanced_python_wrapper import AwsWrapperConnection, release_resources

args = getResolvedOptions(sys.argv, ["JOB_NAME", "CLUSTER_ENDPOINT"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

CLUSTER = args["CLUSTER_ENDPOINT"]
JDBC_URL = f"jdbc:aws-wrapper:postgresql://{CLUSTER}:5432/mydb"
JDBC_PLUGINS = "initialConnection,failover2,efm2,iam"


# 1. Driver side: read the watermark through the Python wrapper (long-lived process).
def read_watermark():
    conn = AwsWrapperConnection.connect(
        psycopg.Connection.connect,
        f"host={CLUSTER} dbname=mydb user=appuser",
        plugins="failover_v2,host_monitoring_v2,iam",
        wrapper_dialect="aurora-pg",
        iam_region="us-east-1",
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT max(ts) FROM watermarks WHERE job = %s", (args["JOB_NAME"],))
            return cur.fetchone()[0]
    finally:
        conn.close()


try:
    watermark = read_watermark()

    # 2. Bulk read from Aurora through the JDBC wrapper.
    df = (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", "software.amazon.jdbc.Driver")
        .option("user", "appuser")
        .option("dbtable", "events")
        .option("wrapperPlugins", JDBC_PLUGINS)
        .option("wrapperDialect", "aurora-pg")
        .load()
    )
    # max(ts) is NULL on the first run. Spark pushes this filter down to the database.
    if watermark is not None:
        df = df.filter(col("ts") > lit(watermark))

    # 3. Process and write back through the JDBC wrapper.
    processed = df.transform(my_transform)

    (
        processed.write.format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", "software.amazon.jdbc.Driver")
        .option("user", "appuser")
        .option("dbtable", "events_out")
        .option("wrapperPlugins", JDBC_PLUGINS)
        .option("wrapperDialect", "aurora-pg")
        .mode("append")
        .save()
    )
finally:
    release_resources()
```

## See also

- [Using Short-Lived Connections](./UsingShortLivedConnections.md)
- [Not For Executors: When the Python Wrapper Doesn't Fit](./NotForExecutors.md)
- [AWS Advanced JDBC Wrapper](https://github.com/aws/aws-advanced-jdbc-wrapper)
