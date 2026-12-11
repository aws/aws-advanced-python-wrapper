# Database Dialects

The AWS Advanced Python Wrapper uses two types of dialects: driver dialects and database dialects. This page is on database dialects. To find out more about driver dialects, see [Driver Dialects](./DriverDialects.md).

## What are database dialects?

The AWS Advanced Python Wrapper requires an underlying driver, and it is meant to be compatible with any Python driver. Database dialects help the AWS Advanced Python Wrapper determine what kind of underlying database is being used. To function correctly, the AWS Advanced Python Wrapper requires details unique to specific databases such as the default port number or the method to get the current host from the database. These details can be defined and provided to the AWS Advanced Python Wrapper by using database dialects. 

## Configuration Parameters

| Name              | Required             | Description                                                                        | Example                                      |
|-------------------|----------------------|------------------------------------------------------------------------------------|----------------------------------------------|
| `wrapper_dialect` | No (see notes below) | The [dialect code](#list-of-available-dialect-codes) of the desired database type. | `DialectCode.AURORA_MYSQL` or `aurora-mysql` |

> **NOTES:** 
> 
> The `wrapper_dialect` parameter is not required. When it is not provided by the user, the AWS Advanced Python Wrapper will attempt to determine which of the existing dialects to use based on other connection details. However, if the dialect is known by the user, it is preferable to set the `wrapper_dialect` parameter because it will take time to resolve the dialect.

### Aurora DB Cluster Group Routing Endpoints

A [DB cluster group](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups.html) routing endpoint (`.rw-` or `.ro-` under `.db-cluster-group.`) gets `aurora-db-cluster-group-mysql` or `aurora-db-cluster-group-pg` from its host name alone, and the host list stays the routing endpoint. The wrapper does not query the endpoint. The routing layer forwards each statement on a mapped database to a member cluster, so the answer would describe that member rather than the router.

An [Aurora data group](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-data-groups.html) endpoint reaches a real DB cluster, so it resolves like any other RDS host.

### List of Available Dialect Codes

Dialect codes specify what kind of database any connections will be made to.

| Dialect Code Reference       | Value                        | Database                                                                                                                                           |
|------------------------------|------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------|
| `AURORA_MYSQL`               | `aurora-mysql`               | Aurora MySQL                                                                                                                                       |
| `GLOBAL_AURORA_MYSQL`        | `global-aurora-mysql`        | [Aurora Global Database MySQL](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-global-database-getting-started.html)           |
| `MULTI_AZ_CLUSTER_MYSQL`     | `multi-az-mysql`             | [Amazon RDS MySQL Multi-AZ DB Cluster Deployments](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/multi-az-db-clusters-concepts.html)      |
| `RDS_MYSQL`                  | `rds-mysql`                  | Amazon RDS MySQL                                                                                                                                   |
| `MYSQL`                      | `mysql`                      | MySQL                                                                                                                                              |
| `AURORA_DB_CLUSTER_GROUP_MYSQL` | `aurora-db-cluster-group-mysql` | [Aurora MySQL DB cluster group routing endpoint](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-connection-management.html) |
| `AURORA_PG`                  | `aurora-pg`                  | Aurora PostgreSQL                                                                                                                                  |
| `GLOBAL_AURORA_PG`           | `global-aurora-pg`           | [Aurora Global Database PostgreSQL](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-global-database-getting-started.html)      |
| `MULTI_AZ_CLUSTER_PG`        | `multi-az-pg`                | [Amazon RDS PostgreSQL Multi-AZ DB Cluster Deployments](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/multi-az-db-clusters-concepts.html) |
| `RDS_PG`                     | `rds-pg`                     | Amazon RDS PostgreSQL                                                                                                                              |
| `PG`                         | `pg`                         | PostgreSQL                                                                                                                                         |
| `AURORA_DB_CLUSTER_GROUP_PG` | `aurora-db-cluster-group-pg` | [Aurora PostgreSQL DB cluster group routing endpoint](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-connection-management.html) |
| `CUSTOM`                     | `custom`                     | See [custom dialects](#custom-dialects). This code is not required when using custom dialects.                                                     |
| `UNKNOWN`                    | `unknown`                    | Unknown. Although this code is available, do not use it as it will result in errors.                                                               |

The wrapper has no MariaDB dialect. A MariaDB server reached through `mysql-connector-python` or `aiomysql` uses the `mysql` dialect.

> [!NOTE]
> The code names above are the values this wrapper accepts. Other AWS Advanced Wrappers spell some of them differently, so a `multi-az-pg` here is `rds-multi-az-pg-cluster` in the JDBC wrapper. Read the dialect list for the wrapper you are configuring.

## Custom Dialects

If you are interested in using the AWS Advanced Python Wrapper but your desired database type is not currently supported, it is possible to create a custom dialect.

To create a custom dialect, implement the [`DatabaseDialect`](../../aws_advanced_python_wrapper/database_dialect.py) class. For databases clusters that are aware of their topology, the `TopologyAwareDatabaseDialect` interface should also be implemented. See the following classes in the [Database Dialect file](../../aws_advanced_python_wrapper/database_dialect.py) for examples:
- PgDialect is a generic dialect that should work with any PostgreSQL database.
- AuroraPgDialect is an extension of PgDialect, but also implements the `TopologyAwareDatabaseDialect` interface.

Once the custom dialect class has been created, tell the AWS Advanced Python Wrapper to use it by setting the `custom_dialect` attribute in the `DialectManager` class. It is not necessary to set the `wrapper_dialect` parameter. See below for an example:

```python
custom_dialect: Dialect = CustomDialect()
DialectManager.custom_dialect = custom_dialect
```
