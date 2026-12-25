import ChangeLog from '../changelog/connector-cdc-sqlserver.md';

# SQL Server CDC

> Sql Server CDC source connector

## Support SQL Server Version

- server:2019 (Or later version for information only)

## Support Those Engines

> SeaTunnel Zeta<br/>
> Flink <br/>

## Key Features

- [ ] [batch](../../introduction/concepts/connector-v2-features.md)
- [x] [stream](../../introduction/concepts/connector-v2-features.md)
- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [ ] [column projection](../../introduction/concepts/connector-v2-features.md)
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [x] [support user-defined split](../../introduction/concepts/connector-v2-features.md)

## Description

The Sql Server CDC connector allows for reading snapshot data and incremental data from SqlServer database. This document
describes how to setup the Sql Server CDC connector to run SQL queries against SqlServer databases.

When `startup.mode = initial`, the connector first reads the snapshot of each monitored table using parallel splits,
then switches to incremental streaming from the LSN recorded at the end of the snapshot. Downstream consumers should
treat the snapshot phase as a one-time bootstrap and not rely on it for steady-state reads.

Snapshot backfill reads the CDC interval between each split's LOW and HIGH watermarks. HIGH is a
database-wide position, so changes in other tables can advance it while the selected table remains
idle. Once the complete, valid interval has been read, backfill completes even when that table has
no changes in the interval; it does not require a new write to the selected table. Changes beyond
HIGH remain for subsequent incremental streaming.
If CDC cleanup or a capture instance replacement has made the required range unavailable, the
snapshot split fails with an error. Its read position advances after the query, transaction cleanup,
and completion notification have succeeded.

:::tip

When discovering table columns via JDBC metadata, SeaTunnel filters metadata rows by the exact schema/table identifier to
avoid mixing columns from other tables (some drivers treat `schemaPattern`/`tableNamePattern` as SQL LIKE patterns). For
case-sensitive databases, make sure the configured identifier case matches the database.

:::

## Supported DataSource Info

| Datasource |                      Supported versions                       |                    Driver                    |                              Url                              |                                 Maven                                 |
|------------|---------------------------------------------------------------|----------------------------------------------|---------------------------------------------------------------|-----------------------------------------------------------------------|
| SqlServer  | <li> server:2019 (Or later version for information only)</li> | com.microsoft.sqlserver.jdbc.SQLServerDriver | jdbc:sqlserver://localhost:1433;databaseName=column_type_test | https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc |

## Using Dependency

### Install Jdbc Driver

#### For Spark/Flink Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc) has been placed in directory `${SEATUNNEL_HOME}/plugins/`.

#### For SeaTunnel Zeta Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc) has been placed in directory `${SEATUNNEL_HOME}/lib/`.

## Data Type Mapping

|                         SQLserver Data Type                          | SeaTunnel Data Type |
|----------------------------------------------------------------------|---------------------|
| CHAR<br/>VARCHAR<br/>NCHAR<br/>NVARCHAR<br/>TEXT<br/>NTEXT<br/>XML   | STRING              |
| BINARY<br/>VARBINARY<br/>IMAGE                                       | BYTES               |
| INTEGER<br/>INT                                                      | INT                 |
| SMALLINT<br/>TINYINT                                                 | SMALLINT            |
| BIGINT                                                               | BIGINT              |
| FLOAT(1~24)<br/>REAL                                                 | FLOAT               |
| DOUBLE<br/>FLOAT(>24)                                                | DOUBLE              |
| NUMERIC(p,s)<br/>DECIMAL(p,s)<br/>MONEY<br/>SMALLMONEY               | DECIMAL(p, s)       |
| TIMESTAMP                                                            | BYTES               |
| DATE                                                                 | DATE                |
| TIME(s)                                                              | TIME(s)             |
| DATETIME(s)<br/>DATETIME2(s)<br/>DATETIMEOFFSET(s)<br/>SMALLDATETIME | TIMESTAMP(s)        |
| BOOLEAN<br/>BIT<br/>                                                 | BOOLEAN             |

## Source Options

|                      Name                 |   Type   | Required | Default | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
|-------------------------------------------|----------|----------|---------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| username                                  | String   | Yes      | -       | Username to use when connecting to the SQL Server instance.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| password                                  | String   | Yes      | -       | Password to use when connecting to the database server.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| database-names                            | List     | Yes      | -       | Database name of the database to monitor.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| table-names                               | List     | Yes, if `table-pattern` is not set | - | Tables to monitor. Use the full table identifier: `databaseName.schemaName.tableName`. This option is mutually exclusive with `table-pattern`; configure exactly one of the two.                                                                                                                                                                                                                                                                                                                                                                                                                              |
| table-pattern                             | String   | Yes, if `table-names` is not set | - | Regular expression for tables to monitor. Use the full table identifier in the pattern, for example `column_type_test\\.dbo\\..*`. This option is mutually exclusive with `table-names`; configure exactly one of the two.                                                                                                                                                                                                                                                                                                                                                                                              |
| table-names-config                        | List     | No       | -       | Table config list. for example: [{"table": "db1.schema1.table1","primaryKeys": ["key1"],"snapshotSplitColumn": "key2"}]. The snapshotSplitColumn option must be configured with a unique key. If a non-unique column is provided, the configuration is ignored and SeaTunnel automatically selects an appropriate split column internally.                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| url                                       | String   | Yes      | -       | Empty or whitespace-only values are rejected during configuration validation. Nonblank values are not trimmed. URL has to be with database, like "jdbc:sqlserver://localhost:1433;databaseName=test". SQL Server JDBC connection properties in this URL, such as `encrypt` and `trustServerCertificate`, are forwarded to the CDC connection. An explicitly configured property in `debezium`, such as `database.trustServerCertificate`, takes precedence. |
| startup.mode                              | Enum     | No       | INITIAL | Optional startup mode for SqlServer CDC consumer. Valid values are `initial`, `earliest`, `latest`, and `timestamp`.<br/>`initial`: read the table snapshot first and then continue with incremental changes.<br/>`earliest`: start from the earliest available CDC LSN.<br/>`latest`: only read changes after the job starts.<br/>`timestamp`: start from the LSN resolved from `startup.timestamp`.                                                                                                                                                                                                                 |
| startup.timestamp                         | Long     | No       | -       | Start from the specified epoch timestamp (in milliseconds). This timestamp is converted with `server-time-zone` when `startup.mode = timestamp`.<br/> **Note, This option is required when** the **"startup.mode" option used `'timestamp'`.**                                                                                                                                                                                                                                                                                                                                                                  |
| stop.mode                                 | Enum     | No       | NEVER   | Optional stop mode for SqlServer CDC consumer, valid enumerations are "never".                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| incremental.parallelism                   | Integer  | No       | 1       | The number of parallel readers in the incremental phase.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| snapshot.split.size                       | Integer  | No       | 8096    | The split size (number of rows) of table snapshot, captured tables are split into multiple splits when read the snapshotof table.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| snapshot.fetch.size                       | Integer  | No       | 1024    | The maximum fetch size for per poll when read table snapshot.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| server-time-zone                          | String   | No       | JVM system time zone | The session time zone in database server. If not set, the JVM system default time zone (`ZoneId.systemDefault()`) is used. This value is also used when converting `startup.timestamp` to LSN. Set it explicitly when database time zone and JVM time zone are different.                                                                                                                                                                                                                                                                                                                                            |
| connect.timeout.ms                        | Long     | No       | 30000   | The maximum time in milliseconds that the connector should wait after trying to connect to the database server before timing out.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| connect.max-retries                       | Integer  | No       | 3       | The max retry times that the connector should retry to build database server connection.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| connection.pool.size                      | Integer  | No       | 20      | The connection pool size.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| chunk-key.even-distribution.factor.upper-bound | Double   | No       | 100     | The upper bound of the chunk key distribution factor. This factor is used to determine whether the table data is evenly distributed. If the distribution factor is calculated to be less than or equal to this upper bound (i.e., (MAX(id) - MIN(id) + 1) / row count), the table chunks would be optimized for even distribution. Otherwise, if the distribution factor is greater, the table will be considered as unevenly distributed and the sampling-based sharding strategy will be used if the estimated shard count exceeds the value specified by `sample-sharding.threshold`. The default value is 100.0. |
| chunk-key.even-distribution.factor.lower-bound | Double   | No       | 0.05    | The lower bound of the chunk key distribution factor. This factor is used to determine whether the table data is evenly distributed. If the distribution factor is calculated to be greater than or equal to this lower bound (i.e., (MAX(id) - MIN(id) + 1) / row count), the table chunks would be optimized for even distribution. Otherwise, if the distribution factor is less, the table will be considered as unevenly distributed and the sampling-based sharding strategy will be used if the estimated shard count exceeds the value specified by `sample-sharding.threshold`. The default value is 0.05.  |
| sample-sharding.threshold                 | Integer  | No       | 1000    | This configuration specifies the threshold of estimated shard count to trigger the sample sharding strategy. When the distribution factor is outside the bounds specified by `chunk-key.even-distribution.factor.upper-bound` and `chunk-key.even-distribution.factor.lower-bound`, and the estimated shard count (calculated as approximate row count / chunk size) exceeds this threshold, the sample sharding strategy will be used. This can help to handle large datasets more efficiently. The default value is 1000 shards.                                                                                   |
| inverse-sampling.rate                     | Integer  | No       | 1000    | The inverse of the sampling rate used in the sample sharding strategy. For example, if this value is set to 1000, it means a 1/1000 sampling rate is applied during the sampling process. This option provides flexibility in controlling the granularity of the sampling, thus affecting the final number of shards. It's especially useful when dealing with very large datasets where a lower sampling rate is preferred. The default value is 1000.                                                                                                                                                              |
| split.allow-sampling                      | Boolean  | No       | true    | Whether to allow sampling-based sharding strategy. When set to false, the system will fall back to unevenly-sized chunk splitting (iterative query approach) regardless of the shard count. The default value is true. |
| enable_concurrent_read                    | Boolean  | No       | true    | Whether to enable concurrent read with split during the snapshot phase. When set to false, the source skips split analysis and reads the table as a single split, which is useful for tables without indexes. The default value is true. |
| exactly_once                              | Boolean  | No       | false   | Enable exactly once semantic.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| debezium.*                                | config   | No       | -       | Pass-through Debezium's properties to Debezium Embedded Engine which is used to capture data changes from SqlServer server.<br/>See more about<br/>the [Debezium's SqlServer Connector properties](https://debezium.io/documentation/reference/1.9/connectors/sqlserver.html)                                                                                                                                                                                                                                                                                    |
| format                                    | Enum     | No       | DEFAULT | Optional output format for SqlServer CDC, valid enumerations are "DEFAULT"、"COMPATIBLE_DEBEZIUM_JSON".                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| schema-changes.enabled                    | Boolean  | No       | false   | Schema evolution is disabled by default. Now we only support `add column`、`drop column`、`rename column` and `modify column`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| schema-changes.behavior                   | Enum     | No       | evolve  | Controls events that survive `schema-changes.include` / `schema-changes.exclude` when `schema-changes.enabled = true`. Values are case-insensitive: `strict`, `evolve`, `ignore`. `ignore` drops comment-only events but fails on row-layout changes. Currently enforced on Flink only; not supported on Zeta or Spark. See [Schema change behavior](../../introduction/configuration/schema-evolution.md#schema-change-behavior). |
| schema-changes.include                     | List     | No       | -       | Only the listed schema change event types are sent downstream (when `schema-changes.enabled = true`). Empty means all are eligible. See [Schema change event filtering](#schema-change-event-filtering).                                                                                                                                                                                                                                                                                                                                                                                                             |
| schema-changes.exclude                     | List     | No       | -       | Schema change event types listed here are NOT sent downstream. Applied after `schema-changes.include`; exclude wins on conflict. See [Schema change event filtering](#schema-change-event-filtering).                                                                                                                                                                                                                                                                                                                                                                                                                 |
| common-options                            |          | no       | -       | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |

### Enable Sql Server CDC

1. Check whether the CDC Agent is enabled

> EXEC xp_servicecontrol N'querystate', N'SQLServerAGENT'; <br/>
> If the result is running, prove that it is enabled. Otherwise, you need to manually enable it

2. Enable the CDC Agent

> /opt/mssql/bin/mssql-conf setup

3. The result is as follows

> 1) Evaluation (free, no production use rights, 180-day limit)
> 2) Developer (free, no production use rights)
> 3) Express (free)
> 4) Web (PAID)
> 5) Standard (PAID)
> 6) Enterprise (PAID)
> 7) Enterprise Core (PAID)
> 8) I bought a license through a retail sales channel and have a product key to enter.

4. Set the CDC at the library level
   Set the library level below to enable CDC. At this level, all tables under the libraries of the enabled CDC automatically enable CDC

> USE TestDB; -- Replace with the actual database name <br/>
> EXEC sys.sp_cdc_enable_db;<br/>
> SELECT name, is_tracked_by_cdc  FROM sys.tables  WHERE name = 'table'; -- table Replace with the name of the table you want to check

5. Enable CDC for each table that SeaTunnel should read

> USE TestDB; -- Replace with the actual database name <br/>
> EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'full_types', @role_name = NULL, @supports_net_changes = 0;<br/>
> SELECT name, is_tracked_by_cdc FROM sys.tables WHERE name = 'full_types';

## Task Example

### Initial Read Simple

> In stream mode, CDC reads the existing table data during initialization and continues reading
> incrementally after the initial read completes. The following SQL DDL is for reference only.

```
env {
  # You can set engine configuration here
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  # This is a example source plugin **only for test and demonstrate the feature source plugin**
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Y.sa123456"
    startup.mode="initial"
    database-names = ["column_type_test"]
    table-names = ["column_type_test.dbo.full_types"]
    url = "jdbc:sqlserver://localhost:1433;databaseName=column_type_test"
  }
}

transform {
}

sink {
  console {
    plugin_input = "customers"
  }
}
```

### increment read Simple

> This is an incremental read that reads the changed data for printing

```
env {
  # You can set engine configuration here
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  # This is a example source plugin **only for test and demonstrate the feature source plugin**
  SqlServer-CDC {
   # Set up accurate one read
    exactly_once=true 
    plugin_output = "customers"
    username = "sa"
    password = "Y.sa123456"
    startup.mode="latest"
    database-names = ["column_type_test"]
    table-names = ["column_type_test.dbo.full_types"]
    url = "jdbc:sqlserver://localhost:1433;databaseName=column_type_test"
  }
}

transform {
}

sink {
  console {
    plugin_input = "customers"
  }
}
```

### Support custom primary key for table

```
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  SqlServer-CDC {
    url = "jdbc:sqlserver://localhost:1433;databaseName=column_type_test"
    username = "sa"
    password = "Y.sa123456"
    database-names = ["column_type_test"]
    
    table-names = ["column_type_test.dbo.simple_types", "column_type_test.dbo.full_types"]
    table-names-config = [
      {
        table = "column_type_test.dbo.full_types"
        primaryKeys = ["id"]
      }
    ]
  }
}

sink {
  console {
  }
}
```

### Read multiple tables

Use full table identifiers in `table-names`. Downstream sinks that support multi-table routing can use the source table
metadata to write each table to its own target table.

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Password!"
    database-names = ["column_type_test"]
    table-names = [
      "column_type_test.dbo.full_types",
      "column_type_test.dbo.full_types_2"
    ]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=column_type_test"
  }
}

sink {
  Jdbc {
    plugin_input = "customers"
    driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=column_type_test;encrypt=false"
    user = "sa"
    password = "Password!"
    generate_sink_sql = true
    database = "column_type_test"
    schema = "dbo"
    tablePrefix = "sink_"
    primary_keys = ["id"]
  }
}
```

### Start from a timestamp

When `startup.mode = "timestamp"`, `startup.timestamp` is an epoch millisecond value. Set `server-time-zone`
explicitly if the database server time zone differs from the JVM time zone.

```hocon
source {
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Password!"
    database-names = ["column_type_test"]
    table-names = ["column_type_test.dbo.full_types_custom_primary_key"]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=column_type_test"
    startup.mode = "timestamp"
    startup.timestamp = 1719820800000
    server-time-zone = "UTC"
    exactly_once = true
    table-names-config = [
      {
        table = "column_type_test.dbo.full_types_custom_primary_key"
        primaryKeys = ["id"]
      }
    ]
  }
}
```

### Heartbeat action

Use the `debezium.heartbeat.action.query` option to run an action whenever the connector emits a heartbeat event.
SQL Server's polling loop does not dispatch idle heartbeats on its own, so the action runs only when a heartbeat is
actually emitted. The action executes through the source database connection and updates the LSN tracking of SQL
Server's CDC; it does not
pin any consumer retention window and does not replace correctly configured CDC retention and outage/lag monitoring
(see [Microsoft's CDC cleanup documentation](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/administer-and-monitor-change-data-capture-sql-server#cleanup-job)).

```hocon
source {
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Password!"
    database-names = ["column_type_test"]
    table-names = ["column_type_test.dbo.full_types"]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=column_type_test"
    debezium {
      heartbeat.interval.ms = 100
      heartbeat.action.query = "INSERT INTO column_type_test.dbo.heartbeat (ts) VALUES (GETDATE())"
    }
  }
}
```

The heartbeat query runs on the source database connection, so the heartbeat table and the INSERT permission for it
must exist on the source database. Heartbeat writes do not delay change-table cleanup, which is retention based;
if a job falls behind by more than the retention period, the LSN range it needs may already have been cleaned up,
which can break resumable streaming jobs.

### Schema change event filtering

When `schema-changes.enabled = true`, you can further control which schema change event types are
propagated downstream using `schema-changes.include` / `schema-changes.exclude`.

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  SqlServer-CDC {
    plugin_output = "products"
    username = "sa"
    password = "Password!"
    database-names = ["schema_change_test"]
    table-names = ["schema_change_test.dbo.products"]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=schema_change_test"
    schema-changes.enabled = true
  }
}

sink {
  Jdbc {
    plugin_input = "products"
    driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=schema_change_test;encrypt=false"
    user = "sa"
    password = "Password!"
    generate_sink_sql = true
    database = "schema_change_test"
    table = "dbo.products_sink"
    batch_size = 1
    primary_keys = ["id"]
  }
}
```

Use these SeaTunnel-owned canonical names to filter schema events:

| Canonical name   | Operation                                            |
|------------------|------------------------------------------------------|
| `add.column`     | add a column                                         |
| `drop.column`    | drop a column                                        |
| `modify.column`  | change a column's type/attributes, name unchanged    |
| `change.column`  | rename a column, optionally re-type                  |
| `update.columns` | group alias for all four column-level changes above  |

Precedence is deterministic:

1. if `schema-changes.include` is set, only included event types are eligible;
2. `schema-changes.exclude` is then applied;
3. **exclude wins** when a type appears in both lists.

```hocon
source {
  SqlServer-CDC {
    # ...
    schema-changes.enabled = true
    schema-changes.include = ["add.column", "drop.column"]
    schema-changes.exclude = ["change.column"]
  }
}
```

**Data handling when `drop.column` is excluded.** For a retained **NOT NULL** column the `NULL` write is rejected
by the sink, so excluding `drop.column` for a NOT NULL column that the source has stopped supplying
will fail at the sink.

### Databases with special characters in the name

The `database-names` list and the `databaseName` parameter in the JDBC URL must use the exact identifier as stored on
the server. When the database name contains characters such as `-` or `.`, quote the database name in SQL but quote
the URL parameter literally. The connector does not URL-encode the database name automatically.

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Password!"
    database-names = ["test-db-name"]
    table-names = ["test-db-name.dbo.simple_table"]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=test-db-name"
    exactly_once = false
  }
}

sink {
  Jdbc {
    plugin_input = "customers"
    driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=test-db-name;encrypt=false"
    user = "sa"
    password = "Password!"
    generate_sink_sql = true
    database = "test-db-name"
    table = "dbo.simple_table_sink"
    batch_size = 1
    primary_keys = ["id"]
  }
}
```

### Database names containing a dot

A database name such as `LIS6.0` can be used in `table-names` and `table-names-config` as
`LIS6.0.dbo.LIS_ITEM`, with these limits:

- The database must be listed in `database-names`; a name with more than three dot-separated parts is rejected
  otherwise. Schema and table names must not contain `.`.
- `table-pattern` with such a database name is not tested.
- Row identities stay `database.schema.table` (`LIS6.0.dbo.LIS_ITEM`) in metrics, the `Metadata` transform and the
  Debezium, Canal and Maxwell JSON formats; the last two parts are read as schema and table, so the database part keeps its dots.

The `testDatabaseNameWithDot` case in `SqlServerCDCIT` runs this setup end to end with a JDBC sink.

## Changelog

<ChangeLog />
