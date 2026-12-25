import ChangeLog from '../changelog/connector-jdbc.md';

# Snowflake

> JDBC Snowflake Sink Connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Write data to Snowflake through JDBC. The sink supports batch and streaming jobs, concurrent writes, and CDC events. Each batch flushes when `batch_size` rows are buffered, the time-based `batch_interval_ms` elapses, or a checkpoint is triggered.

## Database Dependency

> Please download the support list corresponding to 'Maven' and copy it to the '$SEATUNNEL_HOME/plugins/jdbc/lib/' working directory<br/>
> For example Snowflake datasource: cp snowflake-connector-java-xxx.jar $SEATUNNEL_HOME/plugins/jdbc/lib/

## Key Features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [x] [stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md) (via primary-key based insert-or-update)
- [x] [support multiple table write](../../introduction/concepts/connector-v2-features.md)
- [x] [timer flush](../../introduction/concepts/connector-v2-features.md)

## Supported DataSource Info

| Datasource | Supported versions                                   | Driver                                | Url                                          | Maven                                                          |
|------------|------------------------------------------------------|---------------------------------------|----------------------------------------------|----------------------------------------------------------------|
| Snowflake  | Different dependency version has different driver class. | net.snowflake.client.jdbc.SnowflakeDriver | jdbc:snowflake://<account_name>.snowflakecomputing.com | [Download](https://mvnrepository.com/artifact/net.snowflake/snowflake-jdbc) |

## Data Type Mapping

|                             Snowflake Data Type                             | SeaTunnel Data Type |
|-----------------------------------------------------------------------------|---------------------|
| BOOLEAN                                                                     | BOOLEAN             |
| TINYINT<br/>SMALLINT<br/>BYTEINT                                            | SHORT               |
| INT<br/>INTEGER                                                             | INT                 |
| BIGINT                                                                      | LONG                |
| DECIMAL<br/>NUMERIC<br/>NUMBER<br/>                                         | DECIMAL(p, s)       |
| DECIMAL(p, s) (with `p > 38`)                                               | DECIMAL(38, s - (p - 38)) (minimum scale 0) |
| REAL<br/>FLOAT4                                                             | FLOAT               |
| DOUBLE<br/>DOUBLE PRECISION<br/>FLOAT8<br/>FLOAT<br/>                       | DOUBLE              |
| CHAR<br/>CHARACTER<br/>VARCHAR<br/>STRING<br/>TEXT<br/>OBJECT              | STRING              |
| VARIANT                                                                    | JSON                |
| DATE                                                                        | DATE                |
| TIME                                                                        | TIME                |
| DATETIME<br/>TIMESTAMP<br/>TIMESTAMP_NTZ                                    | TIMESTAMP           |
| TIMESTAMP_LTZ<br/>TIMESTAMP_TZ                                              | TIMESTAMP_TZ        |
| BINARY<br/>VARBINARY                                                        | BYTES               |
| GEOGRAPHY<br/>GEOMETRY                                                      | STRING              |

When SeaTunnel generates the insert statement, JSON fields are wrapped with `PARSE_JSON` so their JSON structure is stored in Snowflake `VARIANT`. Snowflake does not allow `PARSE_JSON` inside a `VALUES` clause, so for a schema with JSON fields SeaTunnel generates the `INSERT INTO ... SELECT` form. For a user-defined `query`, SeaTunnel cannot rewrite the statement, so wrap each JSON placeholder with `PARSE_JSON(?)` yourself, using the `INSERT INTO ... SELECT` form, for example `INSERT INTO t (id, payload) SELECT ?, PARSE_JSON(?)`. The check only looks for `PARSE_JSON` anywhere in the query; it does not verify that every JSON placeholder is wrapped. If the sink schema contains JSON fields and the custom `query` does not reference `PARSE_JSON`, the sink fails when it is created (at job submission) with a message naming the JSON fields, instead of storing escaped strings in the `VARIANT` column.

When the sink creates a table, a SeaTunnel `DECIMAL(p, s)` column with `p > 38` is reduced to precision 38, with the scale reduced by the same overflow. SeaTunnel `BYTES` columns are created as Snowflake `GEOMETRY`.

## Sink Options

|                   Name                    |  Type   | Required | Default | Description                                                                                                                                                                                |
|-------------------------------------------|---------|----------|---------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                                       | String  | Yes      | -       | JDBC connection URL, for example `jdbc:snowflake://<account_name>.snowflakecomputing.com`. |
| driver                                    | String  | Yes      | -       | JDBC driver class name. Use `net.snowflake.client.jdbc.SnowflakeDriver` for Snowflake.                                                                                                     |
| schema_save_mode                          | Enum    | No       | CREATE_SCHEMA_WHEN_NOT_EXIST | How to handle the target table schema before writing: `RECREATE_SCHEMA`, `CREATE_SCHEMA_WHEN_NOT_EXIST`, `ERROR_WHEN_SCHEMA_NOT_EXIST`, `IGNORE`. For Snowflake, a created SeaTunnel `DECIMAL(p, s)` column with `p > 38` is reduced to precision 38. |
| data_save_mode                            | Enum    | No       | APPEND_DATA | How to handle existing data before writing: `DROP_DATA`, `APPEND_DATA`, `CUSTOM_PROCESSING` (runs the configured `custom_sql`), `ERROR_WHEN_DATA_EXISTS`.                                   |
| generate_sink_sql                         | Boolean | No       | false   | Generate sink SQL from `database`, `table`, and `primary_keys` instead of using a custom `query`. When `true`, `database` becomes required; omit `query` so the generated SQL is used — a nonblank `query` still takes precedence.                          |
| username                                  | String  | No       | -       | Username for the Snowflake account.                                                                                                                                                        |
| password                                  | String  | No       | -       | Password for the Snowflake account.                                                                                                                                                        |
| query                                     | String  | No       | -       | SQL used to write upstream rows. Takes precedence over `database`/`table` auto-generated SQL, and disables catalog-based optimizations (no auto-generated upsert).                          |
| database | String | Yes when `generate_sink_sql = true` | - | Target database used with `table` to generate write SQL. |
| table                                     | String  | No       | -       | Target table name. Used together with `database` and `generate_sink_sql` to generate writes.                                                                                              |
| primary_keys                              | Array   | No       | -       | Primary-key columns. Required when `generate_sink_sql = true` together with `enable_upsert = true` to build an upsert (insert-or-update) statement.                                        |
| connection_check_timeout_sec              | Int     | No       | 30      | Seconds to wait for the connection check before failing.                                                                                                                                   |
| max_retries                               | Int     | No       | 0       | Number of retries on `executeBatch` failures.                                                                                                                                              |
| batch_size                                | Int     | No       | 1000    | Buffered-row threshold that triggers a flush. Also flushes at `checkpoint.interval`.                                                                                                       |
| batch_interval_ms                         | Long    | No       | 0       | Maximum time (ms) between two flushes. `0` disables interval-based flushing.                                                                                                              |
| max_commit_attempts                       | Int     | No       | 3       | Number of retries on transaction-commit failures.                                                                                                                                          |
| transaction_timeout_sec                   | Int     | No       | -1      | Transaction timeout in seconds. `-1` means no timeout.                                                                                                                                     |
| auto_commit                               | Boolean | No       | true    | Whether to auto-commit each batch.                                                                                                                                                         |
| properties                                | Map     | No       | -       | Extra JDBC connection properties. When the same key appears in both `properties` and `url`, the precedence is driver-specific.                                                            |
| common-options                            |         | No       | -       | Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.                                                              |
| enable_upsert                             | Boolean | No       | true    | When `primary_keys` is set with `generate_sink_sql = true`, generate upsert SQL. The Snowflake dialect has no native upsert statement, so upsert is executed as client-side insert-or-update. Set to `false` if your input has no duplicate keys and you want the faster insert-only path.       |
| is_primary_key_updated                    | Boolean | No       | true    | Whether the primary key columns are updated when performing the update part of the client-side insert-or-update.                                                                                                                            |
| support_upsert_by_insert_only             | Boolean | No       | false   | Execute the upsert as an insert-only statement when the target table can tolerate it.                                                                                                                                                      |
| upsert_batch_key_ordered                  | Boolean | No       | false   | Sort standard upsert batches by primary key before flushing to reduce lock-order deadlocks; disabled by default and does not change custom query ordering.                                                                                  |

## Notes

- Use `query` when you want to fully control the `INSERT` statement and parameter order.
- Use `database`, `table`, and `primary_keys` (with `generate_sink_sql = true`) when SeaTunnel should generate sink SQL for insert, update, and delete events.
- Snowflake sink uses normal JDBC batch writes. The connector does not provide exactly-once guarantees for Snowflake.
- Keep Snowflake credentials out of shared examples, logs, and screenshots.

## Task Example

### Simple

This example reads 16 rows from a `FakeSource` and inserts them into `test_table` in Snowflake.

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    parallelism = 1
    plugin_output = "fake"
    row.num = 16
    schema = {
      fields {
        name = "string"
        age = "int"
      }
    }
  }
}

sink {
  Jdbc {
    url = "jdbc:snowflake://<account_name>.snowflakecomputing.com"
    driver = "net.snowflake.client.jdbc.SnowflakeDriver"
    username = "USER"
    password = "PASSWORD"
    query = "insert into test_table(name, age) values(?, ?)"
  }
}
```

Before running this job, create the target database and table in your Snowflake account.

### CDC Event

Configure `database`, `table`, and `primary_keys` so SeaTunnel can generate the right `INSERT`/`UPDATE`/`DELETE` SQL for CDC events.

```hocon
sink {
  Jdbc {
    url = "jdbc:snowflake://<account_name>.snowflakecomputing.com"
    driver = "net.snowflake.client.jdbc.SnowflakeDriver"
    username = "USER"
    password = "PASSWORD"
    generate_sink_sql = true
    database = "test"
    table = "sink_table"
    primary_keys = ["id", "name"]
  }
}
```

## Changelog

<ChangeLog />
