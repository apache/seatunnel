import ChangeLog from '../changelog/connector-jdbc.md';

# DuckDB

> JDBC DuckDB Sink Connector

## Support DuckDB Version

- 0.8.x/0.9.x/0.10.x/1.x

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Write data to a DuckDB database file through JDBC. Supports batch and streaming modes and concurrent
writing. The DuckDB JDBC driver used by this connector does not provide an XA datasource, so the JDBC sink's
XA-based exactly-once option is unavailable for DuckDB. DuckDB runs in-process, so the connector
works against a local database file path (`jdbc:duckdb:/path/to/database.db`) or an in-memory database. The generated DECIMAL DDL is independent of the default locale.

## Using Dependency

### For Spark/Flink Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/org.duckdb/duckdb_jdbc) has been placed in directory `${SEATUNNEL_HOME}/plugins/`.

### For SeaTunnel Zeta Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/org.duckdb/duckdb_jdbc) has been placed in directory `${SEATUNNEL_HOME}/lib/`.

## Writing to an attached DuckLake catalog

Attach the lake on every JDBC connection using the driver's `session_init_sql_file` URL option (verified with DuckDB JDBC 1.3.1). For example, put the DuckLake `LOAD` and `ATTACH IF NOT EXISTS` statements below the `/* DUCKDB_CONNECTION_INIT_BELOW_MARKER */` marker in `/etc/duckdb/lake-init.sql` on each worker, as shown in the [DuckDB source guide](../source/DuckDB.md#reading-an-attached-ducklake-catalog). Then configure the JDBC sink with `url = "jdbc:duckdb:/var/lib/duckdb/work.db;session_init_sql_file=/etc/duckdb/lake-init.sql"`, `database = "lake"`, `table = "main.events"`, and `generate_sink_sql = true`. Here `database` is the attached DuckLake alias, **not** the PostgreSQL metadata database; `main.events` is the lake schema and table. The source guide also shows how to select a PostgreSQL metadata database and `METADATA_SCHEMA` separately. The target table must exist before an append-only job. Keep the init file and any object-store or metadata-catalog credentials available to each worker but outside version control. With DuckDB JDBC 1.3.1, concurrent writers against a SQLite-metadata DuckLake failed with a transaction error even in a direct JDBC reproduction; use one sink writer for that setup. A two-writer PostgreSQL-metadata/S3 run passed as a smoke test, but is not a concurrency guarantee. DuckLake writes through this path are JDBC batch writes; they do not imply XA-based exactly-once delivery.

For DuckLake-only jobs, the connection-private in-memory URL described in the source guide is also supported by this sink. If a local `work.db` is used, it must not be shared for read-write access by multiple worker JVMs; the shared lake is the metadata database and data path, not that local DuckDB file.

## Key Features

- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [timer flush](../../introduction/concepts/connector-v2-features.md)

> The generic JDBC sink implements exactly-once through XA transactions. The DuckDB JDBC driver does not
> provide an XA datasource; do not set `is_exactly_once = true` for DuckDB.

## Supported DataSource Info

| Datasource | Supported Versions                                       | Driver                  | Url                              | Maven                                                                 |
|------------|----------------------------------------------------------|-------------------------|----------------------------------|-----------------------------------------------------------------------|
| DuckDB     | Different dependency version has different driver class. | org.duckdb.DuckDBDriver | jdbc:duckdb:/path/to/database.db | [Download](https://mvnrepository.com/artifact/org.duckdb/duckdb_jdbc) |

## Data Type Mapping

| SeaTunnel Data Type                                                 | DuckDB Data Type |
|---------------------------------------------------------------------|------------------|
| BOOLEAN                                                             | BOOLEAN                   |
| TINYINT                                                             | TINYINT                   |
| SMALLINT                                                            | SMALLINT                  |
| INT                                                                 | INTEGER                   |
| BIGINT                                                              | BIGINT                    |
| DECIMAL(x,y)(Get the designated column's specified column size.<38) | DECIMAL(x,y)              |
| DECIMAL(x,y)(Get the designated column's specified column size.>38) | DECIMAL(38,y)             |
| FLOAT                                                               | FLOAT                     |
| DOUBLE                                                              | DOUBLE                    |
| STRING                                                              | VARCHAR                   |
| DATE                                                                | DATE                      |
| TIME                                                                | TIME                      |
| TIMESTAMP                                                           | TIMESTAMP                 |
| TIMESTAMP_TZ                                                        | TIMESTAMP WITH TIME ZONE  |
| BYTES                                                               | BLOB                      |
| ARRAY<br/>ROW<br/>MAP                                               | Not supported             |

When the DuckDB sink creates a table, SeaTunnel `TIMESTAMP` columns with scales 0, 3, 6 and 9 become `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP` and `TIMESTAMP_NS`, respectively. Intermediate positive scales use the next wider native precision; an unspecified scale retains the default `TIMESTAMP` mapping. An explicit scale 0 means whole seconds: automatic DDL now creates `TIMESTAMP_S` where it previously created a microsecond `TIMESTAMP`. Existing target tables are not migrated; check the declared source scale and target type before relying on fractional seconds.

The writer binds local `TIMESTAMP` values as timestamp text, preserving the wall clock of `LocalDateTime` and every fractional digit the target column supports. This avoids the tested DuckDB JDBC driver (1.3.1.0) shifting DST-gap values and Gregorian-cutover dates through its typed timestamp binding, or dropping sub-microsecond digits. SQL `NULL` remains `NULL`; other data types retain their existing JDBC binding.

DuckDB `TIME` values preserve microsecond precision when read or written through the JDBC connector. They represent a local time of day without a time zone.

## Sink Options

|                   Name                    |  Type   | Required |           Default            |                                                                                                                  Description                                                                                                                   |
|-------------------------------------------|---------|----------|------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                                       | String  | Yes      | -                            | The URL of the JDBC connection. Example: `jdbc:duckdb:/path/to/database.db`. For an in-memory DuckDB, use `jdbc:duckdb:`.                                                                                                                       |
| driver                                    | String  | Yes      | -                            | The jdbc class name used to connect to the remote data source. For DuckDB, the value is `org.duckdb.DuckDBDriver`.                                                                                                                              |
| username                                  | String  | No       | -                            | Connection instance user name. DuckDB does not require authentication for local files; leave empty unless you wrap it with a custom authenticator.                                                                                            |
| password                                  | String  | No       | -                            | Connection instance password. DuckDB does not require authentication for local files; leave empty unless you wrap it with a custom authenticator.                                                                                             |
| query                                     | String  | No       | -                            | Use this SQL to write upstream input data to the database, for example `INSERT ...`. When `query` is set, it has higher priority than `database`/`table`/`table_list`.                                                                       |
| database                                  | String  | No       | -                            | Select the current DuckDB catalog with `main` or `default`, or specify an attached catalog alias. If omitted, the upstream database name is inherited and must identify an attached catalog. Unknown names fail before save-mode handling. Applies to generated SQL; explicit `query` takes precedence. |
| table                                     | String  | No       | -                            | Use database and this table name to auto-generate SQL and write upstream input data to the database. This option is only used to auto-generate SQL when `generate_sink_sql = true`; when `query` is set, `query` takes precedence.                                                                |
| primary_keys                              | Array   | No       | -                            | This option is used to support operations such as `insert`, `delete`, and `update` when automatically generating SQL.                                                                                                                          |
| connection_check_timeout_sec              | Int     | No       | 30                           | The time in seconds to wait for the database operation used to validate the connection to complete.                                                                                                                                            |
| max_retries                               | Int     | No       | 0                            | The number of retries to submit a failed `executeBatch` call.                                                                                                                                                                                  |
| batch_size                                | Int     | No       | 1000                         | For batch writing, when the number of buffered records reaches `batch_size` or the time reaches `checkpoint.interval`, the data is flushed into the database.                                                                                  |
| is_exactly_once                           | Boolean | No       | false                        | Generic JDBC XA option. Keep `false` for DuckDB because its JDBC driver has no XA datasource.                                                                                                                                                  |
| generate_sink_sql                         | Boolean | No       | false                        | Generate SQL statements based on the database table you want to write to. Requires `database` and `table` (or `table_list`) to be configured.                                                                                                  |
| xa_data_source_class_name                 | String  | No       | -                            | Generic JDBC XA datasource class option. The DuckDB JDBC driver does not provide one, so this option cannot enable exactly-once for DuckDB.                                                                                                    |
| max_commit_attempts                       | Int     | No       | 3                            | The number of retries for transaction commit failures.                                                                                                                                                                                        |
| transaction_timeout_sec                   | Int     | No       | -1                           | The timeout after the transaction is opened, the default is `-1` (never timeout). Note that setting the timeout may affect exactly-once semantics.                                                                                             |
| auto_commit                               | Boolean | No       | true                         | Whether to enable automatic transaction commit. Set to `false` when `is_exactly_once = true`.                                                                                                                                                 |
| field_ide                                 | String  | No       | -                            | Identify whether the field needs to be converted when synchronizing from the source to the sink. `ORIGINAL` indicates no conversion is needed; `UPPERCASE` indicates conversion to uppercase; `LOWERCASE` indicates conversion to lowercase.     |
| properties                                | Map     | No       | -                            | Additional connection configuration parameters. When properties and URL have the same parameters, the priority is determined by the specific driver implementation. For DuckDB, properties take precedence over the URL.                         |
| common-options                            |         | No       | -                            | Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.                                                                                                                    |
| schema_save_mode                          | Enum    | No       | CREATE_SCHEMA_WHEN_NOT_EXIST | How to handle the existing table schema on the target side before the sync task starts. Supported values: `RECREATE_SCHEMA`, `CREATE_SCHEMA_WHEN_NOT_EXIST`, `ERROR_WHEN_SCHEMA_NOT_EXIST`, `IGNORE`.                                                     |
| data_save_mode                            | Enum    | No       | APPEND_DATA                  | How to handle existing data on the target side before the sync task starts. Supported values: `DROP_DATA`, `APPEND_DATA`, `CUSTOM_PROCESSING`, `ERROR_WHEN_DATA_EXISTS`.                                                                      |
| custom_sql                                | String  | No       | -                            | When `data_save_mode = CUSTOM_PROCESSING`, fill in the CUSTOM_SQL parameter. This is a SQL statement that runs before the synchronization task.                                                                                               |
| enable_upsert                             | Boolean | No       | true                         | Enable upsert by `primary_keys`. If the task only has `insert`, setting this parameter to `false` can speed up data import.                                                                                                                   |
| multi_table_sink_replica                  | Int     | No       | 1                            | The number of replicas for multi-table write. When `multi_table_sink_replica > 1`, the data is written to multiple tables in parallel.                                                                                                       |

### Tips

> Sink concurrency follows the job or pipeline parallelism. `partition_column` is a JDBC
> source option for splitting reads; it does not control how the sink distributes writes.

## Task Example

### Simple

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    parallelism = 1
    row.num = 1000
    schema = {
      fields {
        id = "int"
        name = "string"
        age = "int"
        email = "string"
      }
    }
  }
}

sink {
  Jdbc {
    url = "jdbc:duckdb:/tmp/test.db"
    driver = "org.duckdb.DuckDBDriver"
    query = "insert into sink_table(id, name, age, email) values(?, ?, ?, ?)"
    username = ""
    password = ""
  }
}
```

> Note: with the default `generate_sink_sql = false`, `query` is required. Set
> `generate_sink_sql = true` together with `database` and `table` instead if you want the
> INSERT statements to be generated for you.

### CDC (Change Data Capture) Event

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  MySQL-CDC {
    base-url = "jdbc:mysql://localhost:3306/test"
    username = "root"
    password = "123456"
    table-names = ["test.user"]
  }
}

sink {
  Jdbc {
    url = "jdbc:duckdb:/tmp/test.db"
    driver = "org.duckdb.DuckDBDriver"
    table = "sink_table"
    username = ""
    password = ""
    generate_sink_sql = true
    # You need to configure both database and table
    database = main
    table = "sink_table"
    primary_keys = ["id"]
  }
}
```


### Catalog selection and migration

`main` and `default` are reserved compatibility aliases for the current catalog (case-insensitive); do not use them as attached catalog aliases. Other names identify attached catalogs and are matched case-insensitively. SeaTunnel does not create or attach an unknown catalog automatically. Attach the requested alias on every connection through the initialization script.

For a DuckDB Sink fed by MySQL, PostgreSQL or another upstream, explicitly set `database = main` to retain the previous current-catalog target, or set `database` to the intended attached alias. Previously the upstream database name could be silently ignored; it is now validated, including when `schema_save_mode = IGNORE`. An explicit `query` bypasses generated table routing.

## Changelog

<ChangeLog />
