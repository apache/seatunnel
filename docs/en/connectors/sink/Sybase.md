import ChangeLog from '../changelog/connector-jdbc.md';

# Sybase

> JDBC Sybase Sink Connector

## Support Sybase Version

- Adaptive Server Enterprise (ASE) 15.7. The automated tests run against ASE 15.7 with jTDS 1.3.1; other versions are not tested.

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Write data to existing Sybase ASE tables through JDBC.

## Using Dependency

### For Spark/Flink Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/net.sourceforge.jtds/jtds) has been placed in directory `${SEATUNNEL_HOME}/plugins/`.

### For SeaTunnel Zeta Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/net.sourceforge.jtds/jtds) has been placed in directory `${SEATUNNEL_HOME}/lib/`.

## Key Features

- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)

## Supported DataSource Info

| Datasource | Supported versions              | Driver                           | Url                                                | Maven                                                                    |
|------------|---------------------------------|----------------------------------|----------------------------------------------------|--------------------------------------------------------------------------|
| Sybase     | Adaptive Server Enterprise 15.7 | net.sourceforge.jtds.jdbc.Driver | jdbc:jtds:sybase://localhost:5000/&lt;database&gt; | [Download](https://mvnrepository.com/artifact/net.sourceforge.jtds/jtds) |

## Write Behavior

| Configuration                                        | Behavior                                                                                                                                                                                  |
|------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `primary_keys` not set                               | Every row is written with `INSERT`. Use this only for insert-only input.                                                                                                                  |
| `primary_keys` set, `enable_upsert = true` (default) | Query-based upsert: the sink runs `SELECT 1 ... WHERE <primary key>` for each key, then `UPDATE` if the row exists or `INSERT` if it does not. Delete events run `DELETE` by primary key. |
| `primary_keys` set, `enable_upsert = false`          | Insert, update and delete events run plain `INSERT`, `UPDATE` and `DELETE`. Inserting a key that already exists fails.                                                                    |

If `primary_keys` is not set, the sink uses the primary key or unique key of the upstream table when one is available.

## Current Limitations

- **Concurrent writes to the same key can conflict.** The query-based upsert is not atomic. If two writers handle the same key at the same time, both can find no row and both can run `INSERT`, and one of them fails with a duplicate key error. Make sure only one writer handles each key.
- The target table must already exist. There is no Sybase catalog, so `schema_save_mode`, `data_save_mode` and automatic table creation have no effect.
- `MERGE`, XA exactly-once and schema evolution are not supported.
- Only the types in the mapping table below are supported. BINARY, VARBINARY, IMAGE, UNICHAR, UNIVARCHAR, UNITEXT, unsigned integer types, BIGDATETIME, BIGTIME and the binary rowversion TIMESTAMP type are not.
- TIME values are written with second precision; fractional seconds are dropped.
- Identifiers are quoted, and ASE object names are case-sensitive under the default sort order. Upstream field names must match the column names exactly.
- The jTDS driver is not bundled, and `connection_check_timeout_sec` has no effect with it because connections are validated with `SELECT 1`.

## Data Type Mapping

| SeaTunnel Data Type | Sybase Data Type                                       |
|---------------------|--------------------------------------------------------|
| BOOLEAN             | BIT                                                    |
| SMALLINT            | TINYINT<br/>SMALLINT                                   |
| INT                 | INTEGER<br/>INT                                        |
| BIGINT              | BIGINT                                                 |
| DECIMAL(p,s)        | NUMERIC(p,s)<br/>DECIMAL(p,s)<br/>MONEY<br/>SMALLMONEY |
| FLOAT               | REAL                                                   |
| DOUBLE              | FLOAT                                                  |
| STRING              | CHAR<br/>VARCHAR<br/>NCHAR<br/>NVARCHAR<br/>TEXT       |
| DATE                | DATE                                                   |
| TIME                | TIME                                                   |
| TIMESTAMP           | DATETIME<br/>SMALLDATETIME                             |

## Sink Options

| Name              | Type    | Required | Default | Description                                                                                                                 |
|-------------------|---------|----------|---------|-----------------------------------------------------------------------------------------------------------------------------|
| url               | String  | Yes      | -       | JDBC connection URL, for example `jdbc:jtds:sybase://127.0.0.1:5000/testdb`.                                                |
| driver            | String  | Yes      | -       | JDBC driver class name. Use `net.sourceforge.jtds.jdbc.Driver`.                                                             |
| username          | String  | No       | -       | Username for the Sybase instance.                                                                                           |
| password          | String  | No       | -       | Password for the Sybase instance.                                                                                           |
| generate_sink_sql | Boolean | No       | false   | Generate the write SQL from `database`, `table` and `primary_keys` instead of supplying `query`.                            |
| database          | String  | No       | -       | Target database. Required when `generate_sink_sql = true`.                                                                  |
| table             | String  | No       | -       | Target table including its owner, for example `dbo.users`.                                                                  |
| query             | String  | No       | -       | Custom SQL used to write upstream rows. Do not combine it with `generate_sink_sql = true`.                                  |
| primary_keys      | Array   | No       | -       | Key columns used for upsert, update and delete.                                                                             |
| enable_upsert     | Boolean | No       | true    | Whether to use the query-based upsert when `primary_keys` is set. See [Write Behavior](#write-behavior).                    |
| batch_size        | Int     | No       | 1000    | Number of buffered rows that triggers a flush.                                                                              |
| max_retries       | Int     | No       | 0       | Number of retries when a batch fails.                                                                                       |
| common-options    |         | No       | -       | Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details. |

For the remaining options, see [JDBC Sink](Jdbc.md#options).

## Task Example

Create the target table before running any of these jobs:

```sql
CREATE TABLE dbo.users (
  id int NOT NULL PRIMARY KEY,
  name varchar(100) NULL
)
```

### Simple

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 16
    schema = {
      fields {
        id = int
        name = string
      }
    }
  }
}

sink {
  Jdbc {
    url = "jdbc:jtds:sybase://localhost:5000/testdb"
    driver = "net.sourceforge.jtds.jdbc.Driver"
    username = "sa"
    password = "myPassword"
    generate_sink_sql = true
    database = "testdb"
    table = "dbo.users"
  }
}
```

### Upsert and Delete by Primary Key

Updates rows whose key already exists, inserts the others, and applies delete events.

```hocon
sink {
  Jdbc {
    url = "jdbc:jtds:sybase://localhost:5000/testdb"
    driver = "net.sourceforge.jtds.jdbc.Driver"
    username = "sa"
    password = "myPassword"
    generate_sink_sql = true
    database = "testdb"
    table = "dbo.users"
    primary_keys = ["id"]
  }
}
```

### Plain Insert, Update and Delete

Skips the existence query. Use it only when insert events never repeat an existing key.

```hocon
sink {
  Jdbc {
    url = "jdbc:jtds:sybase://localhost:5000/testdb"
    driver = "net.sourceforge.jtds.jdbc.Driver"
    username = "sa"
    password = "myPassword"
    generate_sink_sql = true
    database = "testdb"
    table = "dbo.users"
    primary_keys = ["id"]
    enable_upsert = false
  }
}
```

## Changelog

<ChangeLog />
