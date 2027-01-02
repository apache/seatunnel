import ChangeLog from '../changelog/connector-cassandra.md';

# Cassandra

> Cassandra sink connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Write data to Apache Cassandra in batch mode.

The sink writes rows to an existing Cassandra table. If `fields` is not configured, the connector
uses all columns from the target Cassandra table schema. If `fields` is configured, only those
columns are written, and every configured field must exist in the target table.

The connector does not create keyspaces, tables, or missing columns. Prepare the target Cassandra
schema before starting the job.

## Supported DataSource Info

| Datasource | Supported Versions | Dependency |
|------------|--------------------|------------|
| Cassandra  | Universal          | [Download](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-cassandra) |

## Key Features

- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)

## Sink Options

| Name              | Type    | Required | Default     | Description |
|-------------------|---------|----------|-------------|-------------|
| host              | String  | Yes      | -           | Cassandra cluster address. Use `host:port`, and separate multiple hosts with commas. |
| keyspace          | String  | Yes      | -           | Cassandra keyspace used by the session. |
| table             | String  | Yes      | -           | Target Cassandra table name. |
| username          | String  | No       | -           | Cassandra username. Configure it together with `password`. |
| password          | String  | No       | -           | Cassandra password. Configure it together with `username`. |
| datacenter        | String  | No       | datacenter1 | Local datacenter name used by the Cassandra Java driver. |
| consistency_level | String  | No       | LOCAL_ONE   | Accepted for compatibility and validated, but currently NOT applied to write statements by this sink; writes use the driver default consistency level. |
| fields            | Array   | No       | -           | Target columns to write. If not set, all target table columns are used. |
| batch_size        | int     | No       | 5000        | Maximum number of rows buffered before one flush. |
| batch_type        | String  | No       | UNLOGGED    | Cassandra batch type. Supported driver values include `LOGGED`, `UNLOGGED`, and `COUNTER`. |
| async_write       | boolean | No       | true        | Whether to execute writes asynchronously. |
| common-options    |         | No       | -           | Sink plugin common parameters, such as `plugin_input`. |

### host [string]

All configured hosts are passed to the driver as bootstrap contact points. The driver can try another configured host when one is unavailable during initial connection. This does not change consistency levels or guarantee availability when no suitable node is reachable.

`Cassandra` cluster address, the format is `host:port` , allowing multiple `hosts` to be specified. Such as
`"cassandra1:9042,cassandra2:9042"`.

### keyspace [string]

The `Cassandra` keyspace.

### table [String]

The `Cassandra` table name.

### username [string]

`Cassandra` user username.

### password [string]

`Cassandra` user password.

### datacenter [String]

The `Cassandra` datacenter, default is `datacenter1`.

### consistency_level [String]

This option is parsed and validated (default `LOCAL_ONE`), but the current sink writer does not
apply it to write statements; writes use the driver default consistency level.

### fields [array]

The data fields that need to be written to `Cassandra`. If this option is not configured, the
connector reads the target table schema and writes all columns from that table.

When this option is configured, the field names must exist in the target Cassandra table and must
also exist in the upstream SeaTunnel row. The connector resolves every configured field once, when
the writer is initialized, so a field that is missing from the upstream row type fails the job at
startup, before the first row is read. The prepared statement binds its markers in the configured
field order, which stays authoritative even when the upstream row declares the fields in a
different order.

Use this option when the upstream row has extra fields that should not be written to Cassandra.

### batch_size [int]

The number of rows written through [Cassandra-Java-Driver](https://github.com/datastax/java-driver) each time,
default is `5000`. With `async_write = false`, the sink sends the buffered rows as one batch once
this many rows have arrived. With `async_write = true`, it waits for the asynchronous writes in
flight once this many rows have been sent, so no more than this many writes are in flight.

### batch_type [String]

The `Cassandra` batch processing mode, default is `UNLOGGED`.

### async_write [boolean]

Whether `cassandra` writes in asynchronous mode, default is `true`. In both modes, a row that
Cassandra rejects fails the job, and every row received before a checkpoint is written before the
checkpoint completes.

### common-options

Sink plugin common parameters. For details, see [Sink Common Options](../common-options/sink-common-options.md).

## Notes

- The target keyspace and table must already exist before the job starts.
- Values in `list`, `set` and `map` columns are converted like scalar columns. For example, an
  `ARRAY<STRING>` field can be written to a `list<uuid>`, `set<inet>` or `list<varint>` column.
  If two keys of a `map` become equal after the conversion, the job fails.
- `fields` is useful when the upstream row has extra columns. It is not a schema creation option.
- `async_write = true` (default) sends each row as an individual async statement, and the sink waits for the writes in flight once `batch_size` rows have been sent. With `async_write = false`, rows are grouped into one `batch_type` batch of at most `batch_size` statements per flush.
  At each checkpoint the sink writes the buffered rows and waits for the writes in flight, so the
  sink gives at-least-once delivery: a restored job may write some rows again.
- The sink drops the rows it still holds, without sending them, only when the engine aborts the
  writer: Spark does so after a failed write or checkpoint preparation, and Zeta after a failed
  checkpoint preparation. In other cases a failed task closes the sink normally, and closing writes
  the buffered rows first, so rows received before the failure can reach the table. Either way the
  engine writes the rows after the last checkpoint again when it retries the task or restores the
  job, as the at-least-once note above says.
- When it starts, the sink reads the primary key of the target table from the driver schema
  metadata, and reads the schema from the server once more if the table is missing there. A NULL
  key then fails the job with the table and column before anything is sent. If the primary key
  still cannot be read, the job fails with error `CASSANDRA-06`.
- The sink uses the Cassandra Java driver. Authentication options match the driver's terminology.
  Note that `consistency_level` is currently accepted but not applied to write statements; to
  change the write consistency level, adjust the driver default in your cluster/client setup.
- `batch_type = "UNLOGGED"` is the typical default. Use `LOGGED` for atomic batches when
  correctness outweighs throughput, or `COUNTER` for counter tables.

## Task Example

### Write to Cassandra

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Cassandra {
    host = "localhost:9042"
    username = "cassandra"
    password = "cassandra"
    datacenter = "datacenter1"
    keyspace = "test"
    cql = "select * from source_table"
    plugin_output = "source_table"
  }
}

sink {
  Cassandra {
    host = "localhost:9042"
    username = "cassandra"
    password = "cassandra"
    datacenter = "datacenter1"
    keyspace = "test"
    table = "sink_table"
    async_write = true
  }
}
```

### Write Selected Fields

```hocon
sink {
  Cassandra {
    host = "localhost:9042"
    username = "cassandra"
    password = "cassandra"
    datacenter = "datacenter1"
    keyspace = "test"
    table = "sink_table"
    fields = ["id", "c_int", "c_text"]
    batch_size = 1000
    batch_type = "UNLOGGED"
    async_write = true
  }
}
```

### Stream MySQL CDC Events Into Cassandra

Pipe MySQL CDC events through a Cassandra sink by mapping the CDC row kinds to the table
columns. Cassandra uses `INSERT` semantics per row, so a CDC `DELETE` is expressed by writing
a tombstone column (`is_deleted`) and filtering it out downstream if needed:

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}

source {
  MySQL-CDC {
    base-url = "jdbc:mysql://mysql:3306/test"
    username = "root"
    password = "mysqlpw"
    table-names = ["test.orders"]
  }
}

sink {
  Cassandra {
    host = "cassandra1:9042,cassandra2:9042"
    keyspace = "test"
    table = "orders"
    fields = ["id", "order_id", "customer", "amount", "is_deleted"]
    batch_size = 2000
    batch_type = "UNLOGGED"
    async_write = true
  }
}
```

> **Note:** The `is_deleted` column shown above is not produced by MySQL-CDC and is not
> derived from `RowKind` by the Cassandra sink. You must populate it yourself — either by
> carrying an `is_deleted` column in the upstream MySQL table, or by adding a Transform-V2
> (for example `sql` / `replace`) between the source and the sink that synthesizes it from
> the CDC `RowKind`. Without that, `DELETE` events will be written back to Cassandra as a
> regular upsert.

## Changelog

<ChangeLog />
