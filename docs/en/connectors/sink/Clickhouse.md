import ChangeLog from '../changelog/connector-clickhouse.md';

# Clickhouse

> Clickhouse sink connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key Features

- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)

> The Clickhouse sink can reduce duplicate effects through idempotent writing when the target table engine supports deduplication, such as `AggregatingMergeTree` or `ReplacingMergeTree`. It is not marked as exactly-once because the guarantee depends on the target table design.

- [x] [support multiple table sink](../../introduction/concepts/connector-v2-features.md)
- [x] [timer flush](../../introduction/concepts/connector-v2-features.md)

## Description

Used to write data to Clickhouse.

## Connectivity dry-run

`--dry-run connect` checks the first configured `host`, using the sink's connection
settings and a read-only query against `system.tables`. It does not create a writer,
read business rows, run `custom_sql`, or execute schema/data save modes.

- With `schema_save_mode = ERROR_WHEN_SCHEMA_NOT_EXIST`, the target table must be
  visible in `system.tables`. A missing or invisible target fails validation.
- Other schema save modes allow a missing table. A missing database is also allowed
  for creation modes; validation does not create either object or verify creation permissions.
- Connect and socket timeouts are capped at 10 seconds, preserving shorter positive
  values. Server query time is capped at 10 seconds, retries/failover are disabled,
  and the check does not reuse a configured session. These overrides apply only to dry-run.
- `clickhouse.config.custom_http_params` is not supported by dry-run because it can
  add SQL to the request. A custom `X-ClickHouse-Query-Id` header is also rejected to
  avoid reusing a running query's identifier. An empty username, or a non-default username with an empty
  password, is rejected: the current sink cannot resolve those credentials without
  falling back to the driver's default account. The default user with an empty password
  is supported.

Successful validation confirms this metadata connection, not field/type compatibility,
write or DDL permissions, `ERROR_WHEN_DATA_EXISTS`, custom SQL correctness, or connectivity
to every shard in `split_mode`. Clickhouse source and ClickhouseFile sink are unchanged.

## Supported DataSource Info

In order to use the Clickhouse connector, the following dependencies are required.
They can be downloaded via install-plugin.sh or from the Maven central repository.

| Datasource | Supported Versions | Dependency                                                                               |
|------------|--------------------|------------------------------------------------------------------------------------------|
| Clickhouse | universal          | [Download](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-clickhouse) |

## Data Type Mapping

The table describes ClickHouse write types. For automatic table creation, `ClickhouseTypeConverter.reconvert` generates `String`, `Int32`, and `Int64` for SeaTunnel `STRING`, `INT`, and `BIGINT`, respectively. Other types shown in those rows apply to existing columns.

| SeaTunnel Data Type |                                                             Clickhouse Data Type                                                              |
|---------------------|-----------------------------------------------------------------------------------------------------------------------------------------------|
| STRING              | String / Int128 / UInt128 / Int256 / UInt256 / Point / Ring / Polygon MultiPolygon                                                            |
| TINYINT             | Int8                                                                                                                                          |
| SMALLINT            | Int16                                                                                                                                         |
| INT                 | Int8 / UInt8 / Int16 / UInt16 / Int32                                                                                                         |
| BIGINT              | Int64 / UInt32 / UInt64 / IntervalYear / IntervalQuarter / IntervalMonth / IntervalWeek / IntervalDay / IntervalHour / IntervalMinute / IntervalSecond |
| BOOLEAN             | Bool                                                                                                                                          |
| DOUBLE              | Float64                                                                                                                                       |
| DECIMAL             | Decimal                                                                                                                                       |
| FLOAT               | Float32                                                                                                                                       |
| DATE                | Date                                                                                                                                          |
| TIMESTAMP           | DateTime64                                                                                                                                    |
| TIME                | String                                                                                                                                        |
| ARRAY               | Array                                                                                                                                         |
| MAP                 | Map                                                                                                                                           |

### Timezone-aware timestamps

Scalar `TIMESTAMP_TZ` values can be written to existing `DateTime` and `DateTime64` columns, including nullable columns. The sink preserves the instant represented by the input offset. `DateTime` stores whole seconds; `DateTime64` stores fractional seconds up to the target column's precision. ClickHouse uses a column-level timezone and does not retain the original offset of each row.

The sink uses explicit UTC conversions for these fields, including update and delete conditions. Inserts containing these fields use the driver's SQL-based batching instead of its binary input path. Inserts without these fields retain the existing path.

When the sink creates a table, scalar `TIMESTAMP_TZ` fields use `DateTime64(scale, 'UTC')`. The source column's scale must be between 0 and 9. The sink uses scale 9 when the source provides no scale. The generated column uses the selected `DateTime64` scale's supported range.

## Sink Options

|                 Name                  |  Type   | Required | Default |                                                                                                                                                 Description                                                                                                                                                 |
|---------------------------------------|---------|----------|---------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| host                                  | String  | Yes      | -       | `ClickHouse` cluster address, the format is `host:port` , allowing multiple `hosts` to be specified. Such as `"host1:8123,host2:8123"`.                                                                                                                                                                     |
| database                              | String  | Yes      | -       | The `ClickHouse` database.                                                                                                                                                                                                                                                                                  |
| table                                 | String  | Yes      | -       | The table name.                                                                                                                                                                                                                                                                                             |
| username                              | String  | Yes      | -       | `ClickHouse` user username.                                                                                                                                                                                                                                                                                 |
| password                              | String  | Yes      | -       | `ClickHouse` user password.                                                                                                                                                                                                                                                                                 |
| clickhouse.config                     | Map     | No       |         | In addition to the above mandatory parameters that must be specified by `clickhouse-jdbc` , users can also specify multiple optional parameters, which cover all the [parameters](https://github.com/ClickHouse/clickhouse-jdbc/tree/master/clickhouse-client#configuration) provided by `clickhouse-jdbc`. |
| bulk_size                             | int     | No       | 20000   | The number of rows written through [Clickhouse-jdbc](https://github.com/ClickHouse/clickhouse-jdbc) each time, the `default is 20000`.                                                                                                                                                                      |
| split_mode                            | Boolean | No       | false   | Only applies when the target ClickHouse table uses the `Distributed` engine. SeaTunnel splits distributed-table writes and writes directly to the shard-local table of one replica (`replica_num = 1`) of each shard. The connector does not verify the table layout: when a shard has multiple replicas that must stay consistent, the shard-local tables must be replicated (for example `ReplicatedMergeTree`) so that a direct write reaches the other replicas of the shard. `internal_replication` only controls how the `Distributed` engine forwards inserts; it is bypassed in `split_mode` and does not replicate a direct write to a shard-local table. Leave `split_mode` off when a shard has multiple replicas and its shard-local tables are not replicated; a shard with a single replica needs no replication. |
| sharding_key                          | String  | No       | -       | Field used by the sharding algorithm when `split_mode=true`. If it is not configured, the target shard is selected randomly.                                                                                                                                                                                |
| primary_key                           | String  | No       | -       | Primary key column list used to handle INSERT/UPDATE/DELETE changelog rows. Use commas for multiple columns, for example `id,name`.                                                                                                                                                                         |
| support_upsert                        | Boolean | No       | false   | Whether to query by `primary_key` before writing and perform upsert-style writes.                                                                                                                                                                                                                           |
| allow_experimental_lightweight_delete | Boolean | No       | false   | Allows DELETE changelog rows to use ClickHouse lightweight delete on `*MergeTree` table engines.                                                                                                                                                                                                            |
| schema_save_mode                     | Enum    | No       | CREATE_SCHEMA_WHEN_NOT_EXIST | Schema save mode. Please refer to the `schema_save_mode` section below.                                                                                                                                                                                                                  |
| data_save_mode                       | Enum    | No       | APPEND_DATA                  | Data save mode. Please refer to the `data_save_mode` section below.                                                                                                                                                                                                                      |
| custom_sql                           | String  | No       | -                            | Required when `data_save_mode = CUSTOM_PROCESSING`. The SQL is executed before the synchronization task starts.                                                                                                                                                                           |
| save_mode_create_template            | String  | No       | see below                    | Template used to create the ClickHouse table when schema save mode creates a table.                                                                                                                                                                                                      |
| server_time_zone                     | String  | No       | JVM system default           | The session time zone of the ClickHouse server. Defaults to the JVM system time zone (`ZoneId.systemDefault()`).                                                                                                                                              |
| multi_table_sink_replica             | Int     | No       | 1                            | The number of sink writer replicas per table in a multi-table job. When `multi_table_sink_replica > 1`, each table is written by multiple writer replicas in parallel. Must be at least 1.                                                                      |
| common-options                        |         | No       | -       | Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.                                                                                                                                                                                                |

### schema_save_mode [Enum]

Before starting the synchronization task, choose different processing options for the existing table schema.  
Option descriptions:  
`RECREATE_SCHEMA`: Create the table if it does not exist; drop and recreate the table when saving.  
`CREATE_SCHEMA_WHEN_NOT_EXIST`: Create the table if it does not exist; skip if the table already exists.  
`ERROR_WHEN_SCHEMA_NOT_EXIST`: Throw an error if the table does not exist.  
`IGNORE`: Ignore the processing of the table.

### data_save_mode [Enum]

Before starting the synchronization task, choose different processing options for the existing data on the target side.  
Option descriptions:  
`DROP_DATA`: Retain the database schema but delete the data.  
`APPEND_DATA`: Retain the database schema and the data.  
`CUSTOM_PROCESSING`: Custom user-defined processing.  
`ERROR_WHEN_DATA_EXISTS`: Throw an error if data exists.

### save_mode_create_template

Automatically create Clickhouse tables using templates.  
The table creation statements will be generated based on the upstream data types and schema. The default template can be modified as needed.

Default template:
```sql
CREATE TABLE IF NOT EXISTS `${database}`.`${table}` (
    ${rowtype_primary_key},
    ${rowtype_fields}
) ENGINE = MergeTree()
ORDER BY (${rowtype_primary_key})
PRIMARY KEY (${rowtype_primary_key})
SETTINGS
    index_granularity = 8192
COMMENT '${comment}';
```

If custom fields are added to the template, for example, adding an `id` field:

```sql
CREATE TABLE IF NOT EXISTS `${database}`.`${table}` (
    id,
    ${rowtype_fields}
) ENGINE = MergeTree()
    ORDER BY (${rowtype_primary_key})
    PRIMARY KEY (${rowtype_primary_key})
    SETTINGS
    index_granularity = 8192
COMMENT '${comment}';
```

The connector will automatically retrieve the corresponding types from the upstream source and fill in the template, removing the `id` field from the `rowtype_fields`. This method can be used to modify custom field types and attributes.

The following placeholders can be used:

- `database`: Retrieves the database from the upstream schema.
- `table`: Retrieves the table name from the upstream schema. (`table_name` is a deprecated alias that still works.)
- `rowtype_fields`: Retrieves all fields from the upstream schema and automatically maps them to Clickhouse field descriptions.
- `rowtype_primary_key`: Retrieves the primary key from the upstream schema (this may be a list).
- `rowtype_unique_key`: Retrieves the unique key from the upstream schema (this may be a list).
- `comment`: Retrieves the table comment from the upstream schema.

### Zeta Timer Flush

This engine-level capability is available only in Zeta. Configure `sink.flush.interval` in `env` to periodically write buffered rows through ClickHouse JDBC even when `bulk_size` has not been reached. Spark and Flink do not trigger this scheduled flush.

:::tip

ClickHouse timer flush does not provide 2PC exactly-once semantics. The ClickHouse Sink remains at-least-once, and retries or task restarts may insert rows again. When duplicate handling is required, design the target table with a suitable deduplication engine and deterministic keys.

:::

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 300000
  sink.flush.interval = 5000
}

sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "seatunnel_table"
    username = "default"
    password = ""
    bulk_size = 10000
  }
}
```

## ClickhouseFile Sink

Besides the `Clickhouse` sink plugin above, this connector also provides the `ClickhouseFile` sink plugin
(factory identifier `ClickhouseFile`). Instead of writing rows over JDBC, it feeds the data to a local
`clickhouse-local` program to generate ClickHouse part files, copies the generated files to the target
ClickHouse server nodes (`scp` or `rsync`), and attaches them to the target table. This is usually much faster than row-by-row inserts for large batch writes.

Set `table` to an existing ClickHouse `Distributed` table. The sink reads its cluster and backing
local table from the `Distributed` definition before writing.

The `ClickhouseFile` sink reads only these options from [Sink Options](#sink-options) above: `host`,
`database`, `table`, `username`, `password`, `clickhouse.config`, `sharding_key` and `server_time_zone`.
Other sink options (such as `bulk_size`, `split_mode`, `primary_key`, `support_upsert`,
`schema_save_mode` or `data_save_mode`) are not part of its option rule and have no effect here.
The plugin-specific options are:

| Name                  | Type    | Required | Default                              | Description                                                                                                                                                                     |
|-----------------------|---------|----------|--------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| clickhouse_local_path | String  | Yes      | -                                    | Path of the `clickhouse-local` program used by the ClickhouseFile sink.                                                                                                          |
| copy_method           | Enum    | No       | scp                                  | Method used to copy the generated part files to the ClickHouse server nodes. Supported values: `scp`, `rsync`.                                                                    |
| compatible_mode       | Boolean | No       | false                                | In lower ClickHouse versions the `clickhouse-local` program does not support the `--path` parameter; enable this mode to emulate the `--path` behavior in another way.             |
| node_free_password    | Boolean | No       | false                                | Whether password-free login is configured between the SeaTunnel nodes and the ClickHouse server nodes. File transfer uses `scp`/`rsync`, so SeaTunnel needs access to the ClickHouse server nodes. Set this to `true` when password-free login is configured; otherwise configure the node passwords in `node_pass`. |
| node_pass | Array | Yes | - | SSH entries for the shard nodes. Use the shard hostname reported by `system.clusters` as `node_address`. Each entry requires `node_address` and `password`. `username` defaults to `root`. With passwordless SSH as `root`, set `node_free_password = true` and `node_pass = []`. |
| key_path              | String  | No       | -                                    | Path of the `rsync`/`ssh` key file used by file transfer.                                                                                                                        |
| file_fields_delimiter | String  | No       | `\t`                                 | ClickhouseFile temporarily stores data in CSV format. If a row contains this delimiter the generated file may break; avoid it with this option. The value must be exactly one character. |
| file_temp_path        | String  | No       | /tmp/seatunnel/clickhouse-local/file | Local directory where ClickhouseFile stores temporary files.                                                                                                                     |

### ClickhouseFile Sink Configuration Example

Add this sink block to a job with your source. Use the hostname and SSH credentials for each shard in your cluster.

```hocon
sink {
  ClickhouseFile {
    host = "localhost:8123"
    database = "default"
    table = "seatunnel_table_dist"
    username = "default"
    password = ""
    clickhouse_local_path = "/usr/local/clickhouse/clickhouse"
    copy_method = "rsync"
    node_pass = [
      { node_address = "shard1.example.com", username = "ssh_user", password = "ssh_password" }
    ]
    file_temp_path = "/tmp/seatunnel/clickhouse-local/file"
  }
}
```

## Example Configurations and Cases

### How to Create a Clickhouse Data Synchronization Jobs

The following example demonstrates how to create a data synchronization job that writes randomly generated data to a Clickhouse database:

```bash
# Set the basic configuration of the task to be performed
env {
  parallelism = 1
  job.mode = "BATCH"
  checkpoint.interval  = 1000
}

source {
  FakeSource {
      row.num = 2
      bigint.min = 0
      bigint.max = 10000000
      split.num = 1
      split.read-interval = 300
      schema {
        fields {
          c_bigint = bigint
        }
      }
    }
}

sink {
  Clickhouse {
    host = "127.0.0.1:8123"
    database = "default"
    table = "test"
    username = "xxxxx"
    password = "xxxxx"
  }
}
```

> Tips:
>
> 1.[SeaTunnel Deployment Document](../../getting-started/locally/deployment.md). <br/>
> 2.The table to be written to needs to be created in advance before synchronization.<br/>
> 3.When sink is writing to the ClickHouse table, you don't need to set its schema because the connector will query ClickHouse for the current table's schema information before writing.<br/>

### Clickhouse Sink Config

```hocon
sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "fake_all"
    username = "xxxxx"
    password = "xxxxx"
    clickhouse.config = {
      max_rows_to_read = "100"
      read_overflow_mode = "throw"
    }
  }
}
```

### Split Mode

```hocon
sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "fake_all"
    username = "xxxxx"
    password = "xxxxx"
    
    # split mode options
    split_mode = true
    sharding_key = "age"
  }
}
```

### CDC(Change data capture) Sink

For changelog rows, configure `primary_key` so the connector can map `UPDATE` and `DELETE` rows to target rows.
Configure `support_upsert=true` when the sink should query by primary key before writing.

```hocon
sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "fake_all"
    username = "xxxxx"
    password = "xxxxx"
    
    # cdc options
    primary_key = "id"
    support_upsert = true
  }
}
```

### CDC(Change data capture) for *MergeTree engine

For CDC-style update/delete rows, configure `primary_key`. Set `allow_experimental_lightweight_delete=true` only when the target `*MergeTree` table can use ClickHouse lightweight delete.

With these settings, the sink defaults `jdbcCompliant` to `false` on the write connection so the JDBC driver preserves `DELETE FROM`.
An explicit `jdbcCompliant` value in `clickhouse.config` takes precedence. Setting it to `true` can cause the driver to rewrite the statement as `ALTER TABLE ... DELETE`.

```hocon
sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "fake_all"
    username = "xxxxx"
    password = "xxxxx"
    
    # cdc options
    primary_key = "id"
    support_upsert = true
    allow_experimental_lightweight_delete = true
  }
}
```

### CDC Changelog Sink

When the upstream is a changelog source (for example MySQL CDC or Postgres CDC), the rows contain `INSERT`,
`UPDATE_BEFORE`/`UPDATE_AFTER`, and `DELETE` events. Configure `primary_key` so the sink can map `UPDATE` and
`DELETE` rows to the right target row, and pair with `support_upsert = true` if the target table does not already
provide a deduplication engine.

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    schema = {
      fields {
        pk_id = bigint
        name = string
        score = int
      }
    }
    rows = [
      { kind = INSERT,    fields = [1, "A",   100] }
      { kind = INSERT,    fields = [2, "B",   100] }
      { kind = INSERT,    fields = [3, "C",   100] }
      { kind = UPDATE_BEFORE, fields = [1, "A",   100] }
      { kind = UPDATE_AFTER,  fields = [1, "A_1", 100] }
      { kind = DELETE,        fields = [2, "B",   100] }
    ]
  }
}

sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "sink_table"
    username = "default"
    password = ""
    primary_key = "pk_id"
  }
}
```

### Multiple table Sink Cases

In ClickHouse, create the following two data tables in advance:

```
create table if not exists `default`.multi_sink_table1(
     `c_string`          String,
     `c_boolean`         Boolean,
     `c_tinyint`         Int8,
     `c_smallint`        Int16,
     `c_int`             Int32,
     `c_bigint`          Int64,
     `c_float`           Float32,
     `c_double`          Float64,
     `c_decimal`         Decimal(30, 8),
     `c_date`            Date,
     `c_time`            DateTime64,
     `c_map`             Map(String, Int32),
     `c_array`           Array(Int32)
)engine=Memory
comment '''N''-N';

create table if not exists `default`.multi_sink_table2 as `default`.multi_sink_table1;
```

Then, the configuration to be used is referred to as follows: 

```
env {
  parallelism = 1
  job.mode = "BATCH"
  job.name = "fake_to_clickhouse_with_multi_table"
}

source {
  FakeSource {
    tables_configs = [
      {
        schema = {
          table = "multi_sink_table1"
          fields {
            c_string = string
            c_boolean = boolean
            c_tinyint = tinyint
            c_smallint = smallint
            c_int = int
            c_bigint = bigint
            c_float = float
            c_double = double
            c_decimal = "decimal(30, 8)"
            c_date = date
            c_time = timestamp
            c_map = "map<string, int>"
            c_array = "array<int>"
          }
        }
        row.num = 100
      },
      {
        schema = {
          table = "multi_sink_table2"
          fields {
            c_string = string
            c_boolean = boolean
            c_tinyint = tinyint
            c_smallint = smallint
            c_int = int
            c_bigint = bigint
            c_float = float
            c_double = double
            c_decimal = "decimal(30, 8)"
            c_date = date
            c_time = timestamp
            c_map = "map<string, int>"
            c_array = "array<int>"
          }
        }
        row.num = 100
      }
    ]
    plugin_output = "multi_sink_table"
  }
}

sink {
  Clickhouse {
    plugin_input = "multi_sink_table"
    host = "clickhouse:8123"
    database = "default"
    table = "${table_name}"
    username = "default"
    password = ""
  }
}
```

After submitting the job and successfully executing it, we can see that the data volume of the ClickHouse data tables `multi_sink_table1` and `multi_sink_table2` is 100 for each. 

## FAQ

### Does ClickHouse Sink support automatic table creation?

Yes. See the `schema_save_mode` section above for the exact modes and current default behavior.
If you need to customize the generated DDL, use `save_mode_create_template` rather than
re-introducing separate DDL option names in the FAQ.

### How do I tune batch write performance?

Use `bulk_size` as the primary tuning knob. The exact option name and current default are already
documented in the option table above, so treat that table as the source of truth when tuning
throughput.

### What ClickHouse data types are supported?

SeaTunnel maps to ClickHouse types including `Int8/16/32/64`, `UInt8/16/32/64`, `Float32/64`, `Decimal`, `String`, `FixedString`, `Date`, `DateTime`, `Array`, `Map`, and `Nullable` variants. Complex nested types may require a field transform before writing.

### Why do I get a "Table doesn't exist" error?

Start with the `schema_save_mode` section above. If your environment should auto-create missing
tables, keep the documented create-on-missing flow. If your environment requires pre-created
tables, switch to the stricter mode explicitly and provision the table ahead of time.

## Changelog

<ChangeLog />
