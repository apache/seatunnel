import ChangeLog from '../changelog/connector-clickhouse.md';

# Clickhouse

> Clickhouse source connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key Features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [ ] [stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [column projection](../../introduction/concepts/connector-v2-features.md)
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [x] [support user-defined split](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table read](../../introduction/concepts/connector-v2-features.md)

> supports query SQL and can achieve projection effect.

## Description

Used to read data from Clickhouse.

## Supported DataSource Info

In order to use the Clickhouse connector, the following dependencies are required.
They can be downloaded via install-plugin.sh or from the Maven central repository.

| Datasource | Supported Versions | Dependency                                                                               |
|------------|--------------------|------------------------------------------------------------------------------------------|
| Clickhouse | universal          | [Download](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-clickhouse) |

## Data Type Mapping

|                                                             Clickhouse Data Type                                                              | SeaTunnel Data Type |
|-----------------------------------------------------------------------------------------------------------------------------------------------|---------------------|
| String / Int128 / UInt128 / Int256 / UInt256 / Point / Ring / Polygon MultiPolygon                                                            | STRING              |
| Int8                                                                                                                                          | TINYINT             |
| Int16 / UInt8                                                                                                                                 | SMALLINT            |
| Int32 / UInt16                                                                                                                                | INT                 |
| Int64 / UInt32 / UInt64 / IntervalYear / IntervalQuarter / IntervalMonth / IntervalWeek / IntervalDay / IntervalHour / IntervalMinute / IntervalSecond | BIGINT       |
| Bool                                                                                                                                          | BOOLEAN             |
| Float64                                                                                                                                       | DOUBLE              |
| Decimal                                                                                                                                       | DECIMAL             |
| Float32                                                                                                                                       | FLOAT               |
| Date                                                                                                                                          | DATE                |
| DateTime / DateTime32 / DateTime64                                                                                                            | TIMESTAMP           |
| UUID / IPv4 / IPv6                                                                                                                            | STRING              |
| Array                                                                                                                                         | ARRAY               |
| Map                                                                                                                                           | MAP                 |

## Source Options

|       Name        |  Type  | Required |        Default         |                                                                                                                                                 Description                                                                                                                                                 |
|-------------------|--------|----------|------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| host              | String | Yes      | -                      | `ClickHouse` cluster address, the format is `host:port` , allowing multiple `hosts` to be specified. Such as `"host1:8123,host2:8123"` .                                                                                                                                                                    |
| username          | String | Yes      | -                      | `ClickHouse` user username.                                                                                                                                                                                                                                                                                 |
| password          | String | Yes      | -                      | `ClickHouse` user password.                                                                                                                                                                                                                                                                                 |
| table_path        | String | No       | -                      | The full path of a single table to read, for example `default.table`. When `table_list` is not set, configure `table_path` and/or `sql` at the outer level (at least one is required); when `table_list` is set, it takes precedence and any flattened `table_path`/`sql` at the outer level is ignored.                                                                                                                                                  |
| table_list        | Array  | No       | -                      | The list of tables to be read. Each entry can override `sql`, `filter_query`, `split_size`, `batch_size`, and `partition_list` for that table.                                                                                                                                                                |
| sql               | String | No       | -                      | The SQL query used to read from ClickHouse. If `table_path` is omitted, inferring it from SQL requires exactly one referenced table. Queries classified as complex SQL use a single split. |
| filter_query      | String | No       | -                      | Data filtering in ClickHouse. The format is `field = value`, for example `filter_query = "id > 2 and type = 1"`. This predicate is applied in table/part mode. In custom SQL mode, put filtering conditions in the SQL `WHERE` clause; do not rely on `filter_query` to restrict the query.                                                                                                          |
| partition_list    | Array  | No       | -                      | Table partition list to filter the specified partition. If it is a partitioned table, this field can be configured to filter the data of the specified partition, for example `partition_list = ["20250615", "20250616"]`.                                                                               |
| batch_size        | int    | No       | `1024`                 | The maximum number of rows that can be obtained by reading from ClickHouse in a single batch. Increase this value carefully to avoid OOM exceptions on large tables.                                                                                                                                       |
| clickhouse.config | Map    | No       | -                      | In addition to the above mandatory parameters that must be specified by `clickhouse-jdbc` , users can also specify multiple optional parameters, which cover all the [parameters](https://github.com/ClickHouse/clickhouse-jdbc/tree/master/clickhouse-client#configuration) provided by `clickhouse-jdbc`. |
| server_time_zone  | String | No       | ZoneId.systemDefault() | The session time zone in database server. If not set, then ZoneId.systemDefault() is used to determine the server time zone.                                                                                                                                                                                |
| read_timestamp_tz | Boolean | No | false | Read scalar `DateTime64` columns with an explicit timezone as `TIMESTAMP_TZ` in UTC. |
| split.size        | Int    | No       | Integer.MAX_VALUE      | The number of ClickHouse parts grouped into each SeaTunnel split at the outer source level. Only used when a single table's `table_list` configuration is flattened to the outer layer; inside `table_list` entries configure `split_size` instead. The minimum value is `1`. Smaller values create more splits for higher parallelism. |
| common-options    |        | No       | -                      | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details.                                                                                                                                                                                          |

Table list configuration (when using `table_list`):

|       Name        |  Type  | Required |        Default         |                                                                                                                                                 Description                                                                                                                                                 |
|-------------------|--------|----------|------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| table_path        | String | NO       | -                      | The full path of the table for this entry, for example `default.table`.                                                                                                                                                                                                                                     |
| sql               | String | NO       | -                      | The query SQL used to search data through the ClickHouse server.                                                                                                                                                                                                                                            |
| filter_query | String | NO | - | Predicate for table or part reads. For custom `sql`, put the filter in the SQL `WHERE` clause. |
| partition_list    | Array  | NO       | -                      | Table partition list to filter the specified partition, for example `partition_list = ["20250615", "20250616"]`.                                                                                                                                                                                            |
| split_size        | int    | NO       | `Integer.MAX_VALUE`    | The number of ClickHouse parts grouped into each SeaTunnel split when configured inside `table_list`. The minimum value is `1`.                                                                                                                                                                              |
| batch_size        | int    | NO       | `1024`                 | The maximum number of rows that can be obtained by reading from ClickHouse once for this entry.                                                                                                                                                                                                             |

Note: When this configuration corresponds to a single table, you can flatten the configuration items in `table_list` to the outer layer. In that flattened form, configure `split.size` instead of `split_size`.

Note: Each `table_list` entry (or the flattened outer-level configuration) must set at least one of `table_path` or `sql`. The connector fails with `table_path` and `sql` parameter cannot be both empty when both are missing.

### Timezone-aware timestamps

Enable `read_timestamp_tz = true` to preserve the instant and fractional precision of explicitly zoned scalar `DateTime64` columns, including nullable columns. ClickHouse converts the values to UTC before sending them. Columns without an explicit timezone keep the existing `TIMESTAMP` mapping. The option applies to all tables in the source. If an opted-in column is a nullable sort key, the source streams the query results to include all null keys. Use the same setting when restoring a job. Spark’s timestamp conversion retains millisecond precision.

## Parallel Reader
The Clickhouse source connector supports parallel reading of data.

For query table mode, the `table_path` parameter is set and the parallel reading is implemented based on the part file of table, which is obtained from the `system.parts` table.

In SQL mode, simple queries can run against the local table on each shard of the cluster. If the `sql` parameter specifies a distributed table, the corresponding local table will be automatically converted to execute the query. If the `sql` specifies a local table, the node configured by the `host` parameter will be used as the shard to perform parallelism reading.

If both the `table_path` and `sql` parameters are set, it will be executed in sql mode, and the `table_path` parameter can be used to better identify the metadata of the table.


## Tips
In query table mode, if you don't want to read the entire table, you can specify the `partition_list` or `filter_query` parameter. 
* `partition_list`: filter the data of the specified partition
* `filter_query`: filter the data based on the specified conditions. This applies in table/part mode. When `sql` is configured, write the filtering conditions in its `WHERE` clause; `filter_query` is not reliably applied to custom SQL.
* `split.size`: control how many ClickHouse parts are grouped into one SeaTunnel split when reading by `table_path`

The `batch_size` parameter can be used to control the amount of data read each time to avoid OOM exception when reading a large amount of data. Appropriately increasing this value will help to improve the performance of the reading process.

Use `table_path` to replace `sql` for single table reading.

## FAQ

### Why is the `host` value written as `host:port` while the option key is just `host`?

The ClickHouse source accepts a comma-separated list of `host:port` pairs in the single `host` option value (for example `"host1:8123,host2:8123"`). The port is concatenated into the option value rather than exposed as a separate field. Multiple entries enable load-balancing across the cluster.

### How do I read multiple ClickHouse tables in one job?

Use the `table_list` option and provide one entry per table. Each entry can override `sql`, `filter_query`, `partition_list`, `split_size`, and `batch_size`. For a single table, you can flatten these options onto the outer source level and omit `table_list`.

### What happens when both `table_path` and `sql` are configured?

The connector switches to SQL mode and uses `sql` as the actual query, while `table_path` is used only to identify the table metadata (database/table name). Simple SQL can run in parallel across shards. Complex SQL uses a single split on the first shard.

## How to Create a Clickhouse Data Synchronization Jobs

### Single Table
The following example demonstrates how to create a data synchronization job that reads data from Clickhouse and prints it on the local client:

**Case 1: Parallel reading based on the part read strategy**
```hocon
env {
  job.mode = "BATCH"
  parallelism = 5
}

source {
  Clickhouse {
    host = "localhost:8123"
    username = "xxx"
    password = "xxx"
    table_path = "default.table"
    server_time_zone = "UTC"
    partition_list = ["20250615", "20250616"]
    filter_query = "id > 2 and type = 1"
    split.size = 1
    batch_size = 1024
    clickhouse.config = {
      "socket_timeout": "300000"
    }
  }
}

# Console printing of the read Clickhouse data
sink {
  Console {
    parallelism = 1
  }
}
```

**Case 2: Parallel reading based on the SQL read strategy**
> Parallel execution in SQL mode currently only supports single-table and WHERE-condition queries
```hocon
env {
  job.mode = "BATCH"
  parallelism = 5
}

source {
  Clickhouse {
    host = "localhost:8123"
    username = "xxx"
    password = "xxx"
    table_path = "default.table"
    server_time_zone = "UTC"
    sql = "select * from default.table where id > 2 and type = 1"
    batch_size = 1024
    clickhouse.config = {
      "socket_timeout": "300000"
    }
  }
}

# Console printing of the read Clickhouse data
sink {
  Console {
    parallelism = 1
  }
}
```

**Case 3: Complex SQL with single parallelism execution**

When using complex SQL queries (such as queries with join, group by, subqueries, etc.), the connector will automatically switch to single parallel execution mode, even if a higher parallelism value is configured. 


```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  Clickhouse {
    host = "localhost:8123"
    username = "xxx"
    password = "xxx"
    server_time_zone = "UTC"
    sql = "select t1.id, t2.category from default.table1 t1 global join default.table2 t2 on t1.id = t2.id where t1.age > 18"
    batch_size = 1024
    clickhouse.config = {
      "socket_timeout": "300000"
    }
  }
}

# Console printing of the read Clickhouse data
sink {
  Console {
    parallelism = 1
  }
}
```

### Multiple table

When `table_list` contains multiple entries, SeaTunnel emits one row stream per upstream table and uses `${table_name}` in
the downstream connector to route each stream to the matching target. Combine this with the Clickhouse sink's
`table = "${table_name}_multi_table_sink"` style configuration to land each upstream table in its own target table.

```hocon
env {
  job.mode = "BATCH"
  parallelism = 3
}

source {
  Clickhouse {
    host = "localhost:8123"
    username = "default"
    password = ""
    table_list = [
      {
        table_path = "default.source_table"
        sql = "select * from source_table"
      },
      {
        table_path = "default.source_merge_tree_table"
        filter_query = "id < 47"
      }
    ]
    server_time_zone = "UTC"
    clickhouse.config = {
      "socket_timeout": "300000"
    }
  }
}

# Each upstream table is written to a separate target table.
sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "${table_name}_multi_table_sink"
    username = "default"
    password = ""
  }
}
```

## FAQ

### How do I read only some partitions or rows of a ClickHouse table?

Prefer `partition_list` to filter partitions or `filter_query` to apply a server-side predicate. Both avoid full-table
scans when the upstream table is large. Combine them with `sql` if you also need to project specific columns; in that
case the connector runs in SQL mode and uses the partition/filter hints alongside the user query.

### When should I use SQL mode vs query table mode?

Use SQL mode (`sql` is set) when you need joins, aggregations, subqueries, or projections on multiple tables. Use
query table mode (`table_path` only) when you want to read one logical table with parallel `system.parts`-based
splits and the lowest read latency. The connector falls back to single parallelism for any SQL that needs to run
on a single shard, even when a higher `parallelism` is configured.

### How do I tune read throughput and memory pressure?

The two main knobs are `split.size` (how many ClickHouse parts are grouped into one SeaTunnel split) and `batch_size`
(how many rows are pulled per round-trip). Decrease `split.size` to raise parallelism on small part counts, and
increase `batch_size` to amortise round-trip cost on larger parts. The `clickhouse.config` map exposes every
`clickhouse-jdbc` option for further tuning, for example `socket_timeout`.

### How are `table_list` and a single `table_path` related?

When the configuration has exactly one logical table, you can flatten the table-list entry to the outer level and
configure `split.size` (note the dot) instead of `split_size`. With multiple entries in `table_list`, keep each
table's options inside its own entry and keep `split_size` inside the entry.

## Changelog

<ChangeLog />
