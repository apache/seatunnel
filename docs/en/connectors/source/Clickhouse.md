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
| table_list        | Array  | NO       | -                      | The list of tables to be read.                                                                                                                                                                                                                                                                              |
| clickhouse.config | Map    | No       | -                      | In addition to the above mandatory parameters that must be specified by `clickhouse-jdbc` , users can also specify multiple optional parameters, which cover all the [parameters](https://github.com/ClickHouse/clickhouse-jdbc/tree/master/clickhouse-client#configuration) provided by `clickhouse-jdbc`. |
| server_time_zone  | String | No       | ZoneId.systemDefault() | The session time zone in database server. If not set, then ZoneId.systemDefault() is used to determine the server time zone.                                                                                                                                                                                |
| read_timestamp_tz | Boolean | No | false | Read scalar `DateTime64` columns with an explicit timezone as `TIMESTAMP_TZ` in UTC. |
| split.size        | Int    | No       | Integer.MAX_VALUE      | The number of ClickHouse parts grouped into each SeaTunnel split at the outer source level. Only used when a single table's `table_list` configuration is flattened to the outer layer; inside `table_list` entries configure `split_size` instead. The minimum value is `1`. Smaller values create more splits for higher parallelism. |
| common-options    |        | No       | -                      | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details.                                                                                                                                                                                          |

Table list configuration:

|       Name        |  Type  | Required |        Default         |                                                                                                                                                 Description                                                                                                                                                 |
|-------------------|--------|----------|------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| table_path        | String | NO       | -                      | The path to the full path of table, example: `default.table`                                                                                                                                                                                                                                                |
| sql               | String | NO       | -                      | The query sql used to search data though Clickhouse server.                                                                                                                                                                                                                                                 |
| filter_query      | String | NO       | -                      | Data filtering in Clickhouse. the format is "field = value", example : filter_query = "id > 2 and type = 1"                                                                                                                                                                                                 |
| partition_list    | Array  | NO       | -                      | Table partition list to filter the specified partition. If it is a partitioned table, this field can be configured to filter the data of the specified partition. example: partition_list = ["20250615", "20250616"]                                                                                        |
| split_size        | int    | NO       | Integer.MAX_VALUE      | The number of ClickHouse parts grouped into each SeaTunnel split when configured inside `table_list`. Use `split.size` only when this option is flattened to the outer source level. The minimum value is `1`. Smaller values create more splits for higher parallelism.                                         |
| batch_size        | int    | NO       | 1024                   | The maximum rows of data that can be obtained by reading from Clickhouse once.                                                                                                                                                                                                                              |

Note: When this configuration corresponds to a single table, you can flatten the configuration items in table_list to the outer layer. In that flattened form, configure `split.size` instead of `split_size`.

Note: Each `table_list` entry (or the flattened outer-level configuration) must set at least one of `table_path` or `sql`. The connector fails with `table_path` and `sql` parameter cannot be both empty when both are missing.

### Timezone-aware timestamps

Enable `read_timestamp_tz = true` to preserve the instant and fractional precision of explicitly zoned scalar `DateTime64` columns, including nullable columns. ClickHouse converts the values to UTC before sending them. Columns without an explicit timezone keep the existing `TIMESTAMP` mapping. The option applies to all tables in the source. If an opted-in column is a nullable sort key, the source streams the query results to include all null keys. Use the same setting when restoring a job. Spark’s timestamp conversion retains millisecond precision.

## Parallel Reader
The Clickhouse source connector supports parallel reading of data.

For query table mode, the `table_path` parameter is set and the parallel reading is implemented based on the part file of table, which is obtained from the `system.parts` table.

For sql mode, the parallel reading is implemented based on the parallelism execution of local table-based queries on each shard of the cluster. If the `sql` parameter specifies a distributed table, the corresponding local table will be automatically converted to execute the query. If the `sql` specifies a local table, the nodes configured by the `host` parameter are each treated as a shard to perform parallelism reading.

If both the `table_path` and `sql` parameters are set, it will be executed in sql mode, and the `table_path` parameter can be used to better identify the metadata of the table.


## Tips
In query table mode, if you don't want to read the entire table, you can specify the `partition_list` or `filter_query` parameter. 
* `partition_list`: filter the data of the specified partition
* `filter_query`: filter the data based on the specified conditions. It can also be used together with `sql` when the reader takes the batch SQL path; SeaTunnel applies it as an additional ClickHouse-side filter. When the reader takes the streaming SQL path (complex SQL, a table without a sorting key, a projection that omits a sorting-key column, or a nullable explicitly zoned `DateTime64` sorting-key column when `read_timestamp_tz = true`), `filter_query` is not applied, so put the predicate directly into the `sql` query. The nullable zoned sort-key case is the exception: there `filter_query` is wrapped around the query.
* `split.size`: control how many ClickHouse parts are grouped into one SeaTunnel split when reading by `table_path`

The `batch_size` parameter can be used to control the amount of data read each time to avoid OOM exception when reading a large amount of data. Appropriately increasing this value will help to improve the performance of the reading process.

Use `table_path` to replace `sql` for single table reading.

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
scans when the upstream table is large. `partition_list` only takes effect in query table mode (`table_path`);
if you also need to project specific columns, set `sql` and combine it with `filter_query`, which the batch SQL
reader applies as an additional server-side filter to the user query. When the connector takes the streaming SQL path
(a complex query, a table without a sorting key, a projection that omits a sorting-key column, or a nullable
explicitly zoned `DateTime64` sorting-key column when `read_timestamp_tz = true`),
`filter_query` is not applied, so put the predicate directly into the `sql` query; in that last case,
`filter_query` is wrapped around the query. In SQL mode `partition_list` is ignored.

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
