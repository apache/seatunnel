import ChangeLog from '../changelog/connector-iotdb.md';

# IoTDB

> IoTDB source connector
 
## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Used to read data from IoTDB.

The current source runs a bounded SQL query. It is suitable for batch reads and does not continuously tail new IoTDB data in streaming mode.

## Key features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [ ] [stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [column projection](../../introduction/concepts/connector-v2-features.md)
  > IoTDB allows column projection using SQL query.
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [x] [multiple table](../../introduction/concepts/connector-v2-features.md)
- [ ] [support user-defined split](../../introduction/concepts/connector-v2-features.md)
- [ ] [cdc](../../introduction/concepts/connector-v2-features.md)

> The IoTDB source connector issues a single bounded SQL query per task. It is intended for batch jobs or bounded time-window reads. It does not maintain a streaming cursor over the IoTDB change log, so it cannot tail new writes in streaming mode.

## Supported DataSource Info

| Datasource | Supported Versions           |      Url       |
|------------|------------------------------|----------------|
| IoTDB      | `0.13.0 <= version <= 1.3.X` | localhost:6667 |

## Data Type Mapping

| IotDB Data Type | SeaTunnel Data Type |
|-----------------|---------------------|
| BOOLEAN         | BOOLEAN             |
| INT32           | TINYINT             |
| INT32           | SMALLINT            |
| INT32           | INT                 |
| INT64           | BIGINT              |
| FLOAT           | FLOAT               |
| DOUBLE          | DOUBLE              |
| TEXT            | STRING              |
| time column     | BIGINT              |
| time column     | TIMESTAMP           |

The source is built on the IoTDB `0.13.x` session client, which only knows the data types listed
above. Columns that use the `STRING`, `BLOB`, `DATE` or `TIMESTAMP` data types introduced in
IoTDB 1.3 are not supported; store string values as `TEXT` if they need to be read by this source.

## Source Options

Use either a root-level `sql` and `schema` for one table, or `tables_configs` for independently configured tables. The existing single-table configuration remains supported.

| Name                       | Type    | Required | Default Value | Description                                                                                                       |
|----------------------------|---------|----------|---------------|-------------------------------------------------------------------------------------------------------------------|
| node_urls                  | string  | yes      | -             | IoTDB cluster address, the format is `"host1:port"` or `"host1:port,host2:port"`                                  |
| username                   | string  | yes      | -             | IoTDB user username                                                                                               |
| password                   | string  | yes      | -             | IoTDB user password                                                                                               |
| sql                        | string  | conditional | -          | SQL query. Required with `schema` when `tables_configs` is not configured. A supplied root-level value must not be blank. |
| tables_configs             | array   | no       | -             | Non-empty list of table configurations, each containing `sql` and `schema` with a unique, non-blank `schema.table`. |
| schema                     | config  | conditional | -          | Required with root-level `sql`; configure inside each entry when using `tables_configs`. See [Schema Feature](../../introduction/concepts/schema-feature.md). |
| fetch_size                 | int     | no       | -             | Number of rows fetched from IoTDB in one request.                                                                 |
| lower_bound                | long    | no       | -             | Lower time bound used when SeaTunnel splits the query by time.                                                     |
| upper_bound                | long    | no       | -             | Upper time bound used when SeaTunnel splits the query by time.                                                     |
| num_partitions             | int     | no       | -             | Number of time-range partitions. Use it together with `lower_bound` and `upper_bound`.                             |
| thrift_default_buffer_size | int     | no       | -             | Initial Thrift buffer size for the IoTDB client.                                                                  |
| thrift_max_frame_size      | int     | no       | -             | Maximum Thrift frame size for the IoTDB client.                                                                   |
| zone_id                    | string  | no       | -             | `java.time.ZoneId` for timestamp conversion and the IoTDB client, for example `Asia/Shanghai`.                     |
| enable_cache_leader        | boolean | no       | -             | Whether to cache the leader node in the IoTDB client.                                                             |
| version                    | string  | no       | -             | SQL semantic version used by the client. The possible values are `V_0_12` and `V_0_13`.                           |
| common-options             |         | no       | -             | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details |

The first field in `schema.fields` must describe the IoTDB time column. It can be `bigint` when you want epoch milliseconds, or `timestamp` when you want a SeaTunnel timestamp value.

When the time column is mapped to `TIMESTAMP` (`LocalDateTime`), `zone_id` controls how epoch milliseconds are converted to local date and time. For example, with `zone_id = "Asia/Shanghai"`, epoch millisecond `0` is read as `1970-01-01T08:00:00`. The same option configures the IoTDB client session. If it is omitted, timestamp conversion remains in UTC and the client keeps its existing default time zone. Mapping the time column to `BIGINT` returns the original epoch milliseconds without conversion.

`LocalDateTime` cannot distinguish the two occurrences of a local time during a daylight-saving overlap. The source rejects timestamps that would produce such an ambiguous value instead of discarding their original offset. For example, in `America/New_York`, both `2024-11-03T05:30:00Z` and `2024-11-03T06:30:00Z` correspond to `2024-11-03T01:30:00`.

For IoTDB source-to-sink jobs using `TIMESTAMP`, configure the same `zone_id` on both sides for consistent conversion of unambiguous local times. To preserve every instant across daylight-saving transitions, map the time column to `BIGINT` and keep it as an epoch-millisecond timestamp key in the sink, or use `zone_id = "UTC"` on both sides. Using the same regional zone alone does not make overlap times reversible.

### Multiple tables

All tables share the source-level connection and client options, including `node_urls`, credentials, `fetch_size`, `zone_id`, and `version`. Configure these options only at source level. Each `tables_configs` entry defines its own SQL query, schema, and optional `lower_bound`, `upper_bound`, and `num_partitions`. Root-level SQL, schema, and time-partition options cannot be combined with `tables_configs`.

`schema.table` identifies the output table for downstream routing; it does not change the IoTDB path in the SQL. Each schema must match its query's columns in order, starting with the time column. Different entries can have different field names and types.

For each partitioned `tables_configs` entry, set all three partition options. Before planning splits, the connector checks that `num_partitions > 0` and `lower_bound < upper_bound < Long.MAX_VALUE`. The inclusive range must contain at most `Long.MAX_VALUE` timestamps. The connector divides the range into non-overlapping partitions, at most one per timestamp. Without partition options, that table's SQL runs unchanged as one split.

For equal bounds, an upper bound of `Long.MAX_VALUE`, or a wider range, configure `sql`, `schema`, and the [time partition options](#time-range-partitioning) at the root level.

Per-table time partitioning supports simple SELECT projections with optional WHERE and ALIGN BY clauses. Functions in the SELECT list, subqueries, quoted expressions/identifiers, SQL comments, semicolons, GROUP BY, ORDER BY, LIMIT/OFFSET, SLIMIT/SOFFSET, FILL and INTO are rejected in this mode because adding a time predicate cannot safely preserve their semantics. Leave partition options unset to execute such queries unchanged.

```hocon
source {
  IoTDB {
    node_urls = "localhost:6667"
    username = root
    password = root
    tables_configs = [
      {
        sql = "SELECT temperature FROM root.weather.device_a"
        lower_bound = 1
        upper_bound = 100
        num_partitions = 4
        schema {
          table = weather
          fields {ts = bigint, temperature = float}
        }
      },
      {
        sql = "SELECT enabled FROM root.status.device_b"
        schema {
          table = status
          fields {ts = bigint, enabled = boolean}
        }
      }
    ]
  }
}
```

This remains a bounded source, not CDC. Checkpoints preserve each pending split's table identity. Legacy single-table checkpoints remain readable with the legacy configuration; switching a running job from single-table configuration to `tables_configs` requires starting a new job rather than restoring its old checkpoint.

When the SQL uses `align by device`, the second field normally describes the IoTDB device name. The remaining fields must follow the same order as the measurements returned by the SQL query.

You can use the time column as a partition key in SQL queries.

If split assignment fails, the source reports the failure to the engine. The engine's retry policy determines whether the job retries or fails.

### num_partitions [int]

The requested number of time partitions. See [Time-Range Partitioning](#time-range-partitioning) for the root-level split rules.

### upper_bound [long]

The last timestamp included in the query.

### lower_bound [long]

The first timestamp included in the query.

## Examples

```hocon
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  IoTDB {
    node_urls = "localhost:6667"
    username = "root"
    password = "root"
    sql = "SELECT temperature, moisture, c_int, c_bigint, c_float, c_double, c_string, c_boolean FROM root.test_group.* WHERE time < 4102329600000 align by device"
    lower_bound = 1
    upper_bound = 4102329600000
    num_partitions = 10
    schema {
      fields {
        ts = timestamp
        device_name = string
        temperature = float
        moisture = bigint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_string = string
        c_boolean = boolean
      }
    }
  }
}

sink {
  Console {
  }
}
```

`lower_bound`, `upper_bound`, and `num_partitions` are optional. They are useful when the query covers a large time range and you want SeaTunnel to split the read into multiple time partitions.

The following example reads from one IoTDB path, replaces the device prefix, and writes the result to another IoTDB path.

```hocon
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  IoTDB {
    plugin_output = "iotdb_rows"
    node_urls = "localhost:6667"
    username = "root"
    password = "root"
    sql = "SELECT c_string, c_boolean, c_tinyint, c_smallint, c_int, c_bigint, c_float, c_double FROM root.source_group.* WHERE time < 4102329600000 align by device"
    lower_bound = 1
    upper_bound = 4102329600000
    num_partitions = 10
    schema {
      fields {
        ts = timestamp
        device_name = string
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
      }
    }
  }
}

transform {
  Replace {
    plugin_input = "iotdb_rows"
    plugin_output = "sink_rows"
    replace_field = "device_name"
    pattern = "root.source_group"
    replacement = "root.sink_group"
    is_regex = false
    replace_first = true
  }
}

sink {
  IoTDB {
    plugin_input = "sink_rows"
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    key_device = "device_name"
    key_timestamp = "ts"
    key_measurement_fields = ["c_string", "c_boolean", "c_tinyint", "c_smallint", "c_int", "c_bigint", "c_float", "c_double"]
    batch_size = 1
  }
}
```

The data format from upstream IoTDB is as follows:

```shell
IoTDB> SELECT temperature, moisture, c_int, c_bigint, c_float, c_double, c_string, c_boolean FROM root.test_group.* WHERE time < 4102329600000 align by device;
+------------------------+------------------------+--------------+-----------+--------+--------------+----------+---------+---------+----------+
|                    Time|                  Device|   temperature|   moisture|   c_int|      c_bigint|   c_float| c_double| c_string| c_boolean|
+------------------------+------------------------+--------------+-----------+--------+--------------+----------+---------+---------+----------+
|2022-09-25T00:00:00.001Z|root.test_group.device_a|          36.1|        100|       1|   21474836470|      1.0f|     1.0d|      abc|      true|
|2022-09-25T00:00:00.001Z|root.test_group.device_b|          36.2|        101|       2|   21474836470|      2.0f|     2.0d|      abc|      true|
|2022-09-25T00:00:00.001Z|root.test_group.device_c|          36.3|        102|       3|   21474836470|      3.0f|     3.0d|      abc|      true|
+------------------------+------------------------+--------------+-----------+--------+--------------+----------+---------+---------+----------+
```

The data format loaded to SeaTunnelRow is as follows:

|      ts       |       device_name        | temperature | moisture | c_int |  c_bigint   | c_float | c_double | c_string | c_boolean |
|---------------|--------------------------|-------------|----------|-------|-------------|---------|----------|----------|-----------|
| 1664035200001 | root.test_group.device_a | 36.1        | 100      | 1     | 21474836470 | 1.0f    | 1.0d     | abc      | true      |
| 1664035200001 | root.test_group.device_b | 36.2        | 101      | 2     | 21474836470 | 2.0f    | 2.0d     | abc      | true      |
| 1664035200001 | root.test_group.device_c | 36.3        | 102      | 3     | 21474836470 | 3.0f    | 3.0d     | abc      | true      |

## Time-Range Partitioning

`lower_bound`, `upper_bound`, and `num_partitions` together let SeaTunnel split a single bounded query into multiple sub-queries, one per time partition. The partitions are distributed across the configured `parallelism`, so each sub-task owns a non-overlapping time slice.

With root-level partition options, the connector throws `IotdbConnectorException` if `num_partitions <= 0` or `lower_bound > upper_bound`.

Both bounds are inclusive. Equal bounds produce one partition. Otherwise, the connector creates `min(num_partitions, upper_bound - lower_bound)` adjacent partitions. Their widths differ by at most one timestamp.

Root-level partitioning supports the full range from `Long.MIN_VALUE` to `Long.MAX_VALUE`. When `upper_bound` is `Long.MAX_VALUE`, the last partition uses `time <= 9223372036854775807` to avoid overflow.

For example, `lower_bound = 1`, `upper_bound = 8`, and `num_partitions = 3` produce `[1, 4)`, `[4, 7)`, and `[7, 9)`.

For example, with `lower_bound = 1`, `upper_bound = 10`, and `num_partitions = 2` against the SQL `select * from test where age > 0 and age < 10`, the connector generates:

```sql
-- split 1
select * from test where (time >= 1 and time < 6)  and (age > 0 and age < 10);
-- split 2
select * from test where (time >= 6 and time < 11) and (age > 0 and age < 10);
```

Use this when the time column is the natural partition key and the underlying data set spans a wide time range. For non-time-bound parallelism, raise `parallelism` instead and rely on IoTDB-side partitioning.

## Changelog

<ChangeLog />
