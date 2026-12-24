import ChangeLog from '../changelog/connector-iotdb-v2.md';

# IoTDBv2

> IoTDBv2 source connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Used to read data from IoTDB 2.x. The connector name in job configuration is `IoTDBv2`.

## Key features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [ ] [stream](../../introduction/concepts/connector-v2-features.md)
- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [column projection](../../introduction/concepts/connector-v2-features.md)
    > IoTDB allows column projection using SQL query.
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [ ] [support user-defined split](../../introduction/concepts/connector-v2-features.md)

## Supported DataSource Info

| Datasource | Supported Versions |      Url       |
|------------|--------------------|----------------|
| IoTDB      | `2.0 <= version`   | localhost:6667 |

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
| STRING          | STRING              |
| TIMESTAMP       | BIGINT              |
| TIMESTAMP       | TIMESTAMP           |
| BLOB            | STRING              |
| DATE            | DATE                |

## Source Options

| Name                       | Type    | Required | Default Value | Description                                                                                                       |
|----------------------------|---------|----------|---------------|-------------------------------------------------------------------------------------------------------------------|
| node_urls                  | Array   | Yes      | -             | IoTDB cluster address, the format is `["host1:port"]` or `["host1:port","host2:port"]`                            |
| username                   | String  | Yes      | -             | IoTDB username                                                                                                    |
| password                   | String  | Yes      | -             | IoTDB user password                                                                                               |
| sql_dialect                | String  | No       | tree          | The SQL dialect of IoTDB. Available values are `"tree"` and `"table"`.                                            |
| database                   | String  | No       | -             | The selected database. This option is only valid when `sql_dialect` is `"table"`.                                 |
| sql                        | String  | Yes      | -             | The sql statement to be executed                                                                                  |
| schema                     | Config  | Yes      | -             | The data schema. For more details, please refer to [Schema Feature](../../introduction/concepts/schema-feature.md).                                                                                                   |
| fetch_size                 | Integer | No       | -             | The number of rows fetched from IoTDB in one request.                                                             |
| lower_bound                | Long    | No       | -             | The lower bound of the time range used for source partition splitting.                                            |
| upper_bound                | Long    | No       | -             | The upper bound of the time range used for source partition splitting.                                            |
| num_partitions             | Integer | No       | -             | The number of partitions used to split the time range.                                                            |
| default_thrift_buffer_size | Integer | No       | -             | The default Thrift buffer size used by the IoTDB client.                                                          |
| max_thrift_frame_size      | Integer | No       | -             | The thrift max frame size                                                                                         |
| zone_id                    | String  | No       | -             | `java.time.ZoneId` for timestamp conversion and the IoTDB client, for example `Asia/Shanghai`.                     |
| enable_cache_leader        | Boolean | No       | -             | Whether to enable leader cache in the IoTDB client.                                                               |
| common-options             |         | no       | -             | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details |

When a tree-model time column, a table-model TIME column, or a table-model TIMESTAMP FIELD column is mapped to SeaTunnel `TIMESTAMP` (`LocalDateTime`), `zone_id` controls how epoch milliseconds are converted to local date and time. For example, with `zone_id = "Asia/Shanghai"`, epoch millisecond `0` is read as `1970-01-01T08:00:00`. The same option configures the IoTDB client session in both SQL dialects. If it is omitted, timestamp conversion remains in UTC and the client keeps its existing default time zone. Mapping a timestamp column to `BIGINT` returns the original epoch milliseconds without conversion.

`LocalDateTime` cannot distinguish the two occurrences of a local time during a daylight-saving overlap. The source rejects timestamps that would produce such an ambiguous value instead of discarding their original offset. This applies to all three timestamp column categories above. For example, in `America/New_York`, both `2024-11-03T05:30:00Z` and `2024-11-03T06:30:00Z` correspond to `2024-11-03T01:30:00`.

For IoTDBv2 source-to-sink jobs using `TIMESTAMP`, configure the same `zone_id` on both sides for consistent conversion of unambiguous local times. To preserve every instant across daylight-saving transitions, map tree-model time or table-model TIME keys to `BIGINT` and keep them as epoch-millisecond keys in the sink, or use `zone_id = "UTC"` on both sides. To preserve table-model TIMESTAMP FIELD values and their target type, use UTC on both sides; mapping these fields to `BIGINT` changes their SeaTunnel type and does not write them back as TIMESTAMP FIELD columns. Using the same regional zone alone does not make overlap times reversible.

You can use the time column to split a source query into multiple partitions. To enable this, set `lower_bound`, `upper_bound`, and `num_partitions` together.

If split assignment fails, the source reports the failure to the engine. The engine's retry policy determines whether the job retries or fails.

### num_partitions [int]

The requested number of time partitions.

With root-level partition options, the connector throws `IotdbConnectorException` if `num_partitions <= 0` or `lower_bound > upper_bound`.

Both bounds are inclusive. Equal bounds produce one partition. Otherwise, the connector creates `min(num_partitions, upper_bound - lower_bound)` adjacent partitions. Their widths differ by at most one timestamp.

For example, `lower_bound = 1`, `upper_bound = 8`, and `num_partitions = 3` produce `[1, 4)`, `[4, 7)`, and `[7, 9)`.

### upper_bound [long]

The last timestamp included in the query.

### lower_bound [long]

The first timestamp included in the query.

## Examples

### Example 1: Read data from IoTDB-tree

```hocon
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    sql = "SELECT temperature, moisture, c_int, c_bigint, c_float, c_double, c_string, c_boolean FROM root.test_group.* WHERE time < 4102329600000 align by device"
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

### Example 2：Read data from IoTDB-table

```hocon
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    sql_dialect = "table"
    database = "test_database"
    sql = "SELECT time, sn, type, bidprice, bidsize, domain, buyno, askprice FROM test_table"
    schema {
      fields {
        ts = timestamp
        sn = string
        type = string
        bidprice = int
        bidsize = double
        domain = boolean
        buyno = bigint
        askprice = string
      }
    }
  }
}

sink {
  Console {
  }
}
```

> If database is specified in SQL query, the `database` option is not required.

The data format from upstream IoTDB is as follows:

```shell
IoTDB> SELECT time, sn, type, bidprice, bidsize, domain, buyno, askprice FROM test_table
+-----------------------------+------+----+--------+------------------+------+-----+-----------+
|                         time|    sn|type|bidprice|           bidsize|domain|buyno|   askprice|
+-----------------------------+------+----+--------+------------------+------+-----+-----------+
|2025-07-30T17:52:34.851+08:00|0700HK|  L1|       9|10.323907796459721|  true|   10|-1064754527|
|2025-07-30T17:52:34.951+08:00|0700HK|  L1|      10| 9.844574317657585| false|    9|-1088662576|
|2025-07-30T17:52:35.051+08:00|0700HK|  L1|       9| 9.272974132434069|  true|    9|  402003616|
+-----------------------------+------+----+--------+------------------+------+-----+-----------+
```

The data format loaded to SeaTunnelRow is as follows:

| ts                      | sn     | type | bidprice | bidsize            | domain | buyno | askprice    |
|-------------------------|--------|------|----------|--------------------|--------|-------|-------------|
| 2025-07-30T17:52:34.851 | 0700HK | L1   | 9        | 10.323907796459721 | true   | 10    | -1064754527 |
| 2025-07-30T17:52:34.951 | 0700HK | L1   | 10       | 9.844574317657585  | false  | 9     | -1088662576 |
| 2025-07-30T17:52:35.051 | 0700HK | L1   | 9        | 9.272974132434069  | true   | 9     | 402003616   |


## Changelog

<ChangeLog />
