import ChangeLog from '../changelog/connector-iotdb-v2.md';

# IoTDBv2

> IoTDBv2 sink connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Used to write data to IoTDB 2.x. The connector name in job configuration is `IoTDBv2`.

## Key Features

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)

    > IoTDB supports the `exactly-once` feature through idempotent writing. If multiple data have the same `key` and `timestamp`, the latest one will overwrite the previous one.
- [ ] [timer flush](../../introduction/concepts/connector-v2-features.md)
  
## Supported DataSource Info

| Datasource | Supported Versions |      Url       |
|------------|--------------------|----------------|
| IoTDB      | `2.0 <= version`   | localhost:6667 |

## Data Type Mapping

The mapping below applies to the default tree model (`sql_dialect = "tree"`). In tree mode `STRING` is written as IoTDB `TEXT`, and types not listed here (for example `TIMESTAMP` and `DATE`) are rejected with `UNSUPPORTED_DATA_TYPE`. The table model (`sql_dialect = "table"`) maps `STRING` to `STRING` and additionally supports `TIMESTAMP` and `DATE`.

| SeaTunnel Data Type | IoTDB Data Type | 
|---------------------|-----------------|
| BOOLEAN             | BOOLEAN         |
| TINYINT             | INT32           |
| SMALLINT            | INT32           |
| INT                 | INT32           |
| BIGINT              | INT64           |
| FLOAT               | FLOAT           |
| DOUBLE              | DOUBLE          |
| STRING              | TEXT            |

## Sink Options

| Name                        | Type    | Required | Default              | Description                                                                                                                                                                                                                                                                                                                                                                |
|-----------------------------|---------|----------|----------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| node_urls                   | Array   | Yes      | -                    | IoTDB cluster address, the format is `["host1:port"]` or `["host1:port","host2:port"]`                                                                                                                                                                                                                                                                                     |
| username                    | String  | Yes      | -                    | IoTDB username                                                                                                                                                                                                                                                                                                                                                             |
| password                    | String  | Yes      | -                    | IoTDB user password                                                                                                                                                                                                                                                                                                                                                        |
| sql_dialect                 | String  | No       | tree                 | The SQL dialect of IoTDB. Available values are `"tree"` and `"table"`.                                                                                                                                                                                                                                                                                                     |
| storage_group               | String  | Yes      | -                    | IoTDB tree model: device path prefix. For example, the device path is `storage_group + "." + key_device`. Set it to an empty string when `key_device` already contains the full device path. <br/> IoTDB table model: database name.                                                                                                                                      |
| key_device                  | String  | Yes      | -                    | IoTDB-tree: Specify the field name in SeaTunnelRow to be used as device id <br/> IoTDB-table: Specify the field name in SeaTunnelRow to be used as table name                                                                                                                                                                                                              |
| key_timestamp               | String  | No       | processing time      | IoTDB-tree: Specify the field name in SeaTunnelRow to be used as timestamp (processing time will be used by default) <br/> IoTDB-table: Specify the field name in SeaTunnelRow to be used as time column (processing time will be used by default)                                                                                                                         |
| key_measurement_fields      | Array   | No       | refer to description | IoTDB-tree: Specify the field names in SeaTunnelRow to be used as measurement (all fields excluding `key_device`&`key_timestamp` will be used by default) <br/> IoTDB-table: Specify the field names in SeaTunnelRow to be used as FIELD columns (all fields excluding `key_device`, `key_timestamp`, `key_tag_fields` and `key_attribute_fields` will be used by default) |
| key_tag_fields              | Array   | No       | -                    | IoTDB-tree: invalid <br/> IoTDB-table: Specify the field names in SeaTunnelRow to be used as TAG columns                                                                                                                                                                                                                                                                   |
| key_attribute_fields        | Array   | No       | -                    | IoTDB-tree: invalid <br/> IoTDB-table: Specify the field names in SeaTunnelRow to be used as ATTRIBUTE columns                                                                                                                                                                                                                                                             |
| batch_size                  | Integer | No       | 1024                 | The writer flushes to IoTDB when it has buffered `batch_size` records, before checkpoint commit, and on close. Set `batch_size = 0` to disable size-based flushing and flush only before checkpoint commit and on close. |
| max_retries                 | Integer | No       | -                    | The maximum number of retries when flushing records fails.                                                                                                                                                                                                                                                                                                                 |
| retry_backoff_multiplier_ms | Integer | No       | -                    | The multiplier used to calculate the retry backoff delay.                                                                                                                                                                                                                                                                                                                  |
| max_retry_backoff_ms        | Integer | No       | -                    | The maximum retry backoff delay in milliseconds.                                                                                                                                                                                                                                                                                                                          |
| default_thrift_buffer_size  | Integer | No       | -                    | Thrift init buffer size in IoTDB client                                                                                                                                                                                                                                                                                                                                    |
| max_thrift_frame_size       | Integer | No       | -                    | Thrift max frame size in IoTDB client                                                                                                                                                                                                                                                                                                                                      |
| zone_id                     | String  | No       | -                    | `java.time.ZoneId` for timestamp conversion and the IoTDB client, for example `Asia/Shanghai`.                                                                                                                                                                                                                                                                               |
| enable_rpc_compression      | Boolean | No       | -                    | Enable rpc compression in IoTDB client, only valid in IoTDB-tree                                                                                                                                                                                                                                                                                                           |
| connection_timeout_in_ms    | Integer | No       | -                    | The maximum time (in ms) to wait when connecting to IoTDB                                                                                                                                                                                                                                                                                                                  |
| common-options              |         | no       | -                    | Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details                                                                                                                                                                                                                                                 |

For the tree model, `key_device` is used as the IoTDB device path, and `key_measurement_fields` controls which fields become measurements. If `key_measurement_fields` is not set, all fields except `key_device` and `key_timestamp` are written as measurements.

For the table model, `storage_group` is the database, `key_device` is the target table name field, `key_tag_fields` are TAG columns, `key_attribute_fields` are ATTRIBUTE columns, and `key_measurement_fields` are FIELD columns. If `key_measurement_fields` is not set, all fields except the table name, time, TAG, and ATTRIBUTE fields are written as FIELD columns.

`zone_id` controls the conversion of SeaTunnel `TIMESTAMP` (`LocalDateTime`) values to epoch milliseconds for the tree-model timestamp key, the table-model TIME column, and table-model TIMESTAMP FIELD columns. For example, with `zone_id = "Asia/Shanghai"`, `1970-01-01T08:00:00` is written as epoch millisecond `0`. The same option configures the IoTDB client session in both SQL dialects. If it is omitted, timestamp conversion remains in UTC and the client keeps its existing default time zone. `BIGINT` and numeric `STRING` timestamp keys already contain epoch milliseconds and are written unchanged.

The sink rejects local timestamps with multiple valid offsets (a daylight-saving overlap) or no valid offset (a daylight-saving gap). It does not choose an offset or shift a nonexistent time automatically. This applies to tree-model timestamp keys, table-model TIME columns, and table-model TIMESTAMP FIELD columns. For example, `2024-11-03T01:30:00` is ambiguous and `2024-03-10T02:30:00` does not exist in `America/New_York`.

For IoTDBv2 source-to-sink jobs using `TIMESTAMP`, configure the same `zone_id` on both sides for consistent conversion of unambiguous local times. To preserve every instant across daylight-saving transitions, keep tree-model time or table-model TIME keys as `BIGINT` epoch milliseconds throughout the job, or use `zone_id = "UTC"` on both sides. To preserve table-model TIMESTAMP FIELD values and their target type, use UTC on both sides; the numeric timestamp-key support does not apply to TIMESTAMP FIELD columns. Existing jobs with an explicit non-UTC sink `zone_id` must review the [migration guidance](../../introduction/concepts/incompatible-changes.md) because the option now affects timestamp conversion as well as the client session.

In the table model, `batch_size` counts rows across all target tables in a writer. If a table's `Tablet` fills up, the writer buffers subsequent rows for that table in another `Tablet` in the same batch.

## Examples

### Example 1: Write data to IoTDB-tree

```hocon
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 16
    bigint.template = [1664035200001]
    schema = {
      fields {
        device_name = "string"
        temperature = "float"
        moisture = "int"
        event_ts = "bigint"
        c_string = "string"
        c_boolean = "boolean"
        c_tinyint = "tinyint"
        c_smallint = "smallint"
        c_int = "int"
        c_bigint = "bigint"
        c_float = "float"
        c_double = "double"
      }
    }
  }
}
```

The data format from upstream SeaTunnelRow is as follows:

|       device_name        | temperature | moisture |   event_ts    | c_string | c_boolean | c_tinyint | c_smallint | c_int |  c_bigint  | c_float | c_double |
|--------------------------|-------------|----------|---------------|----------|-----------|-----------|------------|-------|------------|---------|----------|
| root.test_group.device_a | 36.1        | 100      | 1664035200001 | abc1     | true      | 1         | 1          | 1     | 2147483648 | 1.0     | 1.0      |
| root.test_group.device_b | 36.2        | 101      | 1664035200001 | abc2     | false     | 2         | 2          | 2     | 2147483649 | 2.0     | 2.0      |
| root.test_group.device_c | 36.3        | 102      | 1664035200001 | abc3     | false     | 3         | 3          | 3     | 2147483649 | 3.0     | 3.0      |

#### Case 1

Only required options used:
- use current processing time as timestamp
- measurement fields include all fields excluding `key_device`

```hocon
sink {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    storage_group = "" # required option; empty string because `key_device` already contains the full device path
    key_device = "device_name" # specify the `deviceId` use device_name field
  }
}
```

The data format of IoTDB output is as follows:

```shell
IoTDB> SELECT * FROM root.test_group.* align by device;
+------------------------+------------------------+--------------+-----------+--------------+---------+----------+----------+-----------+------+-----------+--------+---------+
|                    Time|                  Device|   temperature|   moisture|      event_ts| c_string| c_boolean| c_tinyint| c_smallint| c_int|   c_bigint| c_float| c_double|
+------------------------+------------------------+--------------+-----------+--------------+---------+----------+----------+-----------+------+-----------+--------+---------+
|2023-09-01T00:00:00.001Z|root.test_group.device_a|          36.1|        100| 1664035200001|     abc1|      true|         1|          1|     1| 2147483648|     1.0|      1.0| 
|2023-09-01T00:00:00.001Z|root.test_group.device_b|          36.2|        101| 1664035200001|     abc2|     false|         2|          2|     2| 2147483649|     2.0|      2.0|
|2023-09-01T00:00:00.001Z|root.test_group.device_c|          36.3|        102| 1664035200001|     abc2|     false|         3|          3|     3| 2147483649|     3.0|      3.0|
+------------------------+------------------------+--------------+-----------+--------------+---------+---------+-----------+-----------+------+-----------+--------+---------+
```

#### Case 2

Use source event's time:
- use `key_timestamp` as timestamp
- measurement fields include all fields excluding `key_device` & `key_timestamp`

```hocon
sink {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    storage_group = "" # required option; empty string because `key_device` already contains the full device path
    key_device = "device_name" # specify the `deviceId` use device_name field
    key_timestamp = "event_ts" # specify the `timestamp` use event_ts field
  }
}
```

The data format of IoTDB output is as follows:

```shell
IoTDB> SELECT * FROM root.test_group.* align by device;
+------------------------+------------------------+--------------+-----------+--------------+---------+----------+----------+-----------+------+-----------+--------+---------+
|                    Time|                  Device|   temperature|   moisture|      event_ts| c_string| c_boolean| c_tinyint| c_smallint| c_int|   c_bigint| c_float| c_double|
+------------------------+------------------------+--------------+-----------+--------------+---------+----------+----------+-----------+------+-----------+--------+---------+
|2022-09-25T00:00:00.001Z|root.test_group.device_a|          36.1|        100| 1664035200001|     abc1|      true|         1|          1|     1| 2147483648|     1.0|      1.0| 
|2022-09-25T00:00:00.001Z|root.test_group.device_b|          36.2|        101| 1664035200001|     abc2|     false|         2|          2|     2| 2147483649|     2.0|      2.0|
|2022-09-25T00:00:00.001Z|root.test_group.device_c|          36.3|        102| 1664035200001|     abc2|     false|         3|          3|     3| 2147483649|     3.0|      3.0|
+------------------------+------------------------+--------------+-----------+--------------+---------+---------+-----------+-----------+------+-----------+--------+---------+
```

#### Case 3

Use source event's time and limit measurement fields:
- use `key_timestamp` as timestamp
- measurement fields include only fields specified in `key_measurement_fields`

```hocon
sink {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    storage_group = "" # required option; empty string because `key_device` already contains the full device path
    key_device = "device_name"
    key_timestamp = "event_ts"
    key_measurement_fields = ["temperature", "moisture"]
  }
}
```

The data format of IoTDB output is as follows:

```shell
IoTDB> SELECT * FROM root.test_group.* align by device;
+------------------------+------------------------+--------------+-----------+
|                    Time|                  Device|   temperature|   moisture|
+------------------------+------------------------+--------------+-----------+
|2022-09-25T00:00:00.001Z|root.test_group.device_a|          36.1|        100|
|2022-09-25T00:00:00.001Z|root.test_group.device_b|          36.2|        101|
|2022-09-25T00:00:00.001Z|root.test_group.device_c|          36.3|        102|
+------------------------+------------------------+--------------+-----------+
```

### Example 2： Write data into IoTDB-table

```hocon
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  FakeSource {
    ...
    schema = {
      fields {
        ts = timestamp
        model_id = string
        region = string
        tag = string
        status = boolean
        arrival_date = date
        temperature = double
      }
    }
  }
}
```

The data format from upstream SeaTunnelRow is as follows:

| ts                      | model_id | region | tag  | status | arrival_date | temperature |
|-------------------------|----------|--------|------|--------|--------------|-------------|
| 2025-07-30T17:52:34.851 | id1      | 0700HK | tag1 | true   | 2024-11-12   | 4.34        |
| 2025-07-29T17:51:34.851 | id2      | 0700HK | tag2 | false  | 2024-12-01   | 5.54        |
| 2025-07-28T17:50:34.851 | id3      | 0700HK | tag3 | false  | 2024-12-22   | 7.34        |

#### Case 1

Only required options used:
- use current processing time as timestamp
- FIELD columns include all fields excluding `key_device`

```hocon
sink {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    sql_dialect = "table"
    storage_group = "test_database"
    key_device = "region" 
  }
}
```

The data format of IoTDB output is as follows:

```shell
IoTDB> SELECT * FROM "test_database"."0700HK";
+-----------------------------+-----------------------+--------+----+------+------------+-----------+
|                         time|                     ts|model_id| tag|status|arrival_date|temperature|
+-----------------------------+-----------------------+--------+----+------+------------+-----------+
|2025-08-14T17:52:34.851+08:00|2025-07-30T17:52:34.851|     id1|tag1|  true|  2024-11-12|       4.34|
|2025-08-14T17:51:34.851+08:00|2025-07-29T17:51:34.851|     id2|tag2| false|  2024-12-01|       5.54|
|2025-08-14T17:50:34.851+08:00|2025-07-28T17:50:34.851|     id3|tag3| false|  2024-12-22|       7.34|
+-----------------------------+-----------------------+--------+----+------+------------+-----------+
```
```shell
IoTDB> DESC "test_database"."0700HK";
+------------+---------+--------+
|  ColumnName| DataType|Category|
+------------+---------+--------+
|        time|TIMESTAMP|    TIME|
|          ts|TIMESTAMP|   FIELD|
|    model_id|   STRING|   FIELD|
|         tag|   STRING|   FIELD|
|      status|  BOOLEAN|   FIELD|
|arrival_date|     DATE|   FIELD|
| temperature|   DOUBLE|   FIELD|
+------------+---------+--------+
```

#### Case 2

Use source event's time and limit TAG and ATTRIBUTE columns:
- use `key_timestamp` as time column
- use specified fields as TAG columns and ATTRIBUTE columns
- FIELD columns include all fields excluding `key_device`,`key_timestamp`,`key_tag_fields`and`key_attribute_fields`

```hocon
sink {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    sql_dialect = "table"
    storage_group = "test_database"
    key_device = "region" 
    key_timestamp = "ts"
    key_tag_fields = ["tag"]
    key_attribute_fields = ["model_id"]
  }
}
```

The data format of IoTDB output is as follows:

```shell
IoTDB> SELECT * FROM "test_database"."0700HK";
+-----------------------------+----+--------+------+------------+-----------+
|                         time| tag|model_id|status|arrival_date|temperature|
+-----------------------------+----+--------+------+------------+-----------+
|2025-07-30T17:52:34.851+08:00|tag1|     id1|  true|  2024-11-12|       4.34|
|2025-07-29T17:51:34.851+08:00|tag2|     id2| false|  2024-12-01|       5.54|
|2025-07-28T17:50:34.851+08:00|tag3|     id3| false|  2024-12-22|       7.34|
+-----------------------------+----+--------+------+------------+-----------+
```
```shell
IoTDB> DESC "test_database"."0700HK";
+------------+---------+---------+
|  ColumnName| DataType| Category|
+------------+---------+---------+
|        time|TIMESTAMP|     TIME|
|         tag|   STRING|      TAG|
|    model_id|   STRING|ATTRIBUTE|
|      status|  BOOLEAN|    FIELD|
|arrival_date|     DATE|    FIELD|
| temperature|   DOUBLE|    FIELD|
+------------+---------+---------+
```

#### Case 3

Use source event's time and limit FIELD columns:
- use `key_timestamp` as time column
- use specified fields as FIELD columns

```hocon
sink {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    sql_dialect = "table"
    storage_group = "test_database"
    key_device = "region" 
    key_timestamp = "ts"
    key_measurement_fields = ["status", "temperature"]
  }
}
```

The data format of IoTDB output is as follows:

```shell
IoTDB> SELECT * FROM "test_database"."0700HK";
+-----------------------------+------+-----------+
|                         time|status|temperature|
+-----------------------------+------+-----------+
|2025-07-30T17:52:34.851+08:00|  true|       4.34|
|2025-07-29T17:51:34.851+08:00| false|       5.54|
|2025-07-28T17:50:34.851+08:00| false|       7.34|
+-----------------------------+------+-----------+
```
```shell
IoTDB> DESC "test_database"."0700HK";
+-----------+---------+--------+
| ColumnName| DataType|Category|
+-----------+---------+--------+
|       time|TIMESTAMP|    TIME|
|     status|  BOOLEAN|   FIELD|
|temperature|   DOUBLE|   FIELD|
+-----------+---------+-------+
```

#### Case 4: Combined TAG, ATTRIBUTE, and FIELD columns

This case wires all three column categories at once: a TAG column for high-cardinality
filterable metadata, an ATTRIBUTE column for low-cardinality profile-like metadata, and explicit
FIELD columns for measurements. All three are required for a fully-tagged IoTDB-table write.

```hocon
sink {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    sql_dialect = "table"
    storage_group = "test_database"
    key_device = "region"
    key_timestamp = "ts"
    key_tag_fields = ["tag"]
    key_attribute_fields = ["model_id"]
    key_measurement_fields = ["status", "arrival_date", "temperature"]
  }
}
```

The data format of IoTDB output is as follows:

```shell
IoTDB> SELECT * FROM "test_database"."0700HK";
+-----------------------------+----+--------+------+------------+-----------+
|                         time| tag|model_id|status|arrival_date|temperature|
+-----------------------------+----+--------+------+------------+-----------+
|2025-07-30T17:52:34.851+08:00|tag1|     id1|  true|  2024-11-12|       4.34|
|2025-07-29T17:51:34.851+08:00|tag2|     id2| false|  2024-12-01|       5.54|
|2025-07-28T17:50:34.851+08:00|tag3|     id3| false|  2024-12-22|       7.34|
+-----------------------------+----+--------+------+------------+-----------+
```
```shell
IoTDB> DESC "test_database"."0700HK";
+-------------+---------+---------+
|    ColumnName| DataType| Category|
+-------------+---------+---------+
|         time|TIMESTAMP|     TIME|
|          tag|   STRING|      TAG|
|     model_id|   STRING|ATTRIBUTE|
|       status|  BOOLEAN|    FIELD|
| arrival_date|     DATE|    FIELD|
|  temperature|   DOUBLE|    FIELD|
+-------------+---------+---------+
```

## Ready-To-Use Job Example

The following job is complete and runs as-is: it generates five device rows with FakeSource and writes them into IoTDB (tree model): `device_name` becomes the device path under `root.test_group`, `temperature` and `moisture` become measurements, and the processing time is used as the timestamp.

1. Add the connector to `${SEATUNNEL_HOME}/config/plugin_config` and install it:

```plugin_config
--seatunnel-connectors--
connector-fake
connector-iotdb-v2
--end--
```

```bash
sh bin/install-plugin.sh
```

2. Save the job below as `${SEATUNNEL_HOME}/config/fake-to-iotdbv2.conf`:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 5
    schema = {
      fields {
        device_name = string
        temperature = float
        moisture = int
      }
    }
  }
}

sink {
  IoTDBv2 {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    storage_group = "root.test_group"
    key_device = "device_name"
  }
}
```

3. Run the job:

```bash
sh bin/seatunnel.sh --config config/fake-to-iotdbv2.conf -m local
```

4. Check the result: when the job finishes, `Job Statistic Information` appears in the log, and every row is printed above it.

## Changelog

<ChangeLog />
