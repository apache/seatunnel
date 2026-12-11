import ChangeLog from '../changelog/connector-iotdb-v2.md';

# IoTDBv2

> IoTDBv2 数据读取器

## 支持引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

用于从 IoTDB 2.x 中读取数据。作业配置中的连接器名称为 `IoTDBv2`。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md) 
  > IoTDB 通过 SQL 查询支持列投影功能。
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义分片](../../introduction/concepts/connector-v2-features.md)

## 支持的数据源信息

| 数据源   | 支持的版本            | 地址             |
|-------|------------------|----------------|
| IoTDB | `2.0 <= version` | localhost:6667 |

## 数据类型映射

| IoTDB 数据类型 | SeaTunnel 数据类型 |
|------------|----------------|
| BOOLEAN    | BOOLEAN        |
| INT32      | TINYINT        |
| INT32      | SMALLINT       |
| INT32      | INT            |
| INT64      | BIGINT         |
| FLOAT      | FLOAT          |
| DOUBLE     | DOUBLE         |
| TEXT       | STRING         |
| STRING     | STRING         |
| TIMESTAMP  | BIGINT         |
| TIMESTAMP  | TIMESTAMP      |
| BLOB       | STRING         |
| DATE       | DATE           |

## Source 选项

| 名称                         | 类型      | 是否必填 | 默认值  | 描述                                                                               |
|----------------------------|---------|------|------|----------------------------------------------------------------------------------|
| node_urls                  | Array   | 是    | -    | IoTDB 集群地址，格式为 `["host1:port"]` 或 `["host1:port","host2:port"]`                  |
| username                   | String  | 是    | -    | IoTDB 用户名                                                                        |
| password                   | String  | 是    | -    | IoTDB 用户密码                                                                       |
| sql_dialect                | String  | 否    | tree | IoTDB 模型，可选值为 `tree` 和 `table`。`tree` 表示树模型，`table` 表示表模型。                         |
| database                   | String  | 否    | -    | 要查询的数据库名，只在表模型中生效                                                                |
| sql                        | String  | 是    | -    | 要执行的 SQL 查询语句                                                                    |
| schema                     | Config  | 是    | -    | 数据模式定义。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。                                                                           |
| fetch_size                 | Integer | 否    | -    | 单次请求从 IoTDB 获取的行数。                                                               |
| lower_bound                | Long    | 否    | -    | 时间范围下界（通过时间列进行数据分片时使用）                                                           |
| upper_bound                | Long    | 否    | -    | 时间范围上界（通过时间列进行数据分片时使用）                                                           |
| num_partitions             | Integer | 否    | -    | 分区数量（通过时间列进行数据分片时使用）：<br/> - 1 个分区：使用完整时间范围 <br/> - 若 (上界 - 下界) < 分区数，则使用差值作为实际分区数 |
| default_thrift_buffer_size | Integer | 否    | -    | IoTDB 客户端使用的默认 Thrift 缓冲区大小。                                                     |
| max_thrift_frame_size      | Integer | 否    | -    | Thrift 最大帧尺寸                                                                     |
| zone_id                    | String  | 否    | -    | 用于时间戳转换和 IoTDB 客户端的 `java.time.ZoneId`，例如 `Asia/Shanghai`。                     |
| enable_cache_leader        | Boolean | 否    | -    | 是否在 IoTDB 客户端启用 Leader 节点缓存。                                                     |
| common-options             |         | 否    | -    | Source 插件常用参数，详见 [Source 常用选项](../common-options/source-common-options.md)                  |

树模型时间列、表模型 TIME 列或表模型 TIMESTAMP FIELD 列映射为 SeaTunnel `TIMESTAMP`（`LocalDateTime`）时，`zone_id` 决定如何将纪元毫秒值转换为本地日期时间。例如，配置 `zone_id = "Asia/Shanghai"` 时，纪元毫秒值 `0` 读为 `1970-01-01T08:00:00`。此选项也会设置两种 SQL 方言下 IoTDB 客户端会话的时区。未配置时，时间戳转换仍使用 UTC，客户端保留原有默认时区。时间戳列映射为 `BIGINT` 时，直接返回原始纪元毫秒值，不做时区转换。

夏令时回拨时，同一个本地时间会出现两次，`LocalDateTime` 无法区分这两个时间点。Source 会拒绝产生此类歧义值的时间戳，避免丢弃原始偏移量，此规则适用于上述三类时间戳列。例如，在 `America/New_York` 时区，`2024-11-03T05:30:00Z` 和 `2024-11-03T06:30:00Z` 都对应本地时间 `2024-11-03T01:30:00`。

对于使用 `TIMESTAMP` 的 IoTDBv2 Source 到 Sink 作业，请在两端配置相同的 `zone_id`，使无歧义本地时间的转换规则保持一致。需要在夏令时切换期间保留每一个时间点时，请将树模型时间键或表模型 TIME 键映射为 `BIGINT`，并在 Sink 中继续使用纪元毫秒时间戳键；也可以在两端都配置 `zone_id = "UTC"`。如需保留表模型 TIMESTAMP FIELD 列的时间点和目标类型，请在两端使用 UTC；将这类字段映射为 `BIGINT` 会改变其 SeaTunnel 类型，无法直接写回 TIMESTAMP FIELD 列。仅配置相同的地区时区，无法保证重叠时间的转换可逆。

可以使用时间列把一次查询拆成多个分片执行。启用分片读取时，需要同时配置 `lower_bound`、`upper_bound` 和 `num_partitions`。

### num_partitions [int]

分区数量

### upper_bound [long]

时间范围上界

### lower_bound [long]

时间范围下界

```
     将时间范围分割成 numPartitions 个分区
     
     若 numPartitions = 1，使用完整的时间范围
     若 (upper_bound - lower_bound) < numPartitions，使用 (upper_bound - lower_bound) 个分区
     
     例：lower_bound = 1, upper_bound = 10, numPartitions = 2
         sql = "select * from test where age > 0 and age < 10"
     
     分区结果：
     split 1: select * from test  where (time >= 1 and time < 6)  and (  age > 0 and age < 10 )
     split 2: select * from test  where (time >= 6 and time < 11) and (  age > 0 and age < 10 )
```

## 示例

### 示例 1：读取 IoTDB 树模型数据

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

上游 IoTDB 的数据格式如下所示:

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

读取到 SeaTunnelRow 的数据格式如下所示:

|      ts       |       device_name        | temperature | moisture | c_int |  c_bigint   | c_float | c_double | c_string | c_boolean |
|---------------|--------------------------|-------------|----------|-------|-------------|---------|----------|----------|-----------|
| 1664035200001 | root.test_group.device_a | 36.1        | 100      | 1     | 21474836470 | 1.0f    | 1.0d     | abc      | true      |
| 1664035200001 | root.test_group.device_b | 36.2        | 101      | 2     | 21474836470 | 2.0f    | 2.0d     | abc      | true      |
| 1664035200001 | root.test_group.device_c | 36.3        | 102      | 3     | 21474836470 | 3.0f    | 3.0d     | abc      | true      |

### 示例 2：读取 IoTDB 表模型数据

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

> 若查询语句中明确了数据库，则无需使用 `database` 参数


上游 IoTDB 的数据格式如下所示：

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

读取到 SeaTunnelRow 的数据格式如下所示：

| ts                      | sn     | type | bidprice | bidsize            | domain | buyno | askprice    |
|-------------------------|--------|------|----------|--------------------|--------|-------|-------------|
| 2025-07-30T17:52:34.851 | 0700HK | L1   | 9        | 10.323907796459721 | true   | 10    | -1064754527 |
| 2025-07-30T17:52:34.951 | 0700HK | L1   | 10       | 9.844574317657585  | false  | 9     | -1088662576 |
| 2025-07-30T17:52:35.051 | 0700HK | L1   | 9        | 9.272974132434069  | true   | 9     | 402003616   |


## 变更日志

<ChangeLog />
