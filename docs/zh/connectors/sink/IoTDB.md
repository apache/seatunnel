import ChangeLog from '../changelog/connector-iotdb.md';

# IoTDB

> IoTDB数据接收器

## 支持引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

用于将数据写入 IoTDB。

## 主要特性

- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)

  > IoTDB 通过幂等写支持`精确一次`功能。如果两条数据使用相同的`key`和`timestamp`，新数据将覆盖旧数据。
- [ ] [cdc](../../introduction/concepts/connector-v2-features.md)

> IoTDB Sink 通过调用 IoTDB 的 insert RPC 写入。当一行带有非唯一的 `(device, timestamp)` 组合时，写入会按 upsert 处理——最新值覆盖之前的值，因此上游重复投递不会产生多余数据。行类型 `UPDATE`/`DELETE` 不会被当作 CDC 操作处理，所有行都按 insert 写入。

## 支持的数据源信息

| 数据源   | 支持的版本                        | 地址             |
|-------|------------------------------|----------------|
| IoTDB | `0.13.0 <= version <= 1.3.X` | localhost:6667 |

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

## Sink 选项

| 名称                          | 类型      | 是否必传 | 默认值                            | 描述                                                                           |
|-----------------------------|---------|------|--------------------------------|------------------------------------------------------------------------------|
| node_urls                   | Array   | 是    | -                              | IoTDB 集群地址，格式为 `["host1:port"]` 或 `["host1:port","host2:port"]`              |
| username                    | String  | 是    | -                              | IoTDB 用户的用户名                                                                 |
| password                    | String  | 是    | -                              | IoTDB 用户的密码                                                                  |
| key_device                  | String  | 是    | -                              | 在SeaTunnelRow中指定 IoTDB 设备ID的字段名                                              |
| key_timestamp               | String  | 否    | processing time                | 在SeaTunnelRow中指定 IoTDB 时间戳的字段名。如果未指定，则使用处理时间作为时间戳                            |
| key_measurement_fields      | Array   | 否    | 排除设备和时间字段                       | 在 SeaTunnelRow 中指定 IoTDB 测点字段列表。未配置时，会写入除 `key_device` 和 `key_timestamp` 对应字段外的其他字段 |
| storage_group               | String  | 否    | -                              | 指定设备存储组（路径前缀） <br/> 例如: deviceId = \${storage_group} + "." +  \${key_device} |
| batch_size                  | Integer | 否    | 1024（见说明）                     | 批量写入时，当缓存行数达到 `batch_size`，数据会刷新到 IoTDB 中。注意：省略该选项时内置默认值实际不会生效——不配置时仅在 checkpoint/关闭时刷新；需要按行数刷新请显式配置 `batch_size`。 |
| max_retries                 | Integer | 否    | -                              | 写入失败后的最大重试次数                                                                 |
| retry_backoff_multiplier_ms | Integer | 否    | -                              | 用作生成下一个退避延迟的乘数                                                               |
| max_retry_backoff_ms        | Integer | 否    | -                              | 尝试重试对 IoTDB 的请求之前等待的时间量                                                      |
| default_thrift_buffer_size  | Integer | 否    | -                              | IoTDB 客户端的初始化 Thrift 缓冲区大小                                                   |
| max_thrift_frame_size       | Integer | 否    | -                              | IoTDB 客户端的最大 Thrift 帧大小                                                       |
| zone_id                     | string  | 否    | -                              | 用于时间戳转换和 IoTDB 客户端的 `java.time.ZoneId`，例如 `Asia/Shanghai`。                     |
| enable_rpc_compression      | Boolean | 否    | -                              | 在 IoTDB 客户端中启用rpc压缩                                                          |
| connection_timeout_in_ms    | Integer | 否    | -                              | 连接到 IoTDB 时等待的最长时间（毫秒）。注意：该选项必须与 `enable_rpc_compression` 一起配置，仅配置它而不配置 `enable_rpc_compression` 会导致配置加载失败。 |
| common-options              |         | 否    | -                              | Sink 插件通用参数，详见 [Sink 通用选项](../common-options/sink-common-options.md)              |

## 写入规则

- `key_device` 必须指定 SeaTunnel 中保存 IoTDB 设备路径的字段名。
- `storage_group` 是字符串前缀。配置后，最终设备路径会由 `storage_group` 和 `key_device` 对应字段值拼接而成。
- `key_timestamp` 可以指定 `STRING`、`BIGINT` 或 `TIMESTAMP` 类型字段。未配置时，连接器会使用当前处理时间。
- 未配置 `key_measurement_fields` 时，会把除 `key_device` 和 `key_timestamp` 之外的所有字段写为测点。
- sink 支持写入 `STRING`、`BOOLEAN`、`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`FLOAT` 和 `DOUBLE` 类型测点。

`key_timestamp` 指向 `TIMESTAMP`（`LocalDateTime`）字段时，`zone_id` 决定如何将其转换为纪元毫秒值。例如，配置 `zone_id = "Asia/Shanghai"` 时，`1970-01-01T08:00:00` 写为纪元毫秒值 `0`。此选项也会设置 IoTDB 客户端会话的时区。未配置时，时间戳转换仍使用 UTC，客户端保留原有默认时区。`BIGINT` 和数字 `STRING` 类型的时间戳键已经表示纪元毫秒值，写入时保持不变。

本地时间存在多个有效偏移量（夏令时回拨导致的重叠）或没有有效偏移量（夏令时跳时导致的空缺）时，Sink 会拒绝该时间戳，不会自动选择偏移量或调整不存在的时间。例如，在 `America/New_York` 时区，`2024-11-03T01:30:00` 存在歧义，`2024-03-10T02:30:00` 则不存在。

对于使用 `TIMESTAMP` 的 IoTDB Source 到 Sink 作业，请在两端配置相同的 `zone_id`，使无歧义本地时间的转换规则保持一致。需要在夏令时切换期间保留每一个时间点时，请在整个作业中使用 `BIGINT` 纪元毫秒时间戳键，或在两端都配置 `zone_id = "UTC"`。已有作业如果为 Sink 显式配置了非 UTC 的 `zone_id`，请查看[迁移指南](../../introduction/concepts/incompatible-changes.md)，因为此选项现在也会影响时间戳转换。

## 示例

### 开箱即用作业示例

下面的作业配置完整、可直接运行：用 FakeSource 生成示例数据并写入 IoTDB。显式设置 `batch_size` 后，数据会按批量大小刷写，而不是等到 checkpoint 才落盘。

1. 在 `${SEATUNNEL_HOME}/config/plugin_config` 中加入连接器并安装：

```plugin_config
--seatunnel-connectors--
connector-fake
connector-iotdb
--end--
```

```bash
sh bin/install-plugin.sh
```

2. 将下面的作业保存为 `${SEATUNNEL_HOME}/config/fake-to-iotdb.conf`：

```hocon
env {
  parallelism = 1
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
      }
    }
  }
}

sink {
  IoTDB {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    key_device = "device_name"
    key_timestamp = "event_ts"
    batch_size = 1024
  }
}
```

3. 运行作业：

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/fake-to-iotdb.conf -m local
```

作业结束后，日志中的 `Job Statistic Information` 会显示写入的行数。每行数据会按 `device_name` 字段对应的设备路径写入 IoTDB 时序。

### 使用 FakeSource 写入 IoTDB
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

上游SeaTunnelRow数据格式如下:

|       device_name        | temperature | moisture |   event_ts    | c_string | c_boolean | c_tinyint | c_smallint | c_int |  c_bigint  | c_float | c_double |
|--------------------------|-------------|----------|---------------|----------|-----------|-----------|------------|-------|------------|---------|----------|
| root.test_group.device_a | 36.1        | 100      | 1664035200001 | abc1     | true      | 1         | 1          | 1     | 2147483648 | 1.0     | 1.0      |
| root.test_group.device_b | 36.2        | 101      | 1664035200001 | abc2     | false     | 2         | 2          | 2     | 2147483649 | 2.0     | 2.0      |
| root.test_group.device_c | 36.3        | 102      | 1664035200001 | abc3     | false     | 3         | 3          | 3     | 2147483649 | 3.0     | 3.0      |

### 案例1

只填写所需的配置：
- 使用当前处理时间作为时间戳
- 测点包括排除了`key_device`后的其余字段

```hocon
sink {
  IoTDB {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    key_device = "device_name" # 使用 device_name 字段作为 deviceId
  }
}
```

IoTDB 数据格式的输出如下:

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

### 案例2

使用源事件的时间：
- 使用指定字段作为时间戳
- 测点包括排除了`key_device`和`key_timestamp`后的其余字段

```hocon
sink {
  IoTDB {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    key_device = "device_name" # 使用 device_name 字段作为 deviceId
    key_timestamp = "event_ts" # 使用 event_ts 字段作为 timestamp
  }
}
```

IoTDB 数据格式的输出如下:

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

### 案例3

使用源事件的时间和限制测量字段：
- 使用指定字段作为时间戳
- 测点仅包括`key_measurement_fields`指定的字段

```hocon
sink {
  IoTDB {
    node_urls = ["localhost:6667"]
    username = "root"
    password = "root"
    key_device = "device_name"
    key_timestamp = "event_ts"
    key_measurement_fields = ["temperature", "moisture"]
  }
}
```

IoTDB 数据格式的输出如下:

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

### 案例4：显式批量刷写的流式写入

对于长时间运行的流式作业，可以调大 `batch_size` 减少单行 RPC 开销。显式配置 `batch_size` 时，连接器在缓冲行数达到 `batch_size` 或 checkpoint 完成时刷新缓冲；若未配置 `batch_size`，则仅在 checkpoint/关闭时刷新。配合 `max_retries` 和 `max_retry_backoff_ms` 可以让任务在 RPC 抖动时保持稳定。

```hocon
env {
  parallelism = 2
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}

sink {
  IoTDB {
    node_urls = ["localhost:6667", "localhost:6668"]
    username = "root"
    password = "root"
    key_device = "device_name"
    key_timestamp = "event_ts"
    batch_size = 2048
    max_retries = 3
    retry_backoff_multiplier_ms = 100
    max_retry_backoff_ms = 5000
  }
}
```

`node_urls` 支持传入多个 IoTDB 节点，这些节点会作为候选主机传给 IoTDB session 客户端。Sink 会为每个任务创建单个 session；写入失败时会在同一 session 上重试，候选主机之间的端点重连由 IoTDB 客户端自身处理。服务端或语句错误并非在所有失败场景下都能恢复成功。

## 变更日志

<ChangeLog />
