import ChangeLog from '../changelog/connector-influxdb.md';

# InfluxDB

> InfluxDB Sink 连接器

## 引擎支持

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

将 SeaTunnel 行数据写入 InfluxDB 1.x。Sink 会把一行数据转换成一个 InfluxDB point，并通过
`measurement`、`key_time`、`key_tags` 决定写入的 measurement、时间戳、tag 和 field。

## 关键特性

- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [变更数据捕获](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [ ] [定时刷新](../../introduction/concepts/connector-v2-features.md)

## 数据类型映射

| SeaTunnel 数据类型 | InfluxDB 用法 |
|--------------------|---------------|
| BOOLEAN            | 写为 InfluxDB field。 |
| SMALLINT           | 写为 InfluxDB field。 |
| INT                | 写为 InfluxDB field。 |
| BIGINT             | 写为 InfluxDB field；配置为 `key_time` 时也可以作为时间戳。 |
| FLOAT              | 写为 InfluxDB field。 |
| DOUBLE             | 写为 InfluxDB field。 |
| STRING             | 可写为 InfluxDB field、tag 值，或在配置为 `key_time` 时作为数字时间戳字符串。 |
| TIMESTAMP          | 可用于 `key_time`，连接器会按 UTC 时区转换成 epoch 毫秒。 |

当前 InfluxDB sink 序列化器不支持其他 SeaTunnel 类型。

## Sink 选项

| 参数名                         | 类型     | 必须 | 默认值          | 描述                                                       |
|------------------------------|--------|----|--------------|----------------------------------------------------------|
| url                         | string | 是  | -            | InfluxDB 连接 URL，例如 `http://influxdb-host:8086`。          |
| database                    | string | 是  | -            | InfluxDB 数据库名称。                                           |
| measurement                 | string | 否  | 输入表完整名称      | InfluxDB measurement 名称。不配置时使用输入表名。                     |
| username                    | string | 否  | -            | InfluxDB 用户名。必须和 `password` 一起配置。                         |
| password                    | string | 否  | -            | InfluxDB 密码。必须和 `username` 一起配置。                         |
| key_time                    | string | 否  | processing time | 作为 InfluxDB point 时间戳的字段名。不配置时使用处理时间。                 |
| key_tags                    | array  | 否  | -            | 写为 InfluxDB tag 的字段名。其他字段会写为 point field。               |
| batch_size                  | int    | 否  | 1024         | 缓存多少个 point 后写入 InfluxDB。                                |
| max_retries                 | int    | 否  | -            | 写入失败时的最大重试次数。                                            |
| write_timeout               | int    | 否  | 5            | 已废弃。当前仅向后兼容地解析该参数，InfluxDB 客户端并未真正使用它；请改用 `connect_timeout_ms` 和 `query_timeout_sec`。 |
| retry_backoff_multiplier_ms | int    | 否  | -            | 重试等待时间的倍数，单位毫秒。                                          |
| max_retry_backoff_ms        | int    | 否  | -            | 两次重试之间的最大等待时间，单位毫秒。                                     |
| rp                          | string | 否  | -            | 写入时使用的 retention policy。                                  |
| epoch                       | string | 否  | n            | 客户端使用的时间精度。写入精度识别大写值：`H`、`M`、`S`、`MS`、`U`、`NS`。 |
| connect_timeout_ms          | long   | 否  | 15000        | 连接 InfluxDB 的超时时间，单位毫秒。                                  |
| query_timeout_sec           | int    | 否  | 3            | InfluxDB 客户端读超时时间，单位秒。                                   |
| multi_table_sink_replica    | int    | 否  | 1            | 多表写入时的 sink writer 副本数。请保持为 1：InfluxDB writer 尚未声明副本模式，取值大于 1 会被拒绝。详见 [Sink 常用选项](../common-options/sink-common-options.md)。 |
| common-options              | config | 否  | -            | Sink 插件通用参数，详见 [Sink 通用选项](../common-options/sink-common-options.md)。 |

### url [string]

连接到 InfluxDB 的 URL，例如 `http://influxdb-host:8086`。

### database [string]

InfluxDB 数据库的名称。

### measurement [string]

InfluxDB measurement 的名称。该项可省略；不配置时，sink 会使用输入表完整名称作为
measurement 名称，这在多表写入场景中很常见。
多表输入时，请确保生成的表名可以作为合法的 InfluxDB measurement 名称。

### username [string]

InfluxDB 用户名。

### password [string]

InfluxDB 用户密码。

### key_time [string]

指定 SeaTunnelRow 中作为 InfluxDB measurement 时间戳的字段名。
如果未指定，则使用处理时间作为时间戳，处理时间按毫秒精度写入；该字段必须是 `BIGINT` 或内容为数字的 `STRING`
（数值按 `epoch` 选项配置的精度解释，默认 `n` 即纳秒），或 `TIMESTAMP` 类型
（按 UTC 时区转换为 epoch 毫秒并按毫秒精度写入，因此对任意 `epoch` 取值都能得到正确的时间戳），不支持 ISO-8601 时间戳字符串。

### key_tags [array]

指定 SeaTunnelRow 中作为 InfluxDB measurement tag 的字段名。
如果未指定，所有字段都会作为 InfluxDB measurement field。

### batch_size [int]

批量写入时，当缓冲数量达到 `batch_size` 或时间达到 `checkpoint.interval` 时，数据会刷新到 InfluxDB。
默认值为 `1024`，在每个 checkpoint 和 writer 关闭时也会触发 flush。

### max_retries [int]

写入失败时的最大重试次数。不配置该选项时，sink 只尝试写入一次，失败后直接报错。

### retry_backoff_multiplier_ms [int]

用作生成下一次重试退避延迟的乘数，单位毫秒。
须配合 `max_retry_backoff_ms` 一起配置，否则重试等待时间仍为 `0`。

### max_retry_backoff_ms [int]

两次重试之间的最大等待时间，单位毫秒。
须配合 `retry_backoff_multiplier_ms` 一起配置，否则重试等待时间仍为 `0`。

### write_timeout [int]

已废弃。该参数目前仍会被解析（仅为向后兼容），但 InfluxDB 客户端从未使用它，修改该值
不会有任何运行时效果。请使用 `connect_timeout_ms` 和 `query_timeout_sec` 控制客户端超时。

### rp [string]

写入 point 时使用的 retention policy。

### epoch [string]

InfluxDB 客户端使用的时间精度。用于 sink 写入精度时，当前连接器识别大写值 `H`、`M`、`S`、`MS`、
`U`、`NS`。默认值 `n` 会按纳秒精度处理。

### query_timeout_sec [int]

InfluxDB 客户端读超时时间，单位秒。

### connect_timeout_ms [long]

连接 InfluxDB 的超时时间，单位毫秒。默认值为 `15000`。

### 通用选项

Sink 插件通用参数，请参考 [Sink 通用选项](../common-options/sink-common-options.md) 详见。

## 任务示例

### 写入一个 Measurement

将行数据写入指定 measurement 的简单示例。

```hocon
sink {
  InfluxDB {
    url = "http://influxdb-host:8086"
    database = "test"
    measurement = "sink"
    key_time = "time"
    key_tags = ["label"]
    batch_size = 1
  }
}
```

### 不显式配置 Measurement

不配置 `measurement` 时，sink 会使用输入表完整名称作为 measurement 名称。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    schema = {
      table = "influxdb_sink"
      fields {
        label = STRING
        c_string = STRING
        c_double = DOUBLE
        c_bigint = BIGINT
        c_float = FLOAT
        c_int = INT
        c_smallint = SMALLINT
        c_boolean = BOOLEAN
        time = BIGINT
      }
    }
    rows = [
      {
        kind = INSERT
        fields = ["label_1", "sink_1", 4.3, 200, 2.5, 2, 5, true, 1627529632356]
      }
    ]
  }
}

sink {
  InfluxDB {
    url = "http://influxdb-host:8086"
    database = "test"
    key_time = "time"
    key_tags = ["label"]
    batch_size = 1
  }
}
```

### 多表写入

不配置 `measurement` 时，每个上游表会写入一个以该表名命名的 measurement，这是多表输入的常用配置方式。

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  Mysql-CDC {
    url = "jdbc:mysql://127.0.0.1:3306/seatunnel"
    username = "root"
    password = "******"

    table-names = ["seatunnel.role","seatunnel.user","galileo.Bucket"]
  }
}

transform {
}

sink {
  InfluxDB {
    url = "http://influxdb-host:8086"
    database = "test"
    key_time = "time"
    batch_size = 1
  }
}
```

### 每个 Measurement 独立写入并使用多副本 Writer

当上游表数量很大时，也请将 `multi_table_sink_replica` 保持为 1：InfluxDB writer 尚未声明副本模式，取值大于 1 会被拒绝。

```hocon
env {
  parallelism = 2
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}

source {
  Mysql-CDC {
    url = "jdbc:mysql://127.0.0.1:3306/seatunnel"
    username = "root"
    password = "******"
    table-names = ["seatunnel.role", "seatunnel.user", "galileo.Bucket"]
  }
}

sink {
  InfluxDB {
    url = "http://influxdb-host:8086"
    database = "test"
    key_time = "time"
    key_tags = ["label"]
    batch_size = 2048
    max_retries = 3
    retry_backoff_multiplier_ms = 100
    max_retry_backoff_ms = 5000
    multi_table_sink_replica = 1
  }
}
```

## 变更日志

<ChangeLog />
