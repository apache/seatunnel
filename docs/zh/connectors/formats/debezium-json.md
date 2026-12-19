# Debezium 格式

变更数据捕获格式:
序列化模式、反序列化模式

Debezium 是一套分布式服务，用于捕获数据库中的变化，以便您的应用程序可以看到这些变化并对其做出响应。Debezium 在变更事件流中记录每个数据库表中的所有行级变化，应用程序只需读取这些流，就可以按照它们发生的顺序看到变更事件

SeaTunnel 支持将 Debezium JSON 消息解析为 INSERT/UPDATE/DELETE 消息并导入到 seatunnel 系统中。在许多情况下，利用这个特性是非常有用的，例如:

        将增量数据从数据库同步到其他系统
        审计日志
        数据库的实时物化视图
        关联维度数据库的变更历史，等等。

SeaTunnel 还支持将 SeaTunnel 中的 INSERT/UPDATE/DELETE 消息解析为 Debezium JSON 消息，并将其发送到类似 Kafka 这样的存储中

## 限制

更新消息必须包含完整行数据；仅包含变更字段的部分更新暂不支持。

# 格式选项

|                选项                 |  默认值   | 是否需要 |                  描述                  |
|-----------------------------------|--------|------|--------------------------------------|
| format                            | json   | 是    | 指定要使用的格式，这里应该是 'debezium_json'.      |
| debezium_record_include_schema    | true   | 否    | Kafka 和 Amazon SQS 数据源选项。Debezium JSON 记录是否携带 schema 信封。消费不带 schema 的 Debezium JSON 时设置为 `false`。 |
| debezium_record_table_filter      | (none) | 否    | Kafka 数据源选项。按表标识过滤 Debezium 记录。      |
| debezium_decimal_handling_mode    | precise | 否   | Kafka 与 Amazon SQS 数据源选项。Debezium 连接器对 `DECIMAL` 列的编码方式：`precise`、`double` 或 `string`。参见 [Decimal 处理](#decimal-处理)。 |

> **注意：** 带前缀的 `debezium-json.ignore-parse-errors` 不是有效的配置项，配置后不会生效。是否跳过无法解析的记录由各连接器自行决定（例如 Kafka 读取 Debezium JSON 时始终跳过）。

:::warning

在当前的 SeaTunnel 实现中，`debezium-json.ignore-parse-errors` 不会从作业配置中读取。Kafka source
在 `debezium_json` 格式下遇到解析错误的行会直接跳过，而 Amazon SQS source 则会直接失败。Debezium 记录是否携带
schema 由连接器自己的选项控制（例如 Kafka source 的 `debezium_record_include_schema`），而不是 `debezium-json.*` 选项。

:::

## Decimal 处理

Debezium 按照其 `decimal.handling.mode` 对 `DECIMAL` 和 `NUMERIC` 列进行编码。请把 source 的
`debezium_decimal_handling_mode` 设为相同的值：

| Debezium `decimal.handling.mode` | JSON 值                               | `debezium_decimal_handling_mode` |
|----------------------------------|---------------------------------------|----------------------------------|
| `precise`（默认）                 | base64 编码的无标度字节，例如 `"MDk="`  | `precise`（默认）                 |
| `double`                         | 数字，例如 `123.45`                    | `double`                         |
| `string`                         | 十进制字面量，例如 `"123.45"`           | `string`                         |

仅由数字组成的字面量（例如 `"1234"`）同时也是合法的 base64，读取端无法自行区分这两种编码：
`precise` 会把它当作字节解码，`string` 会把它读作数字 1234。在 `precise` 下，不是合法 base64 的文本会报解析错误。

# 如何使用

## Kafka 使用示例

Debezium 提供了一个统一的变更日志格式，下面是一个 MySQL products 表捕获的变更操作的简单示例

```bash
{
	"before": {
		"id": 111,
		"name": "scooter",
		"description": "Big 2-wheel scooter ",
		"weight": 5.18
	},
	"after": {
		"id": 111,
		"name": "scooter",
		"description": "Big 2-wheel scooter ",
		"weight": 5.17
	},
	"source": {
		"version": "1.1.1.Final",
		"connector": "mysql",
		"name": "dbserver1",
		"ts_ms": 1589362330000,
		"snapshot": "false",
		"db": "inventory",
		"table": "products",
		"server_id": 223344,
		"gtid": null,
		"file": "mysql-bin.000003",
		"pos": 2090,
		"row": 0,
		"thread": 2,
		"query": null
	},
	"op": "u",
	"ts_ms": 1589362330904,
	"transaction": null
}
```

注：请参考 [Debezium 文档](https://github.com/debezium/debezium/blob/v1.9.8.Final/documentation/modules/ROOT/pages/connectors/mysql.adoc#data-change-events) 以了解每个字段的含义

MySQL 的 products 表有 4 列（id、name、description 和 weight）
上述 JSON 消息是产品表的一个更新变更事件，其中 id = 111 的行的 weight 值从 5.18 变为 5.17
假设消息已经同步到 Kafka 主题 products_binlog，那么我们可以使用以下的 SeaTunnel 配置来消费这个主题并通过 Debezium 格式解释变更事件。

在此配置中，您必须指定 `schema` 和 `debezium_record_include_schema` 选项：
- `schema` 应与您的表格式相同
- 如果您的 json 数据包含 `schema` 字段，`debezium_record_include_schema` 应为 true，如果您的 json 数据不包含 `schema` 字段，`debezium_record_include_schema` 应为 false
- `{"schema" : {}, "payload": { "before" : {}, "after": {} ... } }` --> `true`
- `{"before" : {}, "after": {} ... }` --> `false`"

```bash
env {
    parallelism = 1
    job.mode = "BATCH"
}

source {
  Kafka {
    bootstrap.servers = "kafkaCluster:9092"
    topic = "products_binlog"
    plugin_output = "kafka_name"
    start_mode = earliest
    schema = {
      fields {
           id = "int"
           name = "string"
           description = "string"
           weight = "string"
      }
    }
    debezium_record_include_schema = false
    format = debezium_json
  }

}

transform {
}

sink {
  Kafka {
    bootstrap.servers = "kafkaCluster:9092"
    topic = "consume-binlog"
    format = debezium_json
  }
}
```

# 参考

SeaTunnel 还支持以下几种 CDC 变更日志格式，它们同样会被解释为 INSERT/UPDATE/DELETE 消息：

- [Canal JSON](canal-json.md)
- [Maxwell JSON](maxwell-json.md)
- [OGG JSON](ogg-json.md)

