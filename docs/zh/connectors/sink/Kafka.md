import ChangeLog from '../changelog/connector-kafka.md';

# Kafka

> Kafka 数据接收器

## 支持引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 主要特性

- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [cdc](../../introduction/concepts/connector-v2-features.md)
- [ ] [定时刷新](../../introduction/concepts/connector-v2-features.md)

> 默认的 `semantics = NON` 直接发送记录，不使用 Kafka 事务。故障时可能丢失或重复发送记录。设置 `semantics = EXACTLY_ONCE` 并启用 checkpoint 后，Sink 会随 checkpoint 提交 Kafka 事务。参见[语义](#语义)。

## 描述

将 Rows 内容发送到 Kafka topic

## 连通性 Dry Run

`--dry-run connect` 先校验上游 schema 和本地序列化配置，再通过 AdminClient 检查 Kafka 元数据。即使配置 `semantics = EXACTLY_ONCE`，也不会创建 producer、写入记录、创建主题或初始化事务。

对于固定 `topic`，校验主题是否存在，以及显式 `partition` 是否在有效范围内。对于 `${field}` 主题，仅校验引用字段和 broker 连通性：运行时第一个匹配字段的值作为完整主题名，因此没有记录时无法检查目标主题是否存在或分区上界。此类主题的 `VALIDATED` 结果仅覆盖上述有限检查。显式负分区会被拒绝，但 `NATIVE` 忽略顶层 `partition`，使用记录中的分区。

校验复用 writer 的本地序列化构造逻辑，包括字段和格式检查。它无法验证记录值、动态主题、记录中的分区、基于内容的 `assign_partitions` 路由、自定义 producer 行为、Produce 权限或事务权限。能够读取元数据不代表作业一定能成功写入。

与 writer 一致，顶层 `bootstrap.servers` 优先于 `kafka.config` 中的同名配置。元数据操作共用最多 30 秒的截止时间，并遵守较小且有效的 Kafka API/请求超时。主题不存在时校验失败，不会自动创建主题；请在校验前创建目标主题。

即使 broker 启用了运行时自动创建主题，dry-run 也不会创建缺失的主题。
每个上游表分别执行校验、元数据请求和客户端清理；超时按表计算，并非整个多表作业的总时限。

Dry-run 诊断指出无效选项（包括 `topic` 中引用缺失字段的 `${field}`）及已知的元数据失败类别，
不回显配置值或原始客户端异常。通用客户端失败及未知失败使用脱敏诊断，并提示检查 broker 连通性和 Kafka 客户端配置。

## 支持的数据源信息

为了使用 Kafka 连接器，需要以下依赖项
可以通过 install-plugin.sh 或从 Maven 中央存储库下载

| 数据源   | 支持版本 | Maven                                                                         |
|-------|------|-------------------------------------------------------------------------------|
| Kafka | 通用   | [下载](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-kafka) |

## 接收器选项

> 注意：`partition` 和 `partition_key_fields` 互斥，同时配置会校验失败，只能配置其中一个。

|          名称          |   类型   | 是否需要 | 默认值  | 描述                                                                                                                                                                                                                                                                 |
|----------------------|--------|------|------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| topic                | String | 是    | -    | 当表用作接收器时，topic 名称是要写入数据的 topic                                                                                                                                                                                                                                     |
| bootstrap.servers    | String | 是    | -    | Kafka brokers 使用逗号分隔                                                                                                                                                                                                                                               |
| kafka.config         | Map    | 否    | -    | 除了上述 Kafka Producer 客户端必须指定的参数外，用户还可以为 Producer 客户端指定多个非强制参数，涵盖 [Kafka官方文档中指定的所有生产者参数](https://kafka.apache.org/documentation.html#producerconfigs)                                                                                                                |
| semantics            | String | 否    | NON  | 可以选择的语义是 EXACTLY_ONCE/AT_LEAST_ONCE/NON，默认 NON。                                                                                                                                                                                                                    |
| partition_key_fields | Array  | 否    | -    | 配置字段用作 kafka 消息的key                                                                                                                                                                                                                                                |
| kafka_headers_fields | Array  | 否    | -    | 配置字段用作 kafka 消息的headers。字段值将被转换为字符串并用作 header 值                                                                                                                                                                                                                   |
| kafka_message_value_fields | Array  | 否    | -    | 配置哪些字段作为 kafka 消息的 value。如果没有指定，则将使用行中的所有字段（除了 `kafka_headers_fields` 中的字段）。 注意：此选项不支持 `native`, `compatible_debezium_json` 和 `compatible_kafka_connect_json` 格式。                                                                                      |
| partition            | Int    | 否    | -    | 可以指定分区，所有消息都会发送到此分区                                                                                                                                                                                                                                                |
| assign_partitions    | Array  | 否    | -    | 可以根据消息的内容决定发送哪个分区,该参数的作用是分发信息                                                                                                                                                                                                                                      |
| transaction_prefix   | String | 否    | -    | 当 `semantics` 为 `EXACTLY_ONCE` 时，生产者会把消息写入 Kafka 事务。Kafka 通过 transaction id 区分不同事务，因此每个同时运行的 Sink 应使用不同前缀，同一作业的多个 Sink 也一样。                                                                                                                                           |
| format               | String | 否    | json | 数据格式。默认格式是json。可选 text, canal_json, debezium_json, compatible_debezium_json, ogg_json, maxwell_json, avro, protobuf 和 native。如果使用 json 或 text 格式，默认字段分隔符是 `,`。如果自定义分隔符，请添加 `field_delimiter` 选项。如果使用 canal 格式，请参考 [canal-json](../formats/canal-json.md)。如果使用 debezium 格式，请参阅 [debezium-json](../formats/debezium-json.md) 了解详细信息 |
| merge_update_event  | boolean | 否   | false | 必须使用 `format = "canal_json"` 并配置非空的 `partition_key_fields`。同一源记录的相邻前后镜像合并为一条 Canal `UPDATE`，具体限制见下文。 |
| field_delimiter      | String | 否    | ,    | 自定义数据格式的字段分隔符                                                                                                                                                                                                                                                      |
| common-options       |        | 否    | -    | Sink插件常用参数，请参考 [Sink常用选项 ](../common-options/sink-common-options.md) 了解详情                                                                                                                                                                                                         |
|protobuf_message_name|String|否|-| format配置为protobuf时生效，取Message名称                                                                                                                                                                                                                                    |
|protobuf_schema|String|否|-| format配置为protobuf时生效取Schema名称                                                                                                                                                                                                                                      |
| avro_row_nullable    | Boolean | 否    | false | 当格式设置为 avro 时生效。当 ROW 字段（含嵌套在另一个 ROW、ARRAY 或 MAP 中的 ROW）可能为 `null` 时设为 `true`，此时 ROW 以可空 Avro union 而非裸 record 写入；读取端必须开启同一选项。详见 [Avro 格式](../formats/avro.md#avro_row_nullable)。 |

## 参数解释

### Topic 格式

目前支持两种格式：

1. 填写topic名称

2. 使用上游数据中的字段值作为 topic ,格式是 `${your field name}`, 其中 topic 是上游数据的其中一列的值

   例如，上游数据如下：

| name | age |     data      |
|------|-----|---------------|
| Jack | 16  | data-example1 |
| Mary | 23  | data-example2 |

如果 `${name}` 设置为 topic。因此，第一行发送到 Jack topic，第二行发送到 Mary topic。

### 语义

在 EXACTLY_ONCE 中，生产者将在 Kafka 事务中写入所有消息，这些消息将在检查点上提交给 Kafka，该模式下能保证数据精确写入kafka一次，即使任务失败重试也不会出现数据重复和丢失
在 AT_LEAST_ONCE 中，生产者将等待 Kafka 缓冲区中所有未完成的消息在检查点上被 Kafka 生产者确认，该模式下能保证数据至少写入kafka一次，即使任务失败
NON 不提供任何保证：如果 Kafka 代理出现问题，消息可能会丢失，并且消息可能会重复，该模式下，任务失败重试可能会产生数据丢失或重复。

使用 `EXACTLY_ONCE` 时需要开启 checkpoint，并为每个同时运行的 Kafka Sink 配置唯一的 `transaction_prefix`，同一作业中的多个 Sink 也一样。多个 Sink 复用事务前缀可能导致 Kafka 事务冲突。

新建的并行 writer 会在配置的前缀后追加子任务索引；单 writer 保留配置的前缀。未配置前缀时，每个新 writer 使用基于 UUID 的前缀。恢复时沿用 checkpoint 中保存的前缀，以便使用原事务 ID 隔离未完成的事务。旧并行作业若共用配置前缀，恢复后仍可能相互隔离；采用新 ID 需要计划一次不带旧 Sink 状态的重启，并核对源端位点。

### Canal 元数据与字段投影

以下修正即使在 `merge_update_event = false` 时也生效：通过 `kafka_headers_fields` 或 `kafka_message_value_fields` 投影字段时，Canal `ts` 保留记录事件时间，不再丢失。记录缺少 database、table 或事件时间时，对应字段输出 null，不再沿用上一条记录的元数据。下游应明确处理缺失元数据。

### 合并更新事件

当 `format = "canal_json"` 且 `merge_update_event = true` 时，必须配置非空的 `partition_key_fields` 来唯一标识源记录（通常使用主键），同一记录的变更必须有序到达同一个 writer。同表、同键、同 topic 的相邻 BEFORE/AFTER 合并为一条 Canal UPDATE，完整前后镜像分别写入 `old` 和 `data`。默认 false 保留 DELETE/INSERT 行为。

Writer 缓存序列化字节与路由，上游复用行对象不会改变前镜像。所有 semantics 模式的 checkpoint 均保存缓存，旧 checkpoint 没有缓存字段时仍可恢复。含待配对缓存的状态必须保持 writer 分配、并行度并继续启用合并，扩缩容或关闭合并会明确拒绝。这不会提升所选模式的投递保证。

交错事件及键、topic、表变化保留 DELETE/INSERT，不会合并无关记录。配对使用包括 schema 在内的完整源表 ID。未配对 AFTER 输出 INSERT；正常输入结束时若仍有 BEFORE，writer 会在最终 prepare/commit 之前报错。取消和失败清理只释放资源，不会触发完整性校验。Zeta 和 Flink 的普通 checkpoint 及不排空输入的 savepoint 保留未配对镜像，恢复后可与 AFTER 配对。Spark 在每个分区 writer（包括每个微批）提交前校验完整性，不在微批间携带 writer 状态，因此完整更新必须在同一分区的同一微批内提供两个镜像。不会静默丢弃 BEFORE 或发送 tombstone。

所有键字段均不能为 null。开启合并后，Kafka key 使用固定 INSERT 类型、不带事件时间的 Canal 外层结构，确保不同变更类型的 key 字节一致。消息 value 仍携带真实变更类型和事件时间，使用 `kafka_message_value_fields` 投影时也会保留。必须使用 Kafka 默认的按键分区方式；`assign_partitions`、自定义 `kafka.config.partitioner.class` 和 `partitioner.ignore.keys=true` 会被拒绝，因为这些配置无法保证相同路由。

以下示例适用于以 `id` 为主键、同键变更有序的 CDC 流：

```hocon
sink {
  Kafka {
    bootstrap.servers = "kafka:9092"
    topic = "orders"
    format = "canal_json"
    merge_update_event = true
    partition_key_fields = ["id"]
  }
}
```

### 分区关键字段

例如，如果你想使用上游数据中的字段值作为键，可以将这些字段名指定给此属性

上游数据如下所示：

| name | age |     data      |
|------|-----|---------------|
| Jack | 16  | data-example1 |
| Mary | 23  | data-example2 |

如果将 name 设置为 key，那么 name 列的哈希值将决定消息发送到哪个分区。
如果没有设置分区键字段，则将发送空消息键。
消息 key 的格式为 json，如果设置 name 为 key，例如 `{"name":"Jack"}`。
所选的字段必须是上游数据中已存在的字段。

### Kafka Headers 字段

例如，如果你想使用上游数据中的字段值作为 kafka 消息的 headers，可以将这些字段名指定给此属性。

上游数据如下所示：

| name | age |     data      | source | traceId   |
|------|-----|---------------|--------|-----------|
| Jack | 16  | data-example1 | web    | trace-123 |
| Mary | 23  | data-example2 | mobile | trace-456 |

如果将 source 和 traceId 设置为 kafka headers 字段，那么这些字段值将作为 headers 添加到 kafka 消息中。
例如，第一行将具有 headers：`source=web` 和 `traceId=trace-123`。
字段值将被转换为字符串并用作 header 值。
所选的字段必须是上游数据中已存在的字段。

注意：
配置为 Kafka headers 的字段将不会包含在消息的 value（payload）中，而只会存在于 Kafka 消息的 headers 中。
`format = native` 时不支持 `kafka_headers_fields`。

### 分区分配

假设总有五个分区，配置中的 assign_partitions 字段设置为：
assign_partitions = ["shoe", "clothing"]
在这种情况下，包含 "shoe" 的消息将被发送到第零个分区，因为 "shoe" 在 assign_partitions 中被标记为零， 而包含 "clothing" 的消息将被发送到第一个分区。
对于其他的消息，我们将使用哈希算法将它们均匀地分配到剩余的分区中。
这个功能是通过 MessageContentPartitioner 类实现的，该类实现了 org.apache.kafka.clients.producer.Partitioner 接口。如果我们需要自定义分区，我们需要实现这个接口。

## 任务示例

### 简单

> 此示例展示了如何定义一个 SeaTunnel 同步任务，该任务能够通过 FakeSource 自动产生数据并将其发送到 Kafka Sink。在这个例子中，FakeSource 会生成总共 16 行数据（`row.num=16`），每一行都包含两个字段，即 `name`（字符串类型）和 `age`（整型）。最终，这些数据将被发送到名为 test_topic 的 topic 中，因此该 topic 也将包含 16 行数据。
> 如果你还未安装和部署 SeaTunnel，你需要参照 [安装SeaTunnel](../../getting-started/locally/deployment.md) 的指南来进行安装和部署。完成安装和部署后，你可以按照 [快速开始使用 SeaTunnel 引擎](../../getting-started/locally/quick-start-seatunnel-engine.md) 的指南来运行任务。

```hocon
# Defining the runtime environment
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    parallelism = 1
    plugin_output = "fake"
    row.num = 16
    schema = {
      fields {
        name = "string"
        age = "int"
      }
    }
  }
}

sink {
  kafka {
      topic = "test_topic"
      bootstrap.servers = "localhost:9092"
      format = json
      semantics = EXACTLY_ONCE
      kafka.config = {
        acks = "all"
        request.timeout.ms = 60000
        buffer.memory = 33554432
      }
  }
}
```

### 使用 Kafka Headers

本示例展示如何使用 `kafka_headers_fields` 将上游字段设置为 Kafka 消息头：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    parallelism = 1
    plugin_output = "fake"
    row.num = 16
    schema = {
      fields {
        name = "string"
        age = "int"
        source = "string"
        traceId = "string"
      }
    }
  }
}

sink {
  Kafka {
      topic = "test_topic"
      bootstrap.servers = "localhost:9092"
      format = json
      partition_key_fields = ["name"]
      kafka_headers_fields = ["source", "traceId"]
      semantics = EXACTLY_ONCE
      kafka.config = {
        acks = "all"
        request.timeout.ms = 60000
        buffer.memory = 33554432
      }
  }
}
```

### AWS MSK SASL/SCRAM

将以下 `${username}` 和 `${password}` 替换为 AWS MSK 中的配置值。

```hocon
sink {
  kafka {
      topic = "seatunnel"
      bootstrap.servers = "localhost:9092"
      format = json
      semantics = EXACTLY_ONCE
      kafka.config = {
         security.protocol=SASL_SSL
         sasl.mechanism=SCRAM-SHA-512
         sasl.jaas.config="org.apache.kafka.common.security.scram.ScramLoginModule required \nusername=${username}\npassword=${password};"
      }
  }
}
```

### AWS MSK IAM

从 https://github.com/aws/aws-msk-iam-auth/releases 下载 `aws-msk-iam-auth-1.1.5.jar`
并将其放入 `$SEATUNNEL_HOME/plugin/kafka/lib` 中目录。
请确保 IAM 策略具有 `kafka-cluster:Connect`
如下配置：

```hocon
"Effect": "Allow",
"Action": [
    "kafka-cluster:Connect",
    "kafka-cluster:AlterCluster",
    "kafka-cluster:DescribeCluster"
],
```

接收器配置

```hocon
sink {
  kafka {
      topic = "seatunnel"
      bootstrap.servers = "localhost:9092"
      format = json
      semantics = EXACTLY_ONCE
      kafka.config = {
         security.protocol=SASL_SSL
         sasl.mechanism=AWS_MSK_IAM
         sasl.jaas.config="software.amazon.msk.auth.iam.IAMLoginModule required;"
         sasl.client.callback.handler.class="software.amazon.msk.auth.iam.IAMClientCallbackHandler"
      }
  }
}
```

### Kerberos 认证示例

请在启动 SeaTunnel 之前设置 JVM 参数 `java.security.krb5.conf` 或更新 `/etc/krb5.conf` 中的默认 `krb5.conf`。

接收器配置示例：

```hocon
sink {
   Kafka {
      topic = "seatunnel"
      bootstrap.servers = "localhost:9092"
      format = json
      semantics = EXACTLY_ONCE
      kafka.config = {
         security.protocol = SASL_PLAINTEXT
         sasl.kerberos.service.name = kafka
         sasl.mechanism = GSSAPI
         sasl.jaas.config = "com.sun.security.auth.module.Krb5LoginModule required \n        useKeyTab=true \n        storeKey=true  \n        keyTab=\"/path/to/xxx.keytab\" \n        principal=\"user@xxx.com\";"
      }
   }
}
```


### Protobuf配置

`format` 设置为 `protobuf`，配置`protobuf`数据结构，`protobuf_message_name`和`protobuf_schema`参数

使用样例：

```hocon
sink {
  kafka {
      topic = "test_protobuf_topic_fake_source"
      bootstrap.servers = "kafkaCluster:9092"
      format = protobuf
      kafka.config = {
        acks = "all"
        request.timeout.ms = 60000
        buffer.memory = 33554432
      }
      protobuf_message_name = Person
      protobuf_schema = """
              syntax = "proto3";

              package org.apache.seatunnel.format.protobuf;

              option java_outer_classname = "ProtobufE2E";

              message Person {
                int32 c_int32 = 1;
                int64 c_int64 = 2;
                float c_float = 3;
                double c_double = 4;
                bool c_bool = 5;
                string c_string = 6;
                bytes c_bytes = 7;

                message Address {
                  string street = 1;
                  string city = 2;
                  string state = 3;
                  string zip = 4;
                }

                Address address = 8;

                map<string, float> attributes = 9;

                repeated string phone_numbers = 10;
              }
              """
  }
}
```

### format
如果需要写入Kafka原生的信息，可以参考下面的配置。

配置示例:
```hocon
sink {
  kafka {
      topic = "test_topic_native_sink"
      bootstrap.servers = "kafkaCluster:9092"
      format = "NATIVE"
  }
}
```

输入参数要求如下:
```json
{
  "headers": {
    "header1": "header1",
    "header2": "header2"
  },
  "key": "dGVzdF9ieXRlc19kYXRh",
  "partition": 3,
  "timestamp": 1672531200000,
  "value": "dGVzdF9ieXRlc19kYXRh"
}
```
Note：key/value 需要 byte[] 类型。sink 的 NATIVE schema 只使用 `headers`、`key`、`partition`、`timestamp` 和 `value` 这五个字段；`timestampType` 由 source 端产生，不属于 sink 的输入。

### 流式 EXACTLY_ONCE 与 Checkpoint 协同

长时间运行的流式作业若不能容忍丢失或重复，需要开启 checkpoint 并把 `semantics` 设置为 `EXACTLY_ONCE`。SeaTunnel 会把 Kafka 事务与 checkpoint 协调，保证每个 in-flight 批次和对应的消费 offset 原子提交。

```hocon
env {
  parallelism = 2
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}

source {
  Kafka {
    topic = "orders"
    bootstrap.servers = "localhost:9092"
    consumer.group = "orders_consumer"
    start_mode = group_offsets
    format = json
    schema = {
      fields {
        order_id = bigint
        user_id = bigint
        amount = double
      }
    }
  }
}

sink {
  Kafka {
    topic = "orders_sink"
    bootstrap.servers = "localhost:9092"
    format = json
    semantics = EXACTLY_ONCE
    transaction_prefix = "orders_pipeline"
    kafka.config = {
      "transaction.timeout.ms" = "900000"
    }
    partition_key_fields = ["order_id"]
  }
}
```

注意：每个同时运行的 Kafka Sink 都必须使用唯一的 `transaction_prefix`，同一作业的多个 Sink 也一样。并行度大于 1 的新 writer 使用 `<prefix>-subtask-<index>-<checkpoint>` 事务 ID，Kafka ACL 需要覆盖此格式。

### NATIVE 格式下的 Header 转发

当 source 端使用 `format = "NATIVE"`、sink 端同样使用 `format = "NATIVE"` 时，Kafka 的 headers、key、partition、timestamp 等字段会原样回写到下游 topic。这种用法适合在不改写线缆布局的前提下，把已是 Kafka 编码的记录转发到另一个 topic。

```hocon
source {
  Kafka {
    topic = "topic_native_source"
    bootstrap.servers = "localhost:9092"
    format = "NATIVE"
    consumer.group = "native_forwarder"
  }
}

sink {
  Kafka {
    topic = "topic_native_sink"
    bootstrap.servers = "localhost:9092"
    format = "NATIVE"
  }
}
```

注意：上游记录使用 `format = "NATIVE"` 时，`key` 和 `value` 列为 `byte[]`。`kafka_headers_fields` 不能与 `format = "NATIVE"` 同时使用：若两者同时配置，sink 在构建序列化器时会抛出 `KafkaConnectorException(OPERATION_NOT_SUPPORTED)`，作业将无法启动。NATIVE 输入的记录 headers 并未写入 `value` 字节数组——它们保存在 Kafka 记录的独立 headers 中，因此 `kafka_headers_fields` 无法与该格式组合使用。

## 常见问题

### Kafka Sink 会自动创建 topic 吗？

SeaTunnel Kafka Sink 本身不会主动创建 Kafka topic，只是向配置的 `topic` 写入数据。topic 是否自动创建取决于 Kafka Broker 的 `auto.create.topics.enable` 配置。

生产环境中建议提前手动创建 topic，以便自行控制分区数、副本数、保留策略和 ACL。不要依赖自动创建，因为 Broker 可能已将 `auto.create.topics.enable` 设为 `false`。

### 不配置 `partition_key_fields` 会怎样？

若未设置 `partition_key_fields`，SeaTunnel 将以 **null** 作为 Kafka 消息 key 发送记录，Kafka 会使用默认的分区策略（null key 记录使用粘性分区器，而非严格轮询）将记录分散到各分区。

这适合做负载均衡，但**不适合**需要相同业务 key 的记录落入同一分区以保证顺序的场景。如有顺序要求，请配置 `partition_key_fields`。

### 如何实现精确一次（exactly-once）写入？

将 `semantics` 设为 `EXACTLY_ONCE` 以启用精确一次语义，并配置 `transaction_prefix`
为每个同时运行的 Kafka Sink 提供唯一的事务 ID 前缀。SeaTunnel 会将 Kafka 事务与 checkpoint 协调来实现 exactly-once：

```hocon
sink {
  kafka {
    topic = "output-topic"
    bootstrap.servers = "localhost:9092"
    semantics = EXACTLY_ONCE
    transaction_prefix = "SeaTunnelJob"
    kafka.config = {
      "transaction.timeout.ms" = "900000"
    }
  }
}
```

确保 Kafka Broker 开启了事务支持，且 `transaction.timeout.ms` 与 checkpoint 间隔相匹配。

在 `EXACTLY_ONCE` 语义下，发送失败会让 checkpoint 失败，而不是静默丢弃数据。此时可能出现两种错误：

| 错误码      | 名称                      | 含义                                        | 处理建议                                                             |
|----------|-------------------------|-------------------------------------------|------------------------------------------------------------------|
| KAFKA-08 | TRANSACTION_NOT_STARTED | 事务中已有数据，但 Kafka 始终未在 Broker 端完成该事务的注册。    | 检查 Broker 是否可用，以及 `transaction.timeout.ms` 是否小于 checkpoint 间隔。   |
| KAFKA-09 | PRODUCE_DATA_FAILED     | 事务中的某条数据异步发送失败。                           | 查看异常 cause；可重试的异常通常在 checkpoint 重试后恢复，其他异常需要排查 Broker 端问题。      |

两种错误都会中止当前事务，受影响的数据会从上一个已完成的 checkpoint 重新发送，不会丢失。

### 如何配置 SASL/Kerberos 认证？

连接器只会把 `kafka.config` 块中的属性透传给 Kafka 客户端，像 `kafka.security.protocol` 这样的顶层键不会被识别，会被静默忽略。认证相关的配置需要放在 `kafka.config` 中：

```hocon
sink {
  kafka {
    topic = "secure-topic"
    bootstrap.servers = "broker:9092"
    kafka.config = {
      security.protocol = "SASL_PLAINTEXT"
      sasl.mechanism = "GSSAPI"
      sasl.kerberos.service.name = "kafka"
      sasl.jaas.config = """com.sun.security.auth.module.Krb5LoginModule required
        useKeyTab=true
        keyTab="/etc/kafka/kafka.keytab"
        principal="user@REALM.COM";"""
    }
  }
}
```

### Kafka Sink 支持哪些消息格式？

支持：`json`、`text`、`canal_json`、`debezium_json`、`compatible_debezium_json`、`ogg_json`、`maxwell_json`、`avro`、`protobuf` 和 `NATIVE`。当上游数据已经是带 headers、key 和 value 字节字段的 Kafka 原生格式时，使用 `NATIVE` 格式。

## 变更日志

<ChangeLog />
