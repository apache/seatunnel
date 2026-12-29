import ChangeLog from '../changelog/connector-datahub.md';

# DataHub

> DataHub Sink 连接器

## 引擎支持

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

DataHub Sink 用于将 SeaTunnel 数据写入阿里云 DataHub。

该连接器支持单表写入和多表写入。多表写入时，可以在 `topic` 中使用
`${table_name}` 这类占位符，将不同输入表的数据写入不同的 DataHub Topic。

## 关键特性

- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [变更数据捕获](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [ ] [定时刷新](../../introduction/concepts/connector-v2-features.md)

## 使用前准备

运行 SeaTunnel 任务前，请先创建 DataHub 项目和 Topic。DataHub Topic 的结构中需要包含和上游 SeaTunnel schema 同名的字段，因为该 Sink 会按字段名写入数据。

## Sink 选项

| 名称             | 类型     | 必填 | 默认值 | 描述                                                              |
|----------------|--------|----|-----|-----------------------------------------------------------------|
| endpoint       | string | 是  | -   | DataHub 服务地址。                                                   |
| accessId       | string | 是  | -   | 访问 DataHub 使用的阿里云 Access ID。                                  |
| accessKey      | string | 是  | -   | 访问 DataHub 使用的阿里云 Access Key。                                 |
| project        | string | 是  | -   | DataHub 项目名称。                                                  |
| topic          | string | 是  | -   | DataHub Topic 名称，多表写入时支持 `${table_name}` 等占位符。                |
| timeout        | int    | 否  | 3000 | 客户端连接最大超时时间，单位为毫秒。                                            |
| retryTimes     | int    | 否  | 3   | 写入记录失败时的最大重试次数。                                                |
| multi_table_sink_replica | int | 否 | 1 | 多表 sink writer 的副本数，必须至少为 1。请保持为 1：Datahub writer 尚未声明副本模式，取值大于 1 会被拒绝。详见 [Sink 常用选项](../common-options/sink-common-options.md)。 |
| common-options | config | 否  | -   | Sink 插件通用参数，详见 [Sink 通用选项](../common-options/sink-common-options.md)。 |

### endpoint [string]

DataHub 服务地址，通常以 `http` 或 `https` 开头。

### accessId [string]

访问 DataHub 使用的阿里云 Access ID。

### accessKey [string]

访问 DataHub 使用的阿里云 Access Key。

### project [string]

DataHub 项目名称。

### topic [string]

DataHub Topic 名称。多表写入时可以使用占位符，例如 `${table_name}`、`${database_name}`、
`${schema_name}`（支持的占位符遵循 SeaTunnel `TablePlaceholder` 定义，
例如 `topic = "${table_name}"`）。注意 `${table}` **不是**有效占位符——
Topic 会被创建为字面量字符串 `${table}`。

SeaTunnel 字段名需要和 DataHub Topic 中的字段名一致，因为 sink 会按照 Topic 结构里的字段名写入数据。

### timeout [int]

客户端连接最大超时时间，单位为毫秒。

### retryTimes [int]

写入记录失败时的最大重试次数。

### 通用选项

Sink 插件通用参数，请参考 [Sink 通用选项](../common-options/sink-common-options.md)。
多表写入时，请将通用参数 `multi_table_sink_replica` 保持为 1：Datahub writer 尚未声明副本模式，取值大于 1 会被拒绝。

## 任务示例

### 单表写入单个 Topic

将 fake source 的记录写入单个 DataHub topic 的简单批量任务。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    schema = {
      fields {
        name = "string"
        age = "int"
      }
    }
  }
}

sink {
  DataHub {
    endpoint = "https://datahub.example.aliyuncs.com"
    accessId = "your-access-id"
    accessKey = "your-access-key"
    project = "demo_project"
    topic = "user_topic"
    timeout = 3000
    retryTimes = 3
  }
}
```

### 多表写入匹配的 Topic

当上游 source 提供多个表时，可以使用 `${table_name}` 占位符配置 `topic`，让每个输入表路由到同名的 topic。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"

    tables_configs = [
      {
        row.num = 100
        schema = {
          table = "users"
          fields {
            name = "string"
            age = "int"
          }
        }
      },
      {
        row.num = 200
        schema = {
          table = "orders"
          fields {
            order_id = "int"
            amount = "decimal(10, 2)"
          }
        }
      }
    ]
  }
}

sink {
  DataHub {
    endpoint = "https://datahub.example.aliyuncs.com"
    accessId = "your-access-id"
    accessKey = "your-access-key"
    project = "demo_project"
    topic = "${table_name}"
    timeout = 3000
    retryTimes = 3
  }
}
```

## 常见问题

### DataHub Sink 是否支持精确一次写入？

不支持。连接器按最大重试次数（`retryTimes`，默认 `3`）执行尽力而为的写入。超出重试预算后仍然失败的记录只会被记录日志然后丢弃——异常不会被重新抛出，任务会继续运行，引擎也不会收到通知。因此启用 checkpoint 并不能为丢失的记录提供至少一次重放。

### 多表写入是如何路由的？

当上游 source 输出多张表时，把 `topic` 设置成包含 `${table_name}` 占位符的值（例如 `topic = "${table_name}"`），每张输入表就会被写到同名 DataHub topic。该连接器不会自动创建目标 topic，请提前在 DataHub 项目中创建好，并保证其字段名与上游 SeaTunnel schema 一致。

### 为什么单表任务 `topic` 也是必填？

DataHub 写入是 schema 绑定的：sink 会按目标 topic 上声明的字段名序列化每行数据。如果 `topic` 缺失或为空，连接器就找不到写入目标，因此会在任务启动阶段校验，而不是根据 project 自动猜测。

## 变更日志

<ChangeLog />

