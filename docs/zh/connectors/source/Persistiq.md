import ChangeLog from '../changelog/connector-http-persistiq.md';

# Persistiq

> Persistiq 源连接器

## 描述

用于从 Persistiq 读取数据。

## 关键特性

- [x] [批](../../introduction/concepts/connector-v2-features.md)
- [ ] [流](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [模式投影](../../introduction/concepts/connector-v2-features.md)
- [ ] [并行性](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义split](../../introduction/concepts/connector-v2-features.md)

## 选项

| 参数名                         | 类型      | 必须 | 默认值   | 描述                                                                                          |
|-----------------------------|---------|----|-------|---------------------------------------------------------------------------------------------|
| url                         | String  | 是  | -     | HTTP 请求 URL                                                                                 |
| password                    | String  | 是  | -     | API 密钥用于登录                                                                                  |
| method                      | String  | 否  | get   | HTTP 请求方法，仅支持 GET、POST 方法                                                                   |
| schema                      | Config  | 否  | -     | HTTP 和 SeaTunnel 数据结构映射。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。 |
| schema.fields               | Config  | 否  | -     | 上游数据的模式字段                                                                                   |
| format                      | enum    | 否  | text  | 上游数据的格式，现在仅支持 `json` `text`，默认 `text`。                                                      |
| params                      | Map     | 否  | -     | HTTP 参数                                                                                     |
| body                        | String  | 否  | -     | HTTP 请求体                                                                                    |
| json_field                  | Config  | 否  | -     | JSON 字段配置                                                                                   |
| content_field               | String  | 否  | -     | 内容 JSON 配置                                                                                  |
| poll_interval_millis        | int     | 否  | -     | 流模式下请求 HTTP API 的间隔（毫秒）                                                                     |
| retry                       | int     | 否  | -     | 如果 HTTP 请求返回 `IOException` 的最大重试次数                                                          |
| retry_backoff_multiplier_ms | int     | 否  | 100   | HTTP 请求失败时的重试退避倍数（毫秒）                                                                       |
| retry_backoff_max_ms        | int     | 否  | 10000 | HTTP 请求失败时的最大重试退避时间（毫秒）                                                                     |
| enable_multi_lines          | boolean | 否  | false | 是否启用多行模式                                                                                    |
| common-options              | config  | 否  | -     | 源插件通用参数                                                                                     |

### url [String]

HTTP 请求 URL

### password [String]

API 密钥用于登录，您可以在 Persistiq 网站获取

### method [String]

HTTP 请求方法，仅支持 GET、POST 方法

### params [Map]

HTTP 参数

### body [String]

HTTP 请求体

### poll_interval_millis [int]

流模式下请求 HTTP API 的间隔（毫秒）

### retry [int]

如果 HTTP 请求返回 `IOException` 的最大重试次数

### retry_backoff_multiplier_ms [int]

HTTP 请求失败时的重试退避倍数（毫秒）

### retry_backoff_max_ms [int]

HTTP 请求失败时的最大重试退避时间（毫秒）

### format [String]

上游数据的格式，现在仅支持 `json` `text`，默认 `text`。

当您指定 format 为 `json` 时，您还应该指定 schema 选项，例如：

上游数据如下：

```json
{
  "code": 200,
  "data": "get success",
  "success": true
}
```

您应该指定 schema 如下：

```hocon

schema {
    fields {
        code = int
        data = string
        success = boolean
    }
}

```

连接器将生成如下数据：

| code |    data     | success |
|------|-------------|---------|
| 200  | get success | true    |

当您指定 format 为 `text` 时，连接器不会对上游数据做任何处理，例如：

上游数据如下：

```json
{
  "code": 200,
  "data": "get success",
  "success": true
}
```

连接器将生成如下数据：

|                         content                          |
|----------------------------------------------------------|
| {"code":  200, "data":  "get success", "success":  true} |

### schema [Config]

#### fields [Config]

上游数据的模式字段。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。

### content_field [String]

此参数可以获取一些 JSON 数据。如果只需要 `book` 部分的数据，请配置 `content_field = "$.store.book.*"`。

如果您的返回数据看起来像这样。

```json
{
  "store": {
    "book": [
      {
        "category": "reference",
        "author": "Nigel Rees",
        "title": "Sayings of the Century",
        "price": 8.95
      },
      {
        "category": "fiction",
        "author": "Evelyn Waugh",
        "title": "Sword of Honour",
        "price": 12.99
      }
    ],
    "bicycle": {
      "color": "red",
      "price": 19.95
    }
  },
  "expensive": 10
}
```

您可以配置 `content_field = "$.store.book.*"` 并且返回的结果看起来像这样：

```json
[
  {
    "category": "reference",
    "author": "Nigel Rees",
    "title": "Sayings of the Century",
    "price": 8.95
  },
  {
    "category": "fiction",
    "author": "Evelyn Waugh",
    "title": "Sword of Honour",
    "price": 12.99
  }
]
```

然后您可以使用更简单的 schema 获取所需的结果，如

```hocon
Http {
  url = "http://example.com/xyz"
  method = "GET"
  format = "json"
  content_field = "$.store.book.*"
  schema = {
    fields {
      category = string
      author = string
      title = string
      price = string
    }
  }
}
```

这里是一个示例：

- 测试数据可以在此链接找到 [mockserver-config.json](../../../../seatunnel-e2e/seatunnel-connector-v2-e2e/connector-http-e2e/src/test/resources/mockserver-config.json)
- 任务配置请参考此链接 [http_contentjson_to_assert.conf](../../../../seatunnel-e2e/seatunnel-connector-v2-e2e/connector-http-e2e/src/test/resources/http_contentjson_to_assert.conf)。

### json_field [Config]

此参数帮助您配置模式，因此此参数必须与 schema 一起使用。

如果您的数据看起来像这样：

```json
{
  "store": {
    "book": [
      {
        "category": "reference",
        "author": "Nigel Rees",
        "title": "Sayings of the Century",
        "price": 8.95
      },
      {
        "category": "fiction",
        "author": "Evelyn Waugh",
        "title": "Sword of Honour",
        "price": 12.99
      }
    ],
    "bicycle": {
      "color": "red",
      "price": 19.95
    }
  },
  "expensive": 10
}
```

您可以通过如下配置任务来获取 'book' 的内容：

```hocon
source {
  Http {
    url = "http://example.com/xyz"
    method = "GET"
    format = "json"
    json_field = {
      category = "$.store.book[*].category"
      author = "$.store.book[*].author"
      title = "$.store.book[*].title"
      price = "$.store.book[*].price"
    }
    schema = {
      fields {
        category = string
        author = string
        title = string
        price = string
      }
    }
  }
}
```

- 测试数据可以在此链接找到 [mockserver-config.json](../../../../seatunnel-e2e/seatunnel-connector-v2-e2e/connector-http-e2e/src/test/resources/mockserver-config.json)
- 任务配置请参考此链接 [http_jsonpath_to_assert.conf](../../../../seatunnel-e2e/seatunnel-connector-v2-e2e/connector-http-e2e/src/test/resources/http_jsonpath_to_assert.conf)。

### 通用选项

源插件通用参数，请参考 [源通用选项](../common-options/source-common-options.md) 详见。

## 示例

```hocon
source {
  Persistiq{
    url = "https://api.persistiq.com/v1/users"
    password = "Your password"
    content_field = "$.users.*"
    schema = {
        fields {
          id = string
          name = string
          email = string
          activated = boolean
          default_mailbox_id = string
          salesforce_id = string
        }
    }
  }
}
```

## 开箱即用作业示例

下面的作业完整可跑：读取 Persistiq API 的 `/v1/users` 接口，并把每个用户打印到 SeaTunnel 日志。

1. 将连接器加入 `${SEATUNNEL_HOME}/config/plugin_config` 并安装：

```plugin_config
--seatunnel-connectors--
connector-fake
connector-http-persistiq
--end--
```

```bash
sh bin/install-plugin.sh
```

2. 把下面的作业保存为 `${SEATUNNEL_HOME}/config/persistiq-to-console.conf`：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Persistiq {
    url = "https://api.persistiq.com/v1/users"
    password = "Your password"
    content_field = "$.users.*"
    schema = {
      fields {
        id = string
        name = string
        email = string
      }
    }
  }
}

sink {
  Console {}
}
```

3. 运行作业：

```bash
sh bin/seatunnel.sh --config config/persistiq-to-console.conf -m local
```

4. 查看结果：作业结束后日志中会出现 `Job Statistic Information`，其上方会逐行打印相关数据。

## 变更日志

<ChangeLog />

