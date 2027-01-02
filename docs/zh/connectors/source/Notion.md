import ChangeLog from '../changelog/connector-http-notion.md';

# Notion

> Notion 源连接器

## 描述

Notion 源连接器用于读取 Notion API 数据。它基于 HTTP 源连接器实现，并会根据配置自动添加 `Authorization: Bearer <password>` 和 `Notion-Version: <version>` 请求头。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [ ] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义分片](../../introduction/concepts/connector-v2-features.md)

## 源选项

| 参数名                      | 类型    | 必须 | 默认值    | 描述                                                                                          |
|-----------------------------|---------|----|--------|---------------------------------------------------------------------------------------------|
| url                         | String  | 是  | -      | Notion API 请求地址，例如 `https://api.notion.com/v1/users`。                                              |
| password                    | String  | 是  | -      | Notion 集成令牌，连接器会将其作为 `Authorization` Bearer token 发送。                                              |
| version                     | String  | 是  | -      | Notion API 版本号，例如 `2022-06-28`，连接器会将其作为 `Notion-Version` 请求头发送。                                       |
| method                      | String  | 否  | get    | HTTP 请求方法，支持 `GET` 和 `POST`。                                                                       |
| headers                     | Map     | 否  | -      | 额外的 HTTP 请求头。`Authorization` 和 `Notion-Version` 会由 `password` 和 `version` 自动添加。                      |
| params                      | Map     | 否  | -      | 请求附带的查询参数。                                                                                      |
| body                        | String  | 否  | -      | HTTP 请求体，通常与 `method = "POST"` 一起使用。                                                                |
| format                      | String  | 否  | text   | 响应格式，`json` 时需要配合 `schema`；`text` 时返回原始响应。                                                       |
| schema                      | Config  | 否  | -      | 输出数据结构，`format = "json"` 时必填。                                                                       |
| schema.fields               | Config  | 否  | -      | 字段名与 SeaTunnel 数据类型，用于解析 JSON 响应。                                                                |
| content_field               | String  | 否  | -      | 在 `schema` 解析之前先通过 JSONPath 抽取一段 JSON。                                                            |
| json_field                  | Config  | 否  | -      | 字段级 JSONPath 映射，与 `schema` 配合使用。                                                                |
| pageing                     | Config  | 否  | -      | HTTP 分页配置，继承自 HTTP 源连接器。当前 Notion 读取路径不会应用该配置：不会自动进行游标或页码分页，只读取响应的第一页数据；如需读取更多页（例如配合 `start_cursor` 参数），请在连接器外部自行处理。 |
| poll_interval_millis        | Int     | 否  | -      | 流模式下的请求间隔（毫秒）。批处理模式下连接器只读取一次即结束。                                                            |
| retry                       | Int     | 否  | -      | HTTP 请求返回 `IOException` 时的最大重试次数。                                                              |
| retry_backoff_multiplier_ms | Int     | 否  | 100    | HTTP 请求失败时的重试退避倍数（毫秒）。                                                                          |
| retry_backoff_max_ms        | Int     | 否  | 10000  | HTTP 请求失败时的最大重试退避时间（毫秒）。                                                                        |
| enable_multi_lines          | Boolean | 否  | false  | 是否启用多行模式，将响应体中按换行分隔的多个 JSON 对象视为独立记录。                                                            |
| keep_params_as_form         | Boolean | 否  | false  | 是否将请求参数作为表单参数发送，而不是 URL 查询参数。                                                                   |
| keep_page_param_as_http_param | Boolean | 否 | false | 分页时是否将分页参数保留在 URL 中，而不是在请求体内替换。该配置在当前 Notion 读取路径上不会生效（参见 `pageing`）。                  |
| pageing.batch_size          | Int     | 否  | 100    | 当总页数未知时，每次请求返回的记录数。需配置在 `pageing` 配置块内。该配置在当前 Notion 读取路径上不会生效。                                  |
| pageing.start_page_number   | Long    | 否  | 1      | 从哪一页开始读取。需配置在 `pageing` 配置块内。该配置在当前 Notion 读取路径上不会生效。                                                  |
| pageing.total_page_size     | Long    | 否  | 0      | 要读取的总页数。`0` 表示按照 `pageing.batch_size` 一直读取，直到 API 不再返回新页。需配置在 `pageing` 配置块内。该配置在当前 Notion 读取路径上不会生效。 |
| pageing.use_placeholder_replacement | Boolean | 否  | false  | 是否使用 `${field}` 占位符替换 headers、params 和 body 中的字段值，否则按键名替换。需配置在 `pageing` 配置块内。该配置在当前 Notion 读取路径上不会生效。                                            |
| connect_timeout_ms          | Int     | 否  | 12000  | HTTP 连接超时时间（毫秒），默认 12000ms。                                                                       |
| socket_timeout_ms           | Int     | 否  | 60000  | HTTP 套接字超时时间（毫秒），默认 60000ms。                                                                      |
| json_filed_missed_return_null | Boolean | 否 | false  | 配置的 JSON 字段缺失时是否返回 `null`，否则报错。                                                                  |
| common-options              | config  | 否  | -      | 源插件通用参数，详见 [源通用选项](../common-options/source-common-options.md)。                                       |

:::tip

`password` 是敏感的 Notion 集成令牌，请避免在共享的任务文件中硬编码真实令牌。可使用 SeaTunnel 变量替换或部署平台的密钥管理机制。

:::

## 使用提示

- 需要按字段读取时，把 `format` 设置为 `json` 并配置 `schema`。
- 当 Notion 把记录嵌套在数组中（例如 `results`）时，使用 `content_field` 抽取数组元素。
- 只有当不同字段位于不同 JSON 路径时，才需要使用 `json_field`。
- `password` 和 `version` 会覆盖 `Authorization` 和 `Notion-Version` 请求头，请把其他自定义请求头放在 `headers` 中。
- 当前 Notion 读取路径不会自动分页（包括游标分页）：即使响应中包含 `next_cursor`，也只读取第一页数据。如需读取更多页，请自行处理分页（例如按游标拆分多个任务），或改用会应用 `pageing` 配置的 HTTP 源连接器。
- 支持流处理模式：与基础 HTTP 源一致，连接器会按 `poll_interval_millis` 指定的间隔持续轮询配置的 URL。当前 Notion 读取路径仍不会分页，因此每次轮询只读取响应的第一页数据。

## 任务示例

### 读取 Users

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Notion {
    url = "https://api.notion.com/v1/users"
    password = "<notion-integration-token>"
    version = "2022-06-28"
    method = "GET"
    format = "json"
    content_field = "$.results.*"
    schema = {
      fields {
        object = string
        id = string
        type = string
        person = {
          email = string
        }
        name = string
        avatar_url = string
      }
    }
  }
}

sink {
  Console {
  }
}
```

### 搜索 Pages

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Notion {
    url = "https://api.notion.com/v1/search"
    password = "<notion-integration-token>"
    version = "2022-06-28"
    method = "POST"
    body = "{\"page_size\": 100, \"filter\": {\"value\": \"page\", \"property\": \"object\"}}"
    format = "json"
    content_field = "$.results[*]"
    schema = {
      fields {
        id = string
        object = string
        created_time = string
        last_edited_time = string
        archived = boolean
      }
    }
  }
}
```

该示例只会读取 search 接口返回的第一页数据。

### 通过 JSONPath 抽取字段

```hocon
source {
  Notion {
    url = "https://api.notion.com/v1/users"
    password = "<notion-integration-token>"
    version = "2022-06-28"
    method = "GET"
    format = "json"
    json_field = {
      id = "$.results[*].id"
      type = "$.results[*].type"
      name = "$.results[*].name"
    }
    schema = {
      fields {
        id = string
        type = string
        name = string
      }
    }
  }
}
```

## 变更日志

<ChangeLog />