import ChangeLog from '../changelog/connector-http-gitlab.md';

# Gitlab

> Gitlab 源连接器

## 描述

Gitlab 源连接器用于读取 GitLab REST API 数据。它基于 HTTP 源连接器实现，并会自动把 `access_token` 作为 GitLab `PRIVATE-TOKEN` 请求头发送。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [ ] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义分片](../../introduction/concepts/connector-v2-features.md)

## 选项

| 参数名                      | 类型    | 必填 | 默认值 |
|-----------------------------|---------|------|--------|
| url                         | String  | 是   | -      |
| access_token                | String  | 是   | -      |
| method                      | String  | 否   | GET    |
| headers                     | Map     | 否   | -      |
| params                      | Map     | 否   | -      |
| body                        | String  | 否   | -      |
| format                      | String  | 否   | text   |
| schema                      | Config  | 否   | -      |
| schema.fields               | Config  | 否   | -      |
| json_field                  | Config  | 否   | -      |
| content_field               | String  | 否   | -      |
| pageing                     | Config  | 否   | -      |
| pageing.page_type           | String  | 否   | PageNumber |
| pageing.cursor_field        | String  | 否   | -      |
| pageing.cursor_response_field | String | 否  | -      |
| poll_interval_millis        | int     | 否   | -      |
| retry                       | int     | 否   | -      |
| retry_backoff_multiplier_ms | int     | 否   | 100    |
| retry_backoff_max_ms        | int     | 否   | 10000  |
| enable_multi_lines          | boolean | 否   | false  |
| keep_params_as_form         | boolean | 否   | false  |
| keep_page_param_as_http_param | boolean | 否 | false  |
| pageing.batch_size          | int     | 否   | 100    |
| pageing.start_page_number   | long    | 否   | 1      |
| pageing.total_page_size     | long    | 否   | 0      |
| pageing.use_placeholder_replacement | boolean | 否 | false  |
| connect_timeout_ms          | int     | 否   | 12000  |
| socket_timeout_ms           | int     | 否   | 60000  |
| json_filed_missed_return_null | boolean | 否 | false  |
| common-options              | config  | 否   | -      |

### url [String]

GitLab REST API 地址，例如 `https://gitlab.com/api/v4/projects`。

### access_token [String]

GitLab 个人访问令牌。连接器会把它写入 HTTP `PRIVATE-TOKEN` 请求头。

### method [String]

HTTP 请求方法。常见的 GitLab 读取场景使用 `GET`。

### headers [Map]

额外的 HTTP 请求头。注意：`access_token` 始终生效——连接器会用 `access_token` 生成的值无条件覆盖 `PRIVATE-TOKEN` 请求头，在这里配置 `PRIVATE-TOKEN` 不会生效。

### params [Map]

HTTP 查询参数，例如 `per_page`、`page`、`owned` 或其他 GitLab API 参数。

### body [String]

HTTP 请求体。只有目标 API 接口支持请求体时才需要配置。

### format [String]

响应数据格式，支持 `json` 和 `text`。如果希望输出带字段名的数据行，请使用 `json` 并配置 `schema`。

### schema [Config]

当 `format = "json"` 时，用于定义输出行结构。更多信息请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。

### json_field [Config]

把输出字段映射到 JSONPath 表达式。需要从嵌套 JSON 中取值时，可与 `schema` 一起使用。

### content_field [String]

用于先截取 JSON 片段的 JSONPath 表达式，例如 `$.items[*]`。

### pageing [Config]

继承自 HTTP 连接器选项规则的分页设置。**这些选项不会被本连接器应用**：`GitlabSource` 构建读取器时未传入分页上下文，因此无论如何配置 `pageing`，本连接器都只会读取单页数据，作业仍会正常结束。请不要依赖 `pageing`；读取更多数据需要等待连接器支持后再启用。

### pageing.page_type [String]

分页类型，支持 `PageNumber`（默认）和 `Cursor`。这些选项描述的是分页"应当如何配置"，但如上所述**不会被本连接器应用**，无论取值如何本连接器都只读取单页数据。

### pageing.cursor_field [String]

携带游标值的请求参数名称，与 `pageing.page_type = "Cursor"` 一起使用。

### pageing.cursor_response_field [String]

响应体中游标所在的 JSONPath，与 `pageing.page_type = "Cursor"` 一起使用。

### poll_interval_millis [int]

该选项继承自 HTTP 连接器，但 Gitlab 源连接器当前只支持批处理模式。

### retry [int]

HTTP 请求因 `IOException` 失败时的最大重试次数。

### retry_backoff_multiplier_ms [int]

重试退避时间乘数，单位毫秒。

### retry_backoff_max_ms [int]

最大重试退避时间，单位毫秒。

### enable_multi_lines [boolean]

是否启用多行模式，将响应体中按换行分隔的多个 JSON 对象视为独立记录。

### keep_params_as_form [boolean]

是否将请求参数作为表单参数发送，而不是 URL 查询参数。

### keep_page_param_as_http_param [boolean]

分页时是否将分页参数保留在 URL 中，而不是在请求体内替换。

### pageing.batch_size [int]

当总页数未知时，每次请求返回的记录数。

### pageing.start_page_number [long]

从哪一页开始读取。

### pageing.total_page_size [long]

要读取的总页数。`0` 表示按照 `pageing.batch_size` 一直读取，直到 API 不再返回新页。

### pageing.use_placeholder_replacement [boolean]

是否使用 `${field}` 占位符替换 headers、params 和 body 中的字段值，否则按键名替换。

### connect_timeout_ms [int]

HTTP 连接超时时间（毫秒），默认 12000ms。

### socket_timeout_ms [int]

HTTP 套接字超时时间（毫秒），默认 60000ms。

### json_filed_missed_return_null [boolean]

设置为 `true` 时，JSON 字段缺失会返回 `null`；否则字段缺失会报错。

### common options

源插件通用参数，请参考 [源通用选项](../common-options/source-common-options.md)。

## 使用提示

- `access_token` 是敏感信息，请避免在共享的任务文件中硬编码真实令牌。可使用 SeaTunnel 变量替换或部署平台的密钥管理机制。
- 连接器始终会根据 `access_token` 添加 `PRIVATE-TOKEN` 请求头，请把其他自定义请求头放在 `headers` 中。
- 需要按字段读取时，把 `format` 设置为 `json` 并配置 `schema`。
- 当 GitLab 把记录嵌套在数组中时，使用 `content_field` 抽取数组元素。
- 本连接器目前只读取单页数据：`pageing` 选项虽被选项规则接受，但读取器并不会应用它们（见 `pageing` 小节说明）。请不要配置 `params` 中的 `page` / `per_page` 来期望连接器自动翻页。
- Gitlab 源连接器当前只支持批处理模式，`poll_interval_millis` 不会启用流式行为。

## 任务示例

### 读取 GitLab 项目

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Gitlab {
    url = "https://gitlab.com/api/v4/projects"
    access_token = "glpat-xxxxxxxxxxxx"
    method = "GET"
    format = "json"
    schema = {
      fields {
        id = int
        description = string
        name = string
        name_with_namespace = string
        path = string
        http_url_to_repo = string
      }
    }
  }
}

sink {
  Console {
  }
}
```

### 读取 GitLab API 结果（单页）

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Gitlab {
    url = "https://gitlab.com/api/v4/projects"
    access_token = "glpat-xxxxxxxxxxxx"
    method = "GET"
    params = {
      per_page = "100"
      page = "1"
    }
    format = "json"
    schema = {
      fields {
        id = int
        name = string
        path = string
      }
    }
  }
}
```

### 过滤并通过 JSONPath 抽取字段

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Gitlab {
    url = "https://gitlab.com/api/v4/projects"
    access_token = "glpat-xxxxxxxxxxxx"
    method = "GET"
    params = {
      owned = "true"
      per_page = "50"
    }
    format = "json"
    content_field = "$.[*]"
    schema = {
      fields {
        id = int
        name = string
        visibility = string
      }
    }
  }
}
```

> 注意：配置了 `content_field` 时 `json_field` 会被忽略——读取器先应用 `content_field`，
> 再用 `schema` 解析选中的片段。请只配置 `content_field` 或 `json_field` 中的一个。上面的示例
> 保留 `content_field`，因为项目列表本身就是顶层数组。

## 变更日志

<ChangeLog />