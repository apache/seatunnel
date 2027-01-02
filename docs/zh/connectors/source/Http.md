import ChangeLog from '../changelog/connector-http.md';

# Http

> Http 源连接器

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [ ] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义分片](../../introduction/concepts/connector-v2-features.md)

## 描述

用于从 Http 读取数据。

## 支持的数据源信息

为了使用 Http 连接器，需要以下依赖项。
可以通过 install-plugin.sh 或从 Maven 中央仓库下载。

| 数据源 | 支持的版本 | 依赖 |
|--------|------------|------|
| Http   | 通用       | [下载](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-http) |

## 源选项

| 名称                          | 类型    | 是否必须 | 默认值      | 描述                                                                                                                                                                       |
|-------------------------------|---------|----------|-------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                           | String  | 是       | -           | Http 请求 URL。                                                                                                                                                                 |
| schema                        | Config  | 条件必填    | -           | Http 和 seatunnel 数据结构映射。当 `format` 为 `json` 时必填。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。                                                                                                                                                         |
| schema.fields                 | Config  | 否       | -           | 上游数据的 schema 字段                                                                                                                                                                |
| json_field                    | Config  | 否       | -           | 此参数帮助您配置 schema，因此此参数必须与 schema 一起使用。                                                                                         |
| pageing                       | Config  | 否       | -           | 此参数用于分页查询                                                                                                                                                         |
| pageing.page_field            | String  | 否       | page        | 此参数用于指定请求中的分页字段名。它可以在 headers、params 或 body 中使用占位符，例如 `${page}`。                             |
| pageing.use_placeholder_replacement | Boolean | 否 | false | 如果为 true，则使用占位符替换（${field}）用于 headers、parameters 和 body 值，否则使用基于键的替换。                                                  |
| pageing.total_page_size       | Long    | 否       | 0           | 用于控制总页数。`0` 表示总页数未知，连接器会在返回行数小于 `pageing.batch_size` 时停止。                                                                                                                       |
| pageing.batch_size            | Int     | 否       | 100         | 每个请求返回的批量大小，用于在总页数未知时判断是否继续。                                                            |
| pageing.start_page_number     | Long    | 否       | 1           | 指定同步开始的页码                                                                                                                         |
| pageing.page_type             | String  | 否       | PageNumber  | 此参数用于指定页面类型，如果未设置则为 PageNumber，仅支持 `PageNumber` 和 `Cursor`。                                  |
| pageing.cursor_field          | String  | 否       | -           | 此参数用于指定请求参数中的游标字段名称。                                                                                       |
| pageing.cursor_response_field | String  | 否       | -           | 此参数指定从中检索游标的响应字段。                                                                                            |
| content_field                  | String  | 否       | -           | 此参数可以获取一些 json 数据。如果您只需要 'book' 部分的数据，配置 `content_field = "$.store.book.*"`。                                              |
| format                        | String  | 否       | text        | 上游数据的格式，支持 `json` `text` `binary`，默认为 `text`。当设置为 `binary` 时，响应体作为原始字节处理，用于下载文件（PDF、图片、ZIP 等）。                                     |
| binary_chunk_size             | Long    | 否       | 10485760    | 当 `format = binary` 时的分片大小（字节）。大文件会被拆分为多行。默认 10MB。仅在 BATCH 模式下生效。 必须在 `1` 到 `2147483647` 之间，无效值会在初始化时被拒绝。请根据 Worker 堆内存选择大小。 |
| method                        | String  | 否       | get         | Http 请求方法，仅支持 GET、POST 方法。                                                                                                                              |
| headers                       | Map     | 否       | -           | Http 头信息。                                                                                                                                                                     |
| params                        | Map     | 否       | -           | Http 参数。                                                                                                                                                                      |
| body                          | String  | 否       | -           | Http 请求体，程序将自动添加 http header application/json，body 是 jsonbody。                                                                                       |
| poll_interval_millis          | Int     | 否       | -           | 流模式下请求 http api 的间隔（毫秒）。                                                                                                                                 |
| retry                         | Int     | 否       | -           | 如果请求 http 返回 `IOException` 的最大重试次数。                                                                                                                      |
| retry_backoff_multiplier_ms   | Int     | 否       | 100         | 请求 http 失败时的重试退避时间（毫秒）乘数。                                                                                                                |
| retry_backoff_max_ms          | Int     | 否       | 10000       | 请求 http 失败时的最大重试退避时间（毫秒）                                                                                                                    |
| enable_multi_lines            | Boolean | 否       | false       |                                                                                                                                                                                   |
| connect_timeout_ms            | Int     | 否       | 12000       | 连接超时设置，默认 12 秒。                                                                                                                                          |
| socket_timeout_ms             | Int     | 否       | 60000       | Socket 超时设置，默认 60 秒。                                                                                                                                              |
| common-options                |         | 否       | -           | 源插件通用参数，请参考 [Source Common Options](../common-options/source-common-options.md) 获取详细信息                                                                 |
| keep_params_as_form           | Boolean | 否       | false       | 是否按照表单提交参数，用于兼容旧行为。当为 true 时，params 参数的值通过表单提交。 |
| keep_page_param_as_http_param | Boolean | 否       | false       | 是否将分页参数设置为 params。用于兼容旧行为。                                                                                          |
| json_filed_missed_return_null | Boolean | 否      | false        | 当 JSON 字段缺失时，设置为 true 并返回 null，否则返回错误。当某一路径匹配的元素少于其他路径时，较短的列在行尾以 null 补齐（按索引对齐，不重复填充）。|

## 参数说明

- `pageing` 是连接器现有参数名，作业配置中需要保持这个拼写。
- `format = json` 通常需要配置 `schema`。当字段来自嵌套 JSON 路径时，可以配合 `json_field` 使用；如果想直接抽取某个 JSON 数组或对象片段，可以使用 `content_field`。
- `format = binary` 会输出固定字段 `(data: bytes, relativePath: string, partIndex: long)`，只支持批模式，且不能和 `pageing` 一起使用。

## 如何创建 Http 数据同步作业

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Http {
    plugin_output = "http"
    url = "http://mockserver:1080/example/http"
    method = "GET"
    format = "json"
    schema = {
      fields {
        c_map = "map<string, string>"
        c_array = "array<int>"
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_bytes = bytes
        c_date = date
        c_decimal = "decimal(38, 18)"
        c_timestamp = timestamp
        c_row = {
          C_MAP = "map<string, string>"
          C_ARRAY = "array<int>"
          C_STRING = string
          C_BOOLEAN = boolean
          C_TINYINT = tinyint
          C_SMALLINT = smallint
          C_INT = int
          C_BIGINT = bigint
          C_FLOAT = float
          C_DOUBLE = double
          C_BYTES = bytes
          C_DATE = date
          C_DECIMAL = "decimal(38, 18)"
          C_TIMESTAMP = timestamp
        }
      }
    }
  }
}

# 控制台打印读取的 Http 数据
sink {
  Console {
    parallelism = 1
  }
}
```

## 参数解释

### format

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

当您指定 format 为 `binary` 时，HTTP 响应体作为原始字节处理，用于下载文件（PDF、图片、ZIP 等）。输出 schema 固定为 `(data: bytes, relativePath: string, partIndex: long)`。大文件会根据 `binary_chunk_size` 自动拆分为多行。仅支持 BATCH 模式，且不支持分页（`pageing`）。

示例：通过 HTTP 下载文件并写入 LocalFileSink：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Http {
    url = "http://example.com/files/report.pdf"
    method = "GET"
    format = "binary"
    binary_chunk_size = 10485760  # 每个分片 10MB
    schema = {
      fields {
        data = bytes
        relativePath = string
        partIndex = long
      }
    }
  }
}

sink {
  LocalFile {
    path = "/tmp/download"
    file_format_type = "binary"
  }
}
```

### keep_params_as_form

对于 `format = binary` 的 `POST` 请求，`keep_params_as_form = false` 会将 `params` 放入 URL 查询参数，无论是否设置 `body`。已有查询参数会保留，`body` 按原内容发送。如果接口需要表单字段，请设置 `keep_params_as_form = true`。
为了兼容旧版本的 http。
当设置为 true 时，`<params>` 和 `<pageing>` 将以表单形式提交。
当设置为 false 时，`<params>` 将添加到 url 路径中，而 `<pageing>` 不会添加到 body 或表单中。它将替换 params 和 body 中的占位符。

### keep_page_param_as_http_param
是否将分页参数设置为 params。
当设置为 true 时，`<pageing>` 设置为 `<params>`。
当设置为 false 时，当页面字段存在于 `<body>` 或 `<params>` 中时，替换值。

当设置为 false 时，配置示例：
```hocon
body="""{"id":1,"page":"${page}"}"""
```

```hocon
params={
 page: "${page}"
}
```

### params
默认情况下，参数将添加到 url 路径中。
如果您需要保持旧版本行为，请检查 keep_params_as_form。


### 表单 Content-Type 参数

`keep_params_as_form = false` 时，params 保留在 URL 中。
对于文本/JSON 响应，不带参数的 `application/x-www-form-urlencoded` 请求头会将对象请求体编码为表单字段；
文本模式仍支持原有的不带花括号的 HOCON 请求体。带参数的请求头（例如
`application/x-www-form-urlencoded; charset=UTF-8`）会原样发送配置的请求体，
包括 `{"data":{"type":1},"tags":[1,2]}`、`{}` 和已编码的文本，避免把原有作业的
嵌套键展开或改变数组文本。

对于二进制响应，`keep_params_as_form = false` 时，无论表单请求头是否带参数，
配置的请求体均原样发送；未配置请求体时保持为空。

`keep_params_as_form = true` 时，params 合并到表单并覆盖请求体中的同名键。
请求头名称和表单媒体类型不区分大小写；表单编码使用声明的字符集，默认为 UTF-8。
这些规则适用于文本和二进制响应。JSON 及其他非表单请求体保持不变。

### body
HTTP body 用于在请求或响应中携带实际数据，包括 JSON、表单提交。

参考格式如下：
```hocon
body="""{"id":1,"name":"seatunnel"}"""
```

对于表单提交，请按如下设置 content-type。
```hocon
headers {
    Content-Type = "application/x-www-form-urlencoded"
}
```

### 分页与最终请求形态排查

下面几条规则最容易混淆，建议先按“最终发出的 HTTP 请求长什么样”来理解：

1. `GET` 请求：`params` 一定会被拼到 URL 查询串里。
2. `POST` 且 `keep_params_as_form = false`：
   - `params` 仍然会拼到 URL 查询串里
   - 在默认的非 form 分支上，`body` 会作为 JSON body 发送
   - 如果没有配置 `body`，并且请求仍然走这个默认非 form 分支，运行时会发送一个空 JSON 对象 `{}` 作为请求体
   - 如果你显式把 `Content-Type` 设为 `application/x-www-form-urlencoded`，运行时会改走 form-body 分支，而不是默认 JSON 分支
3. `POST` 且 `keep_params_as_form = true`：
   - `params` 会并入表单 body
   - 如果未显式设置 `Content-Type`，SeaTunnel 会自动补 `application/x-www-form-urlencoded`
   - 如果 `body` 与 `params` 出现同名键，`params` 的值会覆盖 `body` 中同名键
4. `keep_page_param_as_http_param = true`：分页字段会直接写入 `params`
5. `keep_page_param_as_http_param = false`：SeaTunnel 只会更新 headers、params、body 里已经存在的同名键或占位符，不会凭空新增分页字段
6. `pageing.use_placeholder_replacement = true`：支持 `${page}`、`${cursor}` 占位符，也支持 `"10${page}" -> "105"` 这种带前后缀的替换；为 `false` 时只做按 key 的整值替换

示例 1：GET 分页，页码写入查询参数

```hocon
source {
  Http {
    url = "https://api.example.com/orders"
    method = "GET"
    params = {
      page = "${page}"
      size = "100"
    }
    pageing = {
      page_field = "page"
      page_type = "PageNumber"
      start_page_number = 3
      use_placeholder_replacement = true
    }
  }
}
```

当页码推进到 `3` 时，最终请求为：

```text
GET https://api.example.com/orders?page=3&size=100
```

示例 2：POST JSON（默认非 form 分支），请求参数进 URL，分页字段留在 body

```hocon
source {
  Http {
    url = "https://api.example.com/orders/search"
    method = "POST"
    keep_params_as_form = false
    params = {
      tenant = "acme"
    }
    body = """{"page":"${page}","pageSize":100}"""
    pageing = {
      page_field = "page"
      page_type = "PageNumber"
      start_page_number = 3
      use_placeholder_replacement = true
    }
  }
}
```

当页码推进到 `3` 时，最终请求为：

```text
POST https://api.example.com/orders/search?tenant=acme
Content-Type: application/json
Body: {"page":"3","pageSize":100}
```

示例 3：POST 表单，请求参数和分页字段都写入表单 body

```hocon
source {
  Http {
    url = "https://api.example.com/orders/search"
    method = "POST"
    keep_params_as_form = true
    keep_page_param_as_http_param = true
    params = {
      size = "100"
    }
    pageing = {
      page_field = "page"
      page_type = "PageNumber"
      start_page_number = 3
    }
  }
}
```

当页码推进到 `3` 时，最终请求为：

```text
POST https://api.example.com/orders/search
Content-Type: application/x-www-form-urlencoded
Body: size=100&page=3
```

### content_field

此参数可以获取一些 json 数据。如果您只需要 'book' 部分的数据，配置 `content_field = "$.store.book.*"`。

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
  url = "http://mockserver:1080/contentjson/mock"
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

### json_field

此参数帮助您配置 schema，因此此参数必须与 schema 一起使用。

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
    url = "http://mockserver:1080/jsonpath/mock"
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

### pageing

成功响应的响应体为空（包括 HTTP 204）时不会输出数据行，但仍会更新分页状态。`total_page_size` 为正数时，`PageNumber` 分页会继续读取中间空页之后的页面，并在配置的最后一页停止。总页数未知（`total_page_size = 0`）时，空响应会结束分页。在 `Cursor` 模式下，空响应不包含下一页游标，因此会结束分页。

当前支持的分页类型是 `PageNumber` 和 `Cursor`。
如果您需要使用分页，您需要配置 `pageing`。默认分页类型是 `PageNumber`。


#### 多行响应分页

`enable_multi_lines = true` 且页码分页未指定 `pageing.total_page_size` 时，
会将整个 HTTP 响应实际输出的记录总数与 `pageing.batch_size` 比较，
统计发生在 `content_field` 或 `json_field` 提取之后。分页响应中的空白分隔行会被忽略。
满页继续读取，短页或空页结束；显式总页数仍决定结束位置，包括短页或空页。
游标分页使用响应最后一个非空白行中的游标，并在完整响应处理后与请求使用的游标比较一次。
同一响应内重复出现相同游标不会提前终止；最终游标缺失、为空或与请求游标相同时结束。
非多行响应的非空响应体仍使用原有的 JSON 大小计算方式。
空响应体的分页处理也适用于 `enable_multi_lines = false`。


#### 1. PageNumber

在 `PageNumber` 分页中，省略 `page_field` 时使用 `page`。请在 `params`、`headers` 或 `body` 中配置该字段，或设置 `keep_page_param_as_http_param = true` 将其自动加入 `params`。显式设置 `page_field` 会覆盖该默认值。`Cursor` 分页默认不会添加页码字段。

使用 `PageNumber` 分页时，您可以在 HTTP 请求的不同部分包含页面参数：

- **在 URL 参数中**：将页面参数添加到 `params` 部分
- **在请求体中**：在 `body` JSON 中包含页面参数
- **在头信息中**：将页面参数添加到 `headers` 部分

您可以使用占位符如 `${page}` 与 `use_placeholder_replacement = true` 来动态更新这些值。占位符可以以各种格式使用：

- 作为独立值：`"${page}"`
- 带前缀/后缀：`"10${page}"` 或 `"page-${page}"`
- 作为不带引号的数字：`${page}`（在 JSON 体中）
- 在嵌套 JSON 结构中：`{"pagination":{"page":${page}}}`

##### 示例 1：在 body 和 params 中使用页面参数

```hocon
source {
    Http {
      url = "http://localhost:8080/mock/queryData"
      method = "POST"
      format = "json"
      body="""{"id":1,"page":"${page}"}"""
      content_field = "$.data.*"
      params={
       page: "${page}"
      }
      pageing={
       #你可以不设置此参数，默认值是 PageNumber
       page_type="PageNumber"
       total_page_size=20
       page_field=page
       use_placeholder_replacement=true
       #当不知道 total_page_size 时使用 batch_size，如果读取大小<batch_size 则完成，否则继续
       #batch_size=10
      }
      schema = {
        fields {
          name = string
          age = string
        }
      }
    }
}
```

##### 示例 2：在 headers 中使用页面参数

```hocon
source {
    Http {
      url = "http://localhost:8080/mock/queryData"
      method = "GET"
      format = "json"
      headers={
        Page-Number = "${pageNo}"
        Authorization = "Bearer token-123"
      }
      pageing={
        page_field = pageNo
        start_page_number = 1
        batch_size = 10
        use_placeholder_replacement = true
      }
      schema = {
        fields {
          name = string
          age = string
        }
      }
    }
}
```

##### 示例 3：使用基于键的替换（不使用占位符）

```hocon
source {
    Http {
      url = "http://localhost:8080/mock/queryData"
      method = "GET"
      format = "json"
      params={
        page = "1"
      }
      pageing={
        page_field = page
        start_page_number = 1
        batch_size = 10
        use_placeholder_replacement = false
      }
      schema = {
        fields {
          name = string
          age = string
        }
      }
    }
}
```

##### 示例 4：在 headers 中使用带前缀的页码

```hocon
source {
    Http {
      url = "http://localhost:8080/mock/queryData"
      method = "GET"
      format = "json"
      headers = {
        Page-Number = "10${page}"  # 当 page=5 时将变为 "105"
        Authorization = "Bearer token-123"
      }
      pageing = {
        page_field = page
        start_page_number = 5
        batch_size = 10
        use_placeholder_replacement = true
      }
      schema = {
        fields {
          name = string
          age = string
        }
      }
    }
}
```

##### 示例 5：在 body 中使用不带引号的页码

```hocon
source {
    Http {
      url = "http://localhost:8080/mock/queryData"
      method = "POST"
      format = "json"
      body = """{"a":${page},"limit":10}"""  # 不带引号的数字
      pageing = {
        page_field = page
        start_page_number = 1
        batch_size = 10
        use_placeholder_replacement = true
      }
      schema = {
        fields {
          name = string
          age = string
        }
      }
    }
}
```

##### 示例 6：使用带页面参数的嵌套 JSON 结构

```hocon
source {
    Http {
      url = "http://localhost:8080/mock/queryData"
      method = "POST"
      format = "json"
      body = """{"pagination":{"page":${page},"size":10},"filters":{"active":true}}"""  # 嵌套结构
      pageing = {
        page_field = page
        start_page_number = 1
        total_page_size = 20
        use_placeholder_replacement = true
      }
      schema = {
        fields {
          name = string
          age = string
        }
      }
    }
}
```

#### 2. Cursor
`pageing.page_type` 参数必须设置为 `Cursor`。
`cursor_field` 是请求参数中游标的字段名称。
`cursor_response_field` 是响应数据中分页令牌字段的名称，我们应该将其添加到请求的分页字段中。
```hocon

source {
    Http {
      plugin_output = "http"
      url = "http://localhost:8080/mock/cursor_data"
      method = "GET"
      format = "json"
      content_field = "$.data.*"
      keep_page_param_as_http_param = true
      pageing ={
        page_type="Cursor"
        cursor_field ="cursor"
        cursor_response_field="$.paging.cursors.next"
      }
    schema = {
      fields {
        content=string
        id=int
        name=string
      }
    }
  }
}

```

> 注意：配置了 `content_field` 时 `json_field` 会被忽略——读取器先应用 `content_field`，
> 再用 `schema` 解析选中的片段。请只配置其中之一：`content_field`（从选中的片段中解析字段）
> 或 `json_field`（每个字段单独指定 JSONPath），不要同时配置。

## 流处理模式

在 `STREAMING` 任务中，连接器会以固定间隔轮询配置的 URL，使 Source 表现为持续运行的拉取任务。
`poll_interval_millis` 控制两次请求之间的间隔；`retry`、`retry_backoff_multiplier_ms`、`retry_backoff_max_ms`
共同决定遇到 `IOException` 时的重试行为。

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 60000
}

source {
  Http {
    url = "https://api.example.com/events"
    method = "GET"
    format = "json"
    poll_interval_millis = 5000
    retry = 3
    retry_backoff_multiplier_ms = 200
    retry_backoff_max_ms = 5000
    schema = {
      fields {
        id = string
        type = string
        timestamp = string
      }
    }
  }
}

sink {
  Console {}
}
```

## 常见问题

### 如何通过 HTTP 下载二进制文件（PDF、图片、ZIP）？

将 `format` 设置为 `binary`。响应体会按 `binary_chunk_size` 字节（默认 10 MiB）切分，并以
`(data: bytes, relativePath: string, partIndex: long)` 三列的形式输出。在 BATCH 模式下配合 `LocalFile`
接收端即可写入磁盘。

### 如何让分页字段作为 URL 参数传递？

将 `keep_page_param_as_http_param` 设置为 `true`，连接器会把分页字段写入 `params`，作为查询串参数出现在每次
请求中。设置为 `false` 时，连接器只会更新 `headers`、`params`、`body` 中已存在的键或 `${page}` 占位符。

### `use_placeholder_replacement` 的实际作用是什么？

为 `true` 时，连接器会在 headers、params 和 body 中识别 `${page}` 和 `${cursor}` 占位符并替换为真实值，
也支持带前缀/后缀的形式（如 `"10${page}"` 在 `page=5` 时变为 `"105"`）。为 `false` 时，仅按键名替换：
分页字段必须已经作为键存在于目标 map 中。

### 为什么 `method = POST` 且没有设置 `body` 时请求体看起来是空的？

`keep_params_as_form = false` 时默认走非表单分支，会将 `body` 序列化为 JSON。当未配置 `body` 时，连接器仍
会发送 JSON 对象 `{}` 作为请求体，因此 HTTP 服务端能收到合法的 JSON 负载。如需切换到表单分支，可将
`keep_params_as_form` 设为 `true`（并按需设置 `Content-Type: application/x-www-form-urlencoded`）。

### 如何限制重试并放慢重连节奏？

`retry` 用于设置 `IOException` 时的最大重试次数；`retry_backoff_multiplier_ms`（默认 `100`）是退避基准
（毫秒）；`retry_backoff_max_ms`（默认 `10000`）用于限制最大退避，避免误配置导致任务长时间等待。

## 变更日志

<ChangeLog />
