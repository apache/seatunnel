import ChangeLog from '../changelog/connector-http.md';

# Http

> Http source connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key Features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [x] [stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [ ] [column projection](../../introduction/concepts/connector-v2-features.md)
- [ ] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [ ] [support user-defined split](../../introduction/concepts/connector-v2-features.md)

## Description

Used to read data from Http.

Supported DataSource Info
-------------------------

In order to use the Http connector, the following dependencies are required.
They can be downloaded via install-plugin.sh or from the Maven central repository.

| Datasource | Supported Versions | Dependency                                                                         |
|------------|--------------------|------------------------------------------------------------------------------------|
| Http       | universal          | [Download](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-http) |

## Source Options

| Name                          |  Type   | Required | Default     | Description                                                                                                                                                                   |
|-------------------------------|---------|----------|-------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                           | String  | Yes      | -           | Http request url.                                                                                                                                                             |
| schema                        | Config  | Conditional | -           | Http and seatunnel data structure mapping. Required when `format` is `json`. For more details, please refer to [Schema Feature](../../introduction/concepts/schema-feature.md).                                                                                                                                     |
| schema.fields                 | Config  | No       | -           | The schema fields of upstream data                                                                                                                                            |
| json_field                    | Config  | No       | -           | This parameter helps you configure the schema,so this parameter must be used with schema.                                                                                     |
| pageing                       | Config  | No       | -           | This parameter is used for paging queries                                                                                                                                     |
| pageing.page_field            | String  | No       | page        | This parameter is used to specify the page field name in the request. It can be used in headers, params, or body with placeholders like `${page}`.                        |
| pageing.use_placeholder_replacement | Boolean | No | false | If true, use placeholder replacement (${field}) for headers, parameters and body values, otherwise use key-based replacement.                                                 |
| pageing.total_page_size       | Long    | No       | 0           | This parameter is used to control the total number of pages. `0` means the connector continues until the returned row count is less than `pageing.batch_size`.                                                                                                                   |
| pageing.batch_size            | Int     | No       | 100         | The batch size returned per request is used to determine whether to continue when the total number of pages is unknown.                                                        |
| pageing.start_page_number     | Long    | No       | 1           | Specify the page number from which synchronization starts                                                                                                                     |
| pageing.page_type             | String  | No       | PageNumber  | this parameter is used to specify the page type ,or PageNumber if not set, only support `PageNumber` and `Cursor`.                                  |
| pageing.cursor_field          | String  | No       | -           | this parameter is used to specify the Cursor field name in the request parameter.                                                                                       |
| pageing.cursor_response_field | String  | No       | -           | This parameter specifies the field in the response from which the cursor is retrieved.                                                                                        |
| content_field                  | String  | No       | -           | This parameter can get some json data.If you only need the data in the 'book' section, configure `content_field = "$.store.book.*"`.                                          |
| format                        | String  | No       | text        | The format of upstream data, supports `json` `text` `binary`, default `text`. When set to `binary`, the response body is treated as raw bytes for downloading files (PDF, images, ZIP, etc.). |
| binary_chunk_size             | Long    | No       | 10485760    | Chunk size in bytes when `format = binary`. Large files are split into multiple rows. Default 10MB. Only effective in BATCH mode. Must be between `1` and `2147483647`; invalid values fail during initialization. Choose a size that fits the worker heap. |
| method                        | String  | No       | get         | Http request method, only supports GET, POST method.                                                                                                                          |
| headers                       | Map     | No       | -           | Http headers.                                                                                                                                                                 |
| params                        | Map     | No       | -           | Http params.                                                                                                                                                                  |
| body                          | String  | No       | -           | Http body,the program will automatically add http header application/json,body is jsonbody.                                                                                   |
| poll_interval_millis          | Int     | No       | -           | Request http api interval(millis) in stream mode.                                                                                                                             |
| retry                         | Int     | No       | -           | The max retry times if request http return to `IOException`.                                                                                                                  |
| retry_backoff_multiplier_ms   | Int     | No       | 100         | The retry-backoff times(millis) multiplier if request http failed.                                                                                                            |
| retry_backoff_max_ms          | Int     | No       | 10000       | The maximum retry-backoff times(millis) if request http failed                                                                                                                |
| enable_multi_lines            | Boolean | No       | false       |                                                                                                                                                                               |
| connect_timeout_ms            | Int     | No       | 12000       | Connection timeout setting, default 12s.                                                                                                                                      |
| socket_timeout_ms             | Int     | No       | 60000       | Socket timeout setting, default 60s.                                                                                                                                          |
| common-options                |         | No       | -           | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details                                                             |
| keep_params_as_form           |    Boolean  | No       | false       | Whether the params are submitted according to the form, used for compatibility with legacy behaviors. When true, the value of the params parameter is submitted through the form. |
| keep_page_param_as_http_param |    Boolean  | No       | false       | Whether to set the paging parameters to params. For compatibility with legacy behaviors.|
| json_filed_missed_return_null         |    Boolean     | No       | false       | When the json field is missing, set true return null else error. When one path matches fewer elements than another, the shorter column is padded with null at the end of the rows (index-aligned, not repeated).|

## Option Notes

- `pageing` is intentionally spelled this way in the connector option name. Keep this spelling in job configs.
- `format = json` normally needs `schema`. `json_field` is used with `schema` when fields are extracted from nested JSON paths. `content_field` can extract a JSON array or object fragment directly.
- `format = binary` outputs fixed fields `(data: bytes, relativePath: string, partIndex: long)`, only works in batch mode, and cannot be used with `pageing`.


## How to Create a Http Data Synchronization Jobs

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

# Console printing of the read Http data
sink {
  Console {
    parallelism = 1
  }
}
```

## Parameter Interpretation

### format

when you assign format is `json`, you should also assign schema option, for example:

upstream data is the following:

```json
{
  "code": 200,
  "data": "get success",
  "success": true
}
```

you should assign schema as the following:

```hocon

schema {
  fields {
    code = int
    data = string
    success = boolean
  }
}

```

connector will generate data as the following:

| code |    data     | success |
|------|-------------|---------|
| 200  | get success | true    |

when you assign format is `text`, connector will do nothing for upstream data, for example:

upstream data is the following:

```json
{
  "code": 200,
  "data": "get success",
  "success": true
}
```

connector will generate data as the following:

|                         content                          |
|----------------------------------------------------------|
| {"code":  200, "data":  "get success", "success":  true} |

when you assign format is `binary`, the HTTP response body is treated as raw bytes for downloading files (PDF, images, ZIP, etc.). The output schema is fixed as `(data: bytes, relativePath: string, partIndex: long)`. Large files are automatically split into multiple rows based on `binary_chunk_size`. Only supports BATCH mode and does not support pagination (`pageing`).

Example: Download a file via HTTP and write to LocalFileSink:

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
    binary_chunk_size = 10485760  # 10MB per chunk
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

For `POST` requests with `format = binary`, `keep_params_as_form = false` sends `params` in the URL query, whether or not `body` is set. Existing query parameters are preserved and `body` is sent unchanged. Use `keep_params_as_form = true` if the endpoint expects form fields.
For compatibility with old versions of http.
When set to true,`<params>` and `<pageing>` will be submitted in the form.
When set to false，`<params>` will be added to the url path,and `<pageing>` will not be added to the body or form. It will replace placeholders in params and body.

### keep_page_param_as_http_param
Whether to set the paging parameters to params.
When set to true,`<pageing>` is set to `<params>`.
When set to false,When the page field exists in `<body>` or `<params>`, replace value.

When set to false,config example:
```hocon
body="""{"id":1,"page":"${page}"}"""
```

```hocon
params={
 page: "${page}"
}
```

### params
By default, the parameters will be added to the url path.
If you need to keep the old version behavior, please check keep_params_as_form.


### Form Content-Type parameters

With `keep_params_as_form = false`, request parameters remain in the URL.
For text/JSON responses, a bare `application/x-www-form-urlencoded` header converts an object body into form fields;
text mode also retains its legacy unbraced HOCON support. A parameterized header such as
`application/x-www-form-urlencoded; charset=UTF-8` preserves the configured body verbatim,
including `{"data":{"type":1},"tags":[1,2]}`, `{}`, and already encoded text. This avoids
flattening nested keys or changing array text in existing jobs.

For binary responses, both bare and parameterized form headers preserve the configured body
verbatim when `keep_params_as_form = false`; an absent body stays empty.

With `keep_params_as_form = true`, parameters merge into the form and override matching
body keys. Header names and form media types are case-insensitive; the declared charset
is used for form encoding, defaulting to UTF-8. These rules apply to text and binary
responses. JSON and other non-form bodies remain unchanged.

### body
The HTTP body is used to carry the actual data in requests or responses, including JSON, form submissions. 

The reference format is as follows：
```hocon
body="""{"id":1,"name":"seatunnel"}"""
```

For form submissions,please set the content-type as follows.
```hocon
headers {
    Content-Type = "application/x-www-form-urlencoded"
}
```

### Pagination and final request shape

The easiest way to troubleshoot the Http source is to reason from the final outbound request:

1. For `GET`, `params` are always appended to the URL query string.
2. For `POST` with `keep_params_as_form = false`:
   - `params` still go to the URL query string
   - on the default non-form path, `body` is serialized as the JSON request body
   - if `body` is not configured and the request stays on that default non-form path, the runtime sends an empty JSON object `{}` as the request body
   - if you explicitly force `Content-Type: application/x-www-form-urlencoded`, the runtime follows the form-body branch instead of the default JSON branch
3. For `POST` with `keep_params_as_form = true`:
   - `params` are merged into the form body
   - if `Content-Type` is not set explicitly, SeaTunnel adds `application/x-www-form-urlencoded`
   - if `body` and `params` contain the same key, the value from `params` overrides the value in `body`
4. `keep_page_param_as_http_param = true` writes the paging field directly into `params`
5. `keep_page_param_as_http_param = false` only updates existing keys or placeholders in headers, params, and body; it does not invent new paging fields automatically
6. `pageing.use_placeholder_replacement = true` supports `${page}` and `${cursor}` placeholders, and also prefixed/suffixed replacements such as `"10${page}" -> "105"`; when `false`, only key-based replacement is applied

Example 1: GET pagination with the page number in query parameters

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

When the page advances to `3`, the final request is:

```text
GET https://api.example.com/orders?page=3&size=100
```

Example 2: POST JSON on the default non-form path, with URL query parameters and the paging field inside the body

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

When the page advances to `3`, the final request is:

```text
POST https://api.example.com/orders/search?tenant=acme
Content-Type: application/json
Body: {"page":"3","pageSize":100}
```

Example 3: POST form submission with paging fields merged into the form body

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

When the page advances to `3`, the final request is:

```text
POST https://api.example.com/orders/search
Content-Type: application/x-www-form-urlencoded
Body: size=100&page=3
```

### content_field

This parameter can get some json data.If you only need the data in the 'book' section, configure `content_field = "$.store.book.*"`.

If your return data looks something like this.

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

You can configure `content_field = "$.store.book.*"` and the result returned looks like this:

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

Then you can get the desired result with a simpler schema,like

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

Here is an example:

- Test data can be found at this link [mockserver-config.json](../../../../seatunnel-e2e/seatunnel-connector-v2-e2e/connector-http-e2e/src/test/resources/mockserver-config.json)
- See this link for task configuration [http_contentjson_to_assert.conf](../../../../seatunnel-e2e/seatunnel-connector-v2-e2e/connector-http-e2e/src/test/resources/http_contentjson_to_assert.conf).

### json_field

This parameter helps you configure the schema,so this parameter must be used with schema.

If your data looks something like this:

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

You can get the contents of 'book' by configuring the task as follows:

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

- Test data can be found at this link [mockserver-config.json](../../../../seatunnel-e2e/seatunnel-connector-v2-e2e/connector-http-e2e/src/test/resources/mockserver-config.json)
- See this link for task configuration [http_jsonpath_to_assert.conf](../../../../seatunnel-e2e/seatunnel-connector-v2-e2e/connector-http-e2e/src/test/resources/http_jsonpath_to_assert.conf).

### pageing

A successful response with an empty body (including HTTP 204) emits no rows and still updates pagination. With a positive `total_page_size`, `PageNumber` pagination continues through empty intermediate pages and stops at the configured final page. With an unknown total (`total_page_size = 0`), an empty response ends pagination. In `Cursor` mode, an empty response has no next cursor and ends pagination.

The current supported pagination type are `PageNumber` and `Cursor`.
if you need to use pagination, you need to configure `pageing`. the default pagination type is `PageNumber`.


#### Multiline pagination

With `enable_multi_lines = true`, page-number pagination without
`pageing.total_page_size` compares `pageing.batch_size` with the total number of
records emitted from the entire HTTP response, after `content_field` or
`json_field` extraction. Blank separator lines are ignored for paginated
responses. A full page continues; a shorter or empty page stops. An explicit
total page count remains authoritative even for short or empty pages.
For cursor pagination, the cursor from the last nonblank response line is
compared with the cursor used for the request, once per response. Repeated
cursor values within one response do not stop pagination. A missing, empty,
or unchanged final cursor ends pagination. For non-multiline responses, the
existing JSON-size calculation is retained for non-empty bodies. Empty-body pagination handling also applies when
`enable_multi_lines = false`.


#### 1. PageNumber

For `PageNumber` pagination, omitting `page_field` uses `page`. Configure that field in `params`, `headers`, or `body`, or set `keep_page_param_as_http_param = true` to add it to `params` automatically. An explicit `page_field` overrides this default. `Cursor` pagination does not add a page-number field by default.

When using `PageNumber` pagination, you can include page parameters in different parts of your HTTP request:

- **In URL parameters**: Add the page parameter to the `params` section
- **In request body**: Include the page parameter in the `body` JSON
- **In headers**: Add the page parameter to the `headers` section

You can use placeholders like `${page}` with `use_placeholder_replacement = true` to dynamically update these values. The placeholders can be used in various formats:

- As a standalone value: `"${page}"`
- With prefix/suffix: `"10${page}"` or `"page-${page}"`
- As a number without quotes: `${page}` (in JSON body)
- In nested JSON structures: `{"pagination":{"page":${page}}}`

##### Example 1: Using page parameters in body and params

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
       #you can not set this parameter ,the default value is PageNumber
       page_type="PageNumber"
       total_page_size=20
       page_field=page
       use_placeholder_replacement=true
       #when don't know the total_page_size use batch_size if read size<batch_size finish ,otherwise continue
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

##### Example 2: Using page parameters in headers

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

##### Example 3: Using key-based replacement (without placeholders)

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

##### Example 4: Using prefixed page number in headers

```hocon
source {
    Http {
      url = "http://localhost:8080/mock/queryData"
      method = "GET"
      format = "json"
      headers = {
        Page-Number = "10${page}"  # Will become "105" when page=5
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

##### Example 5: Using unquoted page number in body

```hocon
source {
    Http {
      url = "http://localhost:8080/mock/queryData"
      method = "POST"
      format = "json"
      body = """{"a":${page},"limit":10}"""  # Unquoted number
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

##### Example 6: Using nested JSON structure with page parameter

```hocon
source {
    Http {
      url = "http://localhost:8080/mock/queryData"
      method = "POST"
      format = "json"
      body = """{"pagination":{"page":${page},"size":10},"filters":{"active":true}}"""  # Nested structure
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
the `pageing.page_type` parameter must be set to `Cursor`.
`cursor_field` is the field name of the cursor in the request parameters.
`cursor_response_field` is the field name denotes the name of the pagination token field in the response data, we should add this to add pageing fields into request.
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

> Note: `json_field` is ignored when `content_field` is configured — the reader applies
> `content_field` first and parses the selected fragment with `schema`. Configure either
> `content_field` (fields are extracted from the selected fragment) or `json_field`
> (each field has its own JSONPath), not both.

## Streaming Mode

In `STREAMING` jobs, the connector polls the configured URL on a fixed interval so the source behaves like a long
running pull job. `poll_interval_millis` controls the interval between requests; `retry`, `retry_backoff_multiplier_ms`,
and `retry_backoff_max_ms` together tune the retry behaviour on `IOException`.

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

## FAQ

### How do I download a binary file (PDF, image, ZIP) through Http?

Set `format = binary`. The response body is split into chunks of `binary_chunk_size` bytes (default 10 MiB) and
emitted as `(data: bytes, relativePath: string, partIndex: long)` rows. Combine this with a `LocalFile` sink in
BATCH mode to write the chunks to disk.

### How do I keep the page number as a URL parameter?

Set `keep_page_param_as_http_param = true`. The connector copies the paging field into `params` so it travels as
a query string parameter on every request. When `false`, the connector only updates existing keys or `${page}`
placeholders in `headers`, `params`, or `body`.

### What does `use_placeholder_replacement` actually do?

When `true`, the connector recognises `${page}` and `${cursor}` placeholders in headers, params, and body, and
replaces them with the actual page/cursor value. Prefixed or suffixed forms such as `"10${page}"` (becomes
`"105"` when `page=5`) are also supported. When `false`, only key-based replacement is applied: the paging field
must already exist as a key in the target map.

### Why does the request body look empty when `method = POST` and I did not set `body`?

With `keep_params_as_form = false`, the default non-form branch serialises `body` as JSON. When no `body` is
configured the connector still sends a JSON object `{}` as the request body, so HTTP servers see a well-formed
JSON payload. Switch to `keep_params_as_form = true` (and optionally set `Content-Type: application/x-www-form-urlencoded`)
to use the form-body branch instead.

### How do I limit retries and slow down reconnect attempts?

Use `retry` for the maximum retry count on `IOException`. `retry_backoff_multiplier_ms` (default `100`) is the
base backoff in milliseconds; `retry_backoff_max_ms` (default `10000`) caps the backoff so a misconfigured value
does not stall the job.

## Changelog

<ChangeLog />
