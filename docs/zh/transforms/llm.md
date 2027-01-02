# 大语言模型处理

> LLM：调用大语言模型完成清洗、标注、推理或数据丰富

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

LLM 转换插件利用大型语言模型（LLM）的能力处理数据，将输入内容发送到 LLM 并接收生成结果，可用于标记、清理、丰富数据以及执行数据推理等场景。该插件支持多表配置，参见[多表配置](#多表配置)。

## 属性

| 名称 | 类型 | 是否必须 | 默认值 | 描述 |
|------|------|----------|--------|------|
| model_provider | enum | 每条生效的规则必填 | - | 模型提供者，支持 `OPENAI`、`DOUBAO`、`DEEPSEEK`、`KIMIAI`、`MICROSOFT`、`ZHIPU`、`CUSTOM`；QIANFAN 的限制见下文。 |
| model | string | 每条生效的规则必填 | - | 所选模型提供者接受的模型名称。 |
| prompt | string | 每条生效的规则必填 | - | 用于处理每条输入记录的提示词。 |
| api_key | string | 条件必填 | - | 选项规则要求 `OPENAI`、`DOUBAO`、`MICROSOFT` 提供；`CUSTOM` 不使用该选项。 |
| api_path | string | `MICROSOFT` 和 `CUSTOM` 时必填 | 提供者默认值 | 模型 API 端点；兼容旧名称 `openai.api_path`。 |
| output_data_type | enum | 否 | `STRING` | 输出类型：`STRING`、`INT`、`BIGINT`、`DOUBLE`、`BOOLEAN`。 |
| strict_boolean_output | boolean | 否 | `false` | 当 `output_data_type = BOOLEAN` 时，是否要求模型恰好返回一个有效的非 null 布尔结果。 |
| output_column_name | string | 否 | `llm_output` | 输出字段名，不能与已有输入字段重名。 |
| inference_columns | array&lt;String&gt; | 否 | 全部输入字段 | 发送给模型的输入字段。 |
| process_batch_size | int | 否 | `100` | 仅为兼容保留；当前不会改变逐行请求行为。兼容旧名称 `inference_batch_size`。 |
| custom_config | map | `CUSTOM` 时条件必填 | - | 自定义提供者配置，包括响应解析和请求构造。 |
| custom_response_parse | string | 否 | - | 用于提取模型响应的 JsonPath，只在 `custom_config` 内读取。 |
| custom_request_headers | map | 否 | - | 自定义请求头，只在 `custom_config` 内读取。 |
| custom_request_body | map | 否 | - | 自定义请求体，支持 `${model}`、`${input}`、`${prompt}`，只在 `custom_config` 内读取。 |
| table_match_regex | string | 否 | `.*` | 选择使用转换级规则的上游表路径正则。 |
| table_transform | array&lt;Map&gt; | 否 | `[]` | 按表配置的完整 LLM 规则，参见[多表转换](transform-multi-table.md)。 |
| rule_match_mode | enum | 否 | `FIRST_MATCH` | 同一 `table_path` 存在多条规则时使用 `FIRST_MATCH` 或 `ALL_MATCH`。 |
| common options | - | 否 | - | 转换插件公共参数，参见 [Transform Plugin](common-options/common-options.md)。 |

> 注意：`process_batch_size` 仅为兼容保留并被 LLM 转换工厂接受，默认值为 `100`，但当前 LLM 转换并未使用该配置：每行数据都会以单条请求发送给模型，调整该值不会改变批处理行为。

### model_provider

要使用的模型提供者。可用选项为:
OPENAI,DOUBAO,DEEPSEEK,KIMIAI,MICROSOFT,ZHIPU,CUSTOM

> 注意：QIANFAN、AMAZON 和 LOCAL 虽然是枚举中的合法取值，但 LLM 转换并未实现这些提供者，初始化时会抛出不支持的异常；其中 QIANFAN 和 AMAZON 仅 Embedding 转换支持，LOCAL 在两种转换中均未实现。

> tips: 如果使用 Microsoft, 请确保 api_path 配置不能为空
### output_data_type

输出数据的数据类型。可用选项为:
STRING,INT,BIGINT,DOUBLE,BOOLEAN.
默认值为 STRING。

### strict_boolean_output

`output_data_type = BOOLEAN` 时的可选校验。默认值为 `false`，保持现有转换行为：
只有 `true`（不区分大小写）转换为 `true`；其他值（包括空字符串和 null 元素）转换为 `false`。

设置 `strict_boolean_output = true` 后，每条输入记录对应的模型结果必须且只能包含一个非 null 的
`true` 或 `false` 值。匹配不区分大小写，但不会去除首尾空白。`"unknown"`、`""`、`" true "`、
`1`、null、空结果或多个结果都会使转换失败，而不是输出布尔值。校验错误不会包含输入记录或模型响应。
该选项不增加跳过记录或路由到错误表的功能，对其他输出数据类型没有影响。

```hocon
output_data_type = BOOLEAN
strict_boolean_output = true
```

### output_column_name

自定义输出数据字段名称。该名称不能与输入数据中已有的字段名重复，否则转换插件会抛出错误：`llm inference field name ... already exists`。

### prompt

发送到 LLM 的提示。此参数定义 LLM 将如何处理和返回数据，例如:

从源读取的数据是这样的表格:

| name          | age |
|---------------|-----|
| Jia Fan       | 20  |
| Hailin Wang   | 20  |
| Eric          | 20  |
| Guangdong Liu | 20  |

我们可以使用以下提示:

```
Determine whether someone is Chinese or American by their name
```

这将返回:

| name          | age | llm_output |
|---------------|-----|------------|
| Jia Fan       | 20  | Chinese    |
| Hailin Wang   | 20  | Chinese    |
| Eric          | 20  | American   |
| Guangdong Liu | 20  | Chinese    |

### inference_columns

`inference_columns`选项允许您指定应该将输入数据中的哪些列用作LLM的输入。默认情况下，所有列都将用作输入。

For example:
```hocon
transform {
  LLM {
    model_provider = OPENAI
    model = gpt-4o-mini
    api_key = sk-xxx
    inference_columns = ["name", "age"]
    prompt = "Determine whether someone is Chinese or American by their name"
  }
}
```

### model

要使用的模型。不同的模型提供者有不同的模型。例如，OpenAI 模型可以是 `gpt-4o-mini`。
如果使用 OpenAI 模型，请参考 https://developers.openai.com/api/docs/models 了解当前支持的模型与端点，包括可用的 `/v1/chat/completions`。

### api_key

用于模型提供者的 API 密钥。
如果使用 OpenAI 模型，请参考 https://help.openai.com/en/articles/4936850-how-to-create-and-use-an-api-key 文档了解如何获取 API 密钥。

当 `model_provider` 为 `OPENAI`、`DOUBAO` 或 `MICROSOFT` 时该选项必填。

当 `model_provider` 为 `CUSTOM` 时，不会使用此选项，此时请求完全由 `custom_config` 描述。

### api_path

用于模型提供者的 API 路径。在大多数情况下，您不需要更改此配置。如果使用 API 代理的服务，您可能需要将其配置为代理的 API 地址。

未配置时会使用各提供商内置的默认路径，例如 OPENAI
`https://api.openai.com/v1/chat/completions`、DOUBAO
`https://ark.cn-beijing.volces.com/api/v3/chat/completions`、KIMIAI
`https://api.moonshot.cn/v1/chat/completions`、DEEPSEEK `https://api.deepseek.com/chat/completions`、
ZHIPU `https://open.bigmodel.cn/api/paas/v4/chat/completions`。在 LLM 转换支持的提供商中，
MICROSOFT 和 CUSTOM 没有内置默认值，需要配置该选项（MICROSOFT 必须配置，见上方提示）。

### custom_config

`custom_config` 选项允许您为模型提供额外的自定义配置。这是一个 Map，您可以在其中定义特定模型可能需要的各种设置。

`custom_response_parse`、`custom_request_headers` 和 `custom_request_body` 只会从 `custom_config`
块内部读取（见下方示例），写在 Transform 顶层不会生效。

### custom_response_parse

`custom_response_parse` 选项允许您指定如何解析模型的响应。您可以使用 JsonPath
从响应中提取所需的特定数据。例如，使用 `$.choices[*].message.content` 提取如下json中的 `content` 字段
值。JsonPath 的使用请参考 [JsonPath 快速入门](https://github.com/json-path/JsonPath?tab=readme-ov-file#getting-started)

```json
{
  "id": "chatcmpl-9s4hoBNGV0d9Mudkhvgzg64DAWPnx",
  "object": "chat.completion",
  "created": 1722674828,
  "model": "gpt-4o-mini",
  "choices": [
    {
      "index": 0,
      "message": {
        "role": "assistant",
        "content": "[\"Chinese\"]"
      },
      "logprobs": null,
      "finish_reason": "stop"
    }
  ],
  "usage": {
    "prompt_tokens": 107,
    "completion_tokens": 3,
    "total_tokens": 110
  },
  "system_fingerprint": "fp_0f03d4f0ee",
  "code": 0,
  "msg": "ok"
}
```

### custom_request_headers

`custom_request_headers` 选项允许您定义应包含在发送到模型 API 的请求中的自定义头信息。如果 API
需要标准头信息之外的额外头信息，例如授权令牌、内容类型等，这个选项会非常有用。

### custom_request_body

`custom_request_body` 选项支持占位符：

- `${model}`：用于模型名称的占位符。
- `${input}`：用于确定输入值的占位符,同时根据 body value 的类型定义请求体请求类型。例如：`"${input}"` -> "input"。
- `${prompt}`：用于 LLM 模型提示的占位符。

### process_batch_size [int]

默认值为 `100`，并兼容旧名称 `inference_batch_size`。当前 LLM 实现逐行发送模型请求，不会使用该值对记录分组，因此修改它不会改变请求批处理行为。

### table_match_regex [String]

匹配真实上游表路径（不是 `plugin_output`）的正则表达式。配置转换级规则后，该规则只应用于匹配的表；默认 `.*` 匹配所有表。对于精确匹配的 `table_path`，`table_transform` 中的规则优先于转换级规则。

### table_transform [Array&lt;Map&gt;]

按表配置的规则列表。每项必须包含非空的 `table_path`，格式为 `databaseName[.schemaName].tableName`，并进行精确匹配。每个条目都会独立构造一个 `LLMTransform`，因此请在条目内提供该表所需的提供者、模型、提示词、密钥和自定义配置，不能依赖外层 LLM 块补齐这些设置。

### rule_match_mode [String]

控制同一精确 `table_path` 出现多条规则时的行为。`FIRST_MATCH` 只使用第一条；`ALL_MATCH` 按声明顺序依次应用全部规则。如果存在重复路径而未显式配置该选项，配置校验会拒绝该任务。

使用 `ALL_MATCH` 时，每条规则都以上一条规则的输出表结构作为输入。请为同一张表的各条规则指定不同的 `output_column_name`，并避开已有输入列名。例如，第一条规则使用 `summary`，第二条使用 `sentiment`。如果两条规则都使用默认值 `llm_output`，第二条规则会在规划表结构时因列名重复而失败。

## 多表配置

`LLMMultiCatalogTransform` 会先选择 `table_transform` 条目，再考虑转换级规则。因此，对于命中条目的表，该条目会替代外层 LLM 配置。其他表在配置了转换级规则且路径匹配 `table_match_regex` 时使用该规则，否则保持不变。

下面的完整示例会生成 `test.xyz`、`test.abc` 和 `test.www` 三张表，并通过 `plugin_input` 和 `plugin_output` 显式连接 Source、Transform 与 Console：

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
        row.num = 1
        schema = {
          table = "test.xyz"
          columns = [
            { name = id, type = int }
            { name = name, type = string }
          ]
        }
      },
      {
        row.num = 1
        schema = {
          table = "test.abc"
          columns = [
            { name = id, type = int }
            { name = name, type = string }
          ]
        }
      },
      {
        row.num = 1
        schema = {
          table = "test.www"
          columns = [
            { name = id, type = int }
            { name = name, type = string }
          ]
        }
      }
    ]
  }
}

transform {
  LLM {
    plugin_input = "fake"
    plugin_output = "llm"

    model_provider = OPENAI
    model = gpt-4o-mini
    api_key = sk-xxx
    prompt = "Classify the input row"
    table_match_regex = "test.a.*"
    inference_columns = ["name"]

    table_transform = [
      {
        table_path = "test.xyz"
        model_provider = OPENAI
        model = gpt-4o-mini
        api_key = sk-xxx
        prompt = "Classify this table's input row"
        inference_columns = ["name"]
      }
    ]
  }
}

sink {
  Console {
    plugin_input = "llm"
  }
}
```

在这些表路径中，`test.xyz` 使用精确匹配的 `table_transform` 条目，`test.abc` 因匹配 `test.a.*` 而使用外层规则，`test.www` 不匹配任何规则并保持不变，不会新增 `llm_output` 字段。运行示例前请替换占位 API 密钥。

### common options [string]

转换插件的常见参数, 请参考  [Transform Plugin](common-options/common-options.md) 了解详情

## tips
大模型API接口通常会有速率限制，可以配合Seatunnel的限速配置，已确保任务顺利运行。
Seatunnel限速配置,请参考[speed-limit](../introduction/configuration/speed-limit.md)了解详情

## 示例 OPENAI

通过 LLM 确定用户所在的国家。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
  read_limit.rows_per_second = 10
}

source {
  FakeSource {
    row.num = 5
    schema = {
      fields {
        id = "int"
        name = "string"
      }
    }
    rows = [
      {fields = [1, "Jia Fan"], kind = INSERT}
      {fields = [2, "Hailin Wang"], kind = INSERT}
      {fields = [3, "Tomas"], kind = INSERT}
      {fields = [4, "Eric"], kind = INSERT}
      {fields = [5, "Guangdong Liu"], kind = INSERT}
    ]
  }
}

transform {
  LLM {
    model_provider = OPENAI
    model = gpt-4o-mini
    api_key = sk-xxx
    prompt = "Determine whether someone is Chinese or American by their name"
  }
}

sink {
  console {
  }
}
```

## 示例 KIMIAI

通过 LLM 判断人名是否中国历史上的帝王

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
  read_limit.rows_per_second = 10
}

source {
  FakeSource {
    row.num = 5
    schema = {
      fields {
        id = "int"
        name = "string"
      }
    }
    rows = [
      {fields = [1, "诸葛亮"], kind = INSERT}
      {fields = [2, "李世民"], kind = INSERT}
      {fields = [3, "孙悟空"], kind = INSERT}
      {fields = [4, "朱元璋"], kind = INSERT}
      {fields = [5, "乔治·华盛顿"], kind = INSERT}
    ]
  }
}

transform {
  LLM {
    model_provider = KIMIAI
    model = moonshot-v1-8k
    api_key = sk-xxx
    prompt = "判断是否是中国历史上的帝王"
    output_data_type = boolean
  }
}

sink {
  console {
  }
}
```
### Customize the LLM model

```hocon
env {
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 5
    schema = {
      fields {
        id = "int"
        name = "string"
      }
    }
    rows = [
      {fields = [1, "Jia Fan"], kind = INSERT}
      {fields = [2, "Hailin Wang"], kind = INSERT}
      {fields = [3, "Tomas"], kind = INSERT}
      {fields = [4, "Eric"], kind = INSERT}
      {fields = [5, "Guangdong Liu"], kind = INSERT}
    ]
    plugin_output = "fake"
  }
}

transform {
  LLM {
    plugin_input = "fake"
    model_provider = CUSTOM
    model = gpt-4o-mini
    api_key = sk-xxx
    prompt = "Determine whether someone is Chinese or American by their name"
    openai.api_path = "http://mockserver:1080/v1/chat/completions"
    custom_config={
            custom_response_parse = "$.choices[*].message.content"
            custom_request_headers = {
                Content-Type = "application/json"
                Authorization = "Bearer xxxxxxxx"            
            }
            custom_request_body ={
                model = "${model}"
                messages = [
                {
                    role = "system"
                    content = "${prompt}"
                },
                {
                    role = "user"
                    content = "${input}"
                }]
            }
        }
    plugin_output = "llm_output"
  }
}

sink {
  Assert {
    plugin_input = "llm_output"
    rules =
      {
        field_rules = [
          {
            field_name = llm_output
            field_type = string
            field_value = [
              {
                rule_type = NOT_NULL
              }
            ]
          }
        ]
      }
  }
}
```
