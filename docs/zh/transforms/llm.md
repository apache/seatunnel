# 大语言模型处理

> LLM：调用大语言模型完成清洗、标注、推理或数据丰富

## 描述

LLM 转换插件利用大型语言模型（LLM）的能力处理数据，将输入内容发送到 LLM 并接收生成结果，可用于标记、清理、丰富数据以及执行数据推理等场景。

## 属性

| 名称                       | 类型   | 是否必须 | 默认值         |
|------------------------| ------ | -------- |-------------|
| model_provider         | enum   | yes      |             |
| output_data_type       | enum   | no       | String      |
| strict_boolean_output  | boolean | no      | false       |
| output_column_name     | string | no       | llm_output   |
| prompt                 | string | yes      |             |
| inference_columns      | list   | no       |             |
| model                  | string | yes      |             |
| api_key                    | string | 条件必填（OPENAI、DOUBAO、MICROSOFT 时必填） |             |
| api_path               | string | no       | 提供商相关，见下方说明 |
| process_batch_size     | int    | no       | 1           |
| custom_config          | map    | 条件必填（CUSTOM 时必填） |             |
| custom_response_parse  | string | no       |             |
| custom_request_headers | map    | no       |             |
| custom_request_body    | map    | no       |             |
| table_transform        | array  | no       |             |
| table_match_regex      | string | no       | `.*`        |
| rule_match_mode        | enum   | no       | FIRST_MATCH |

> 注意：多表处理方面，该转换同样支持 `table_transform`、`table_match_regex` 和 `rule_match_mode`，参见[多表转换](transform-multi-table.md)。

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

CUSTOM 请求的连接超时和套接字读取超时均为 20 秒，单行请求和批量请求均适用。

### api_path

用于模型提供者的 API 路径。在大多数情况下，您不需要更改此配置。如果使用 API 代理的服务，您可能需要将其配置为代理的 API 地址。

未配置时会使用各提供商内置的默认路径，例如 OPENAI
`https://api.openai.com/v1/chat/completions`、DOUBAO
`https://ark.cn-beijing.volces.com/api/v3/chat/completions`、KIMIAI
`https://api.moonshot.cn/v1/chat/completions`、DEEPSEEK `https://api.deepseek.com/chat/completions`、
ZHIPU `https://open.bigmodel.cn/api/paas/v4/chat/completions`。在 LLM 转换支持的提供商中，
MICROSOFT 和 CUSTOM 没有内置默认值，需要配置该选项（MICROSOFT 必须配置，见上方提示）。

### process_batch_size

每次请求发送给模型的行数。默认值 `1` 表示每行发送一次请求。

设置为更大的值时，transform 会先缓存行，待批次满后一起发送；模型按顺序为每一行返回一个结果，各行分别得到自己的结果。
未满的批次会在输入结束时发送，在此之前则在引擎的 flush 时机发送：Zeta 上为每次 checkpoint（`checkpoint.interval`，默认 5 分钟）以及设置了 `sink.flush.interval` 时的每次 flush 信号；Flink 流模式下为每次 checkpoint；Spark 上为每个分区或微批结束时。
因此流式作业中一行最多可能等待一个这样的间隔，对延迟敏感时请设置 `sink.flush.interval`（Zeta）或缩短 checkpoint 间隔。
请求次数越少，被限流拒绝的概率越低；每次请求的行数受模型上下文长度限制。

启用批处理后，Flink 不会保留每行的事件时间戳。满批输出使用触发该批次的记录的时间戳，checkpoint 或输入结束时输出的行不带时间戳。下游算子依赖事件时间时，请保持 `process_batch_size = 1`。

如果模型响应无法解析或返回的结果数量与行数不符，转换会记录错误类别，并逐行重试。认证、限流、网络及其他请求错误会直接使任务失败。
批处理不改变行的顺序和行的元数据（表、RowKind）。`inference_batch_size` 是该选项的别名。
当两个键均配置时，优先使用 `process_batch_size`。Java 扩展应使用
`LLMTransformConfig.PROCESS_BATCH_SIZE`，针对早期版本编译的代码仍可使用
`INFERENCE_BATCH_SIZE` 字段。

如果 Zeta 定时刷新的批次失败，源任务会失败，后续检查点不会确认这些缓冲的输入。刷新与检查点同步执行。检查点超时应覆盖一次批量请求，以及在响应无效时每条缓冲记录各一次的后备请求。批量大小超过 100 会在启动时发出警告。请根据模型上下文窗口和检查点超时时间设置批量大小。

```hocon
process_batch_size = 20
```

`process_batch_size` 大于 1 时为对应规则启用批量缓冲，包括 `table_transform` 中的规则。默认值 1 保留逐行处理。请求失败时会报告错误类别及可用的 HTTP 状态码，错误详情不会包含输入行或服务端响应体。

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

### common options [string]

转换插件的常见参数, 请参考  [Transform Plugin](common-options/common-options.md) 了解详情

## tips
大模型API接口通常会有速率限制。通过 `process_batch_size` 让一次请求携带多行可以减少请求次数，再配合Seatunnel的限速配置限制行速率，以确保任务顺利运行。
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
