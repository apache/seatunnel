# LLM

> LLM transform plugin

## Description

Leverage the power of a large language model (LLM) to process data by sending it to the LLM and receiving the
generated results. Utilize the LLM's capabilities to label, clean, enrich data, perform data inference, and
more.

## Options

| name                       | type   | required                              | default value |
|----------------------------|--------|---------------------------------------|---------------|
| model_provider             | enum   | yes                                   |               |
| output_data_type           | enum   | no                                    | String        |
| strict_boolean_output  | boolean | no      | false         |
| output_column_name         | string | no                                    | llm_output    |
| prompt                     | string | yes                                   |               |
| inference_columns          | list   | no                                    |               |
| model                      | string | yes                                   |               |
| api_key                    | string | conditional (required for OPENAI, DOUBAO, MICROSOFT) |             |
| api_path                   | string | no                                    | provider-specific, see below |
| process_batch_size         | int    | no                                    | 1             |
| custom_config              | map    | conditional (required for CUSTOM)     |               |
| custom_response_parse      | string | no                                    |               |
| custom_request_headers     | map    | no                                    |               |
| custom_request_body        | map    | no                                    |               |
| table_transform            | array  | no                                    |               |
| table_match_regex          | string | no                                    | `.*`          |
| rule_match_mode            | enum   | no                                    | FIRST_MATCH   |

> Note: for multi-table processing, the transform also accepts `table_transform`, `table_match_regex` and `rule_match_mode`; see [Multi-Table Transform](transform-multi-table.md).

### model_provider

The model provider to use. The available options are:
OPENAI, DOUBAO, DEEPSEEK, KIMIAI, MICROSOFT, ZHIPU, CUSTOM

> Note: QIANFAN, AMAZON and LOCAL are accepted by the option enum, but the LLM transform does not implement them and fails at initialization. QIANFAN and AMAZON are only supported by the embedding transform; LOCAL is not implemented by either transform.

> tips: If you use Microsoft, please make sure api_path cannot be empty
### output_data_type

The data type of the output data. The available options are:
STRING,INT,BIGINT,DOUBLE,BOOLEAN.
Default value is STRING.

### strict_boolean_output

Optional validation for `output_data_type = BOOLEAN`. The default is `false` and preserves
the existing conversion: only `true` (case-insensitive) becomes `true`; other values,
including an empty string or a null element, become `false`.

Set `strict_boolean_output = true` to require exactly one non-null `true` or `false`
value from the model for each input row. Matching is case-insensitive and does not trim
whitespace. Values such as `"unknown"`, `""`, `" true "`, `1`, null, an empty result, or
multiple results fail the transform instead of producing a boolean value. The validation
error does not include the input row or model response. This option does not add row
skipping or error-table routing, and has no effect on other output data types.

```hocon
output_data_type = BOOLEAN
strict_boolean_output = true
```

### output_column_name

Custom output data field name. It must not duplicate an existing input field name, otherwise the transform fails with the error `llm inference field name ... already exists`.

### prompt

The prompt to send to the LLM. This parameter defines how LLM will process and return data, eg:

The data read from source is a table like this:

| name          | age |
|---------------|-----|
| Jia Fan       | 20  |
| Hailin Wang   | 20  |
| Eric          | 20  |
| Guangdong Liu | 20  |

The prompt can be:

```
Determine whether someone is Chinese or American by their name
```

The result will be:

| name          | age | llm_output |
|---------------|-----|------------|
| Jia Fan       | 20  | Chinese    |
| Hailin Wang   | 20  | Chinese    |
| Eric          | 20  | American   |
| Guangdong Liu | 20  | Chinese    |

### inference_columns

The `inference_columns` option allows you to specify which columns from the input data should be used as inputs for the LLM. By default, all columns will be used as inputs.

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

The model to use. Different model providers have different models. For example, the OpenAI model can be `gpt-4o-mini`.
If you use an OpenAI model, please refer to https://developers.openai.com/api/docs/models for supported models and endpoints, including `/v1/chat/completions` where available.

### api_key

The API key to use for the model provider.
If you use OpenAI model, please refer https://help.openai.com/en/articles/4936850-how-to-create-and-use-an-api-key for how to get the API key.

This option is required when `model_provider` is `OPENAI`, `DOUBAO` or `MICROSOFT`.

This option is not used when `model_provider` is `CUSTOM`; in that case the request is fully described by `custom_config`.

CUSTOM requests use a 20-second connection timeout and a 20-second socket read timeout. These limits apply to both single-row and batched requests.

### api_path

The API path to use for the model provider. In most cases, you do not need to change this configuration. If you
are using an API agent's service, you may need to configure it to the agent's API address.

When unset, a provider-specific built-in default path is used, for example OPENAI
`https://api.openai.com/v1/chat/completions`, DOUBAO
`https://ark.cn-beijing.volces.com/api/v3/chat/completions`, KIMIAI
`https://api.moonshot.cn/v1/chat/completions`, DEEPSEEK `https://api.deepseek.com/chat/completions`
and ZHIPU `https://open.bigmodel.cn/api/paas/v4/chat/completions`. Among the supported LLM
providers, MICROSOFT and CUSTOM have no built-in default and require this option to be set
(for MICROSOFT it is mandatory, see the tip above).

### process_batch_size

The number of rows sent to the model in one request. The default `1` sends one request per row.

With a larger value the transform holds rows back until the batch is full and sends them together;
the model answers with one value per row, in order, and each row gets its value. A partial batch is
sent at the end of the input and, before that, at the engine's flush points: on Zeta at every
checkpoint (`checkpoint.interval`, 5 minutes by default) and at every flush signal when
`sink.flush.interval` is set; on Flink at every checkpoint in streaming mode; on Spark at the end of
each partition or micro-batch. In a streaming job a row can therefore wait up to that interval, so
set `sink.flush.interval` (Zeta) or a shorter checkpoint interval when latency matters. Fewer
requests mean fewer rate-limit rejections; rows per request are bounded by the model's context size.

Flink event-time timestamps are not preserved per row when batching is enabled. A full batch
inherits the triggering record's timestamp. A checkpoint or end-of-input flush emits rows without
a timestamp. Keep `process_batch_size = 1` when downstream operators depend on event time.

If the model returns an unreadable response or the wrong number of answers, the transform logs the category and retries those rows individually. Authentication, rate-limit, transport, and other provider request failures fail the task immediately. Row order and row
metadata (table, row kind) are unchanged by batching. `inference_batch_size` is accepted as an
alias of this option. If both keys are configured, `process_batch_size` takes precedence.
Java extensions should use `LLMTransformConfig.PROCESS_BATCH_SIZE`. The old
`INFERENCE_BATCH_SIZE` field remains available for code compiled against earlier releases.

If a Zeta timer-triggered flush fails, the source task fails before a later
checkpoint can acknowledge the buffered input. Flushes run synchronously with checkpoints. Allow enough checkpoint time for one model call and, after an invalid batch response, up to one call per buffered row. Batch sizes above 100 produce a startup warning. Choose the size for the provider's context window and the job's checkpoint timeout.

```hocon
process_batch_size = 20
```

A batch size above 1 enables buffering for that rule, including rules in `table_transform`. Jobs with the default size of 1 keep the per-row map contract. Provider failures report the error category and HTTP status when available. Input rows and provider response bodies are excluded from the failure details.

### custom_config

The `custom_config` option allows you to provide additional custom configurations for the model. This is a map where you
can define various settings that might be required by the specific model you're using.

`custom_response_parse`, `custom_request_headers` and `custom_request_body` are only read from inside this
`custom_config` block (see the example below); setting them at the top level of the transform has no effect.

### custom_response_parse

The `custom_response_parse` option allows you to specify how to parse the model's response. You can use JsonPath to
extract the specific data you need from the response. For example, by using `$.choices[*].message.content`, you can
extract the `content` field values from the following JSON. For more details on using JsonPath, please refer to
the [JsonPath Getting Started guide](https://github.com/json-path/JsonPath?tab=readme-ov-file#getting-started).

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

The `custom_request_headers` option allows you to define custom headers that should be included in the request sent to
the model's API. This is useful if the API requires additional headers beyond the standard ones, such as authorization
tokens, content types, etc.

### custom_request_body

The `custom_request_body` option supports placeholders:

- `${model}`: Placeholder for the model name.
- `${input}`: Placeholder to determine input value and define request body request type based on the type of body
  value. Example: `"${input}"` -> "input"
- `${prompt}`：Placeholder for LLM model prompts.

### common options [string]

Transform plugin common parameters, please refer to [Transform Plugin](common-options/common-options.md) for details

## tips
The API interface usually has a rate limit. Sending several rows per request with `process_batch_size`
reduces the number of requests, and SeaTunnel's speed limit bounds the row rate to ensure smooth operation of the task.
For details about Seatunnel speed limit Settings, please refer to [speed-limit](../introduction/configuration/speed-limit.md) for details.

## Example OPENAI

Determine the user's country through a LLM.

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

## Example KIMIAI

Determine whether a person is a historical emperor of China.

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
      {fields = [1, "Zhuge Liang"], kind = INSERT}
      {fields = [2, "Li Shimin"], kind = INSERT}
      {fields = [3, "Sun Wukong"], kind = INSERT}
      {fields = [4, "Zhu Yuanzhuang"], kind = INSERT}
      {fields = [5, "George Washington"], kind = INSERT}
    ]
  }
}

transform {
  LLM {
    model_provider = KIMIAI
    model = moonshot-v1-8k
    api_key = sk-xxx
    prompt = "Determine whether a person is a historical emperor of China"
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
