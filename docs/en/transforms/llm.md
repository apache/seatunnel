# LLM

> LLM transform plugin

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Leverage the power of a large language model (LLM) to process data by sending it to the LLM and receiving the
generated results. Utilize the LLM's capabilities to label, clean, enrich data, perform data inference, and
more. The transform supports multi-table configuration; see [Multi-Table Configuration](#multi-table-configuration).

## Options

| Name | Type | Required | Default | Description |
|------|------|----------|---------|-------------|
| model_provider | enum | required per active rule | - | Model provider. Supported values are `OPENAI`, `DOUBAO`, `DEEPSEEK`, `KIMIAI`, `MICROSOFT`, `ZHIPU`, and `CUSTOM`; see the QIANFAN note below. |
| model | string | required per active rule | - | Model name accepted by the selected provider. |
| prompt | string | required per active rule | - | Prompt used to process each input row. |
| api_key | string | conditional | - | Required by the option rule for `OPENAI`, `DOUBAO`, and `MICROSOFT`; not used by `CUSTOM`. |
| api_path | string | required for `MICROSOFT` and `CUSTOM` | Provider default | Provider API endpoint. `openai.api_path` is accepted as a legacy fallback. |
| output_data_type | enum | no | `STRING` | Output type: `STRING`, `INT`, `BIGINT`, `DOUBLE`, or `BOOLEAN`. |
| strict_boolean_output | boolean | no | `false` | Require exactly one valid non-null boolean result when `output_data_type = BOOLEAN`. |
| output_column_name | string | no | `llm_output` | Name of the generated output column; it must not duplicate an input column. |
| inference_columns | array&lt;String&gt; | no | all input columns | Input columns included in the model request. |
| process_batch_size | int | no | `100` | Compatibility option only; it does not change the current one-row-per-request behavior. `inference_batch_size` is a legacy fallback. |
| custom_config | map | conditional for `CUSTOM` | - | Custom provider configuration, including custom response parsing and request construction. |
| custom_response_parse | string | no | - | JsonPath used to extract the model response. Only read inside `custom_config`. |
| custom_request_headers | map | no | - | Additional request headers. Only read inside `custom_config`. |
| custom_request_body | map | no | - | Custom request body supporting `${model}`, `${input}`, and `${prompt}`. Only read inside `custom_config`. |
| table_match_regex | string | no | `.*` | Regex selecting upstream table paths for the transform-level rule. |
| table_transform | array&lt;Map&gt; | no | `[]` | Complete per-table LLM rules; see [Multi-Table Transform](transform-multi-table.md). |
| rule_match_mode | enum | no | `FIRST_MATCH` | Whether duplicate `table_transform` paths use `FIRST_MATCH` or `ALL_MATCH`. |
| common options | - | no | - | Transform plugin common parameters; see [Transform Plugin](common-options/common-options.md). |

> Note: `process_batch_size` is accepted by the LLM transform factory for compatibility and defaults to `100`, but the LLM transform does not currently consume it: every row is sent to the model as a single-element request, so changing this option does not alter batching behavior.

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

### process_batch_size [int]

The default is `100`, with `inference_batch_size` accepted as a legacy fallback. The current LLM implementation sends one row per model request and does not consume this value to group rows, so changing it does not change request batching.

### table_match_regex [String]

A regular expression matched against the actual upstream table path, not `plugin_output`. When a transform-level rule is configured, it applies to tables that match. The default `.*` matches every table. A `table_transform` entry takes precedence over this rule for its exact `table_path`.

### table_transform [Array&lt;Map&gt;]

A list of per-table rules. Every entry requires a non-blank `table_path` in the form `databaseName[.schemaName].tableName`, matched exactly. Each entry is constructed as an independent `LLMTransform`; include the provider, model, prompt, credentials, and custom settings needed by that entry rather than relying on the outer LLM block to supply them.

### rule_match_mode [String]

Controls duplicate exact `table_path` entries. `FIRST_MATCH` uses only the first entry; `ALL_MATCH` applies all entries in declaration order. If duplicates are present and this option is not explicitly configured, configuration validation rejects them.

With `ALL_MATCH`, each rule receives the previous rule’s output schema. Give each rule for the same table a distinct `output_column_name` that does not already exist in the input. For example, use `summary` for the first rule and `sentiment` for the second. If both use the default `llm_output`, the second rule fails during schema planning.

## Multi-Table Configuration

`LLMMultiCatalogTransform` selects a `table_transform` entry before the transform-level rule. An entry therefore replaces the outer LLM configuration for that table. Other tables use the transform-level rule when it is configured and their table path matches `table_match_regex`; otherwise they pass through unchanged.

The following complete example generates `test.xyz`, `test.abc`, and `test.www`. The source, transform, and Console are connected explicitly with `plugin_input` and `plugin_output`:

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

With these table paths, `test.xyz` uses its exact `table_transform` entry, `test.abc` uses the outer rule because it matches `test.a.*`, and `test.www` matches no rule and passes through unchanged without an `llm_output` column. Replace the placeholder API key before running the example.

### common options [string]

Transform plugin common parameters, please refer to [Transform Plugin](common-options/common-options.md) for details

## tips
The API interface usually has a rate limit, which can be configured with Seatunnel's speed limit to ensure smooth operation of the task.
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
