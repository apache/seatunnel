import ChangeLog from '../changelog/connector-mem0.md';

# Mem0

The Mem0 sink sends SeaTunnel rows to the hosted Mem0 Platform V3 asynchronous
add API. Phase 1 supports `ADD` only. A row is acknowledged only when the API
returns a valid JSON object with a nonblank string `event_id`; this is accepted at-least-once delivery, not
completion of asynchronous processing.

Malformed success responses fail the write without being retried by the connector's
HTTP-status retry loop. Diagnostics do not include the response body or JSON parser cause.

## Sink Options

| Name           | Type   | Required | Default               | Description                                                                                                                                                       |
|----------------|--------|----------|-----------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| api_key        | String | Yes      | -                     | Mem0 Platform API key. Sent as `Authorization: Token <api_key>`.                                                                                                   |
| api_base_url   | String | No       | `https://api.mem0.ai` | Mem0 Platform V3 API base URL.                                                                                                                                     |
| messages_field | String | Yes      | -                     | Input row field holding the messages payload. It must resolve to an array.                                                                                         |
| user_id_field  | String | No       | -                     | Input row field mapped to Mem0 `user_id`.                                                                                                                          |
| agent_id_field | String | No       | -                     | Input row field mapped to Mem0 `agent_id`.                                                                                                                         |
| app_id_field   | String | No       | -                     | Input row field mapped to Mem0 `app_id`.                                                                                                                           |
| run_id_field   | String | No       | -                     | Input row field mapped to Mem0 `run_id`.                                                                                                                           |
| metadata_field | String | No       | -                     | Input row field mapped to Mem0 `metadata`. It must resolve to a JSON object.                                                                                       |
| retry                        | Integer | No       | -                     | Maximum number of retry attempts for a failed request. For `IOException` failures the shared HTTP retryer counts the initial attempt toward this limit; for retryable HTTP responses (`408`, `429`, `5xx`) it is the maximum number of additional attempts. |
| retry_backoff_multiplier_ms  | Integer | No       | `100`                 | Retry-backoff interval in milliseconds used as the multiplier when a request fails.                                                                               |
| retry_backoff_max_ms         | Integer | No       | `10000`               | Maximum retry-backoff interval in milliseconds when a request fails.                                                                                              |
| common-options |        | No       | -                     | Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.                                        |

At least one of `user_id_field`, `agent_id_field`, `app_id_field` and `run_id_field` must be configured and non-empty for every row. The three `retry*` options are inherited from the shared HTTP sink options and apply to request failures.

## Configuration

```hocon
sink {
  Mem0 {
    api_key = "${MEM0_API_KEY}"
    messages_field = "messages"
    user_id_field = "user_id"
    api_base_url = "https://api.mem0.ai"
  }
}
```

`messages_field` must resolve to an array. At least one scope field among
`user_id_field`, `agent_id_field`, `app_id_field`, and `run_id_field` must be
configured and non-empty for each row. Optional `metadata_field` must resolve
to a JSON object.

The connector uses `POST /v3/memories/add/` with `Authorization: Token`,
`Content-Type: application/json`, and `Accept: application/json`. Delete,
self-hosted OSS endpoints, event polling, and a generic Mem0-compatible
protocol are outside Phase 1.

## Ready-To-Use Job Example

The following job is complete and runs as-is: it generates five rows with FakeSource and sends each row's `messages` array to the Mem0 Platform V3 add API. The API key is passed at run time with `-i`.

1. Add the connector to `${SEATUNNEL_HOME}/config/plugin_config` and install it:

```plugin_config
--seatunnel-connectors--
connector-fake
connector-mem0
--end--
```

```bash
sh bin/install-plugin.sh
```

2. Save the job below as `${SEATUNNEL_HOME}/config/fake-to-mem0.conf`:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 5
    schema = {
      fields {
        user_id = string
        messages = "array<string>"
      }
    }
  }
}

sink {
  Mem0 {
    api_key = "${MEM0_API_KEY}"
    messages_field = "messages"
    user_id_field = "user_id"
    api_base_url = "https://api.mem0.ai"
  }
}
```

3. Run the job:

```bash
sh bin/seatunnel.sh --config config/fake-to-mem0.conf -m local -i MEM0_API_KEY=m0-xxx
```

4. Check the result: when the job finishes, `Job Statistic Information` appears in the log, and every row is printed above it.

<ChangeLog />
