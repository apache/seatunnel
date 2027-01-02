import ChangeLog from '../changelog/connector-http-splunk.md';

# Http-Splunk Source Connector

## Description

The `Http-Splunk` connector allows batch reading data from Splunk REST API endpoints using an HTTP source pattern. It utilizes token-based authentication and supports synchronous search export endpoints via POST requests.

## Key Features

* HTTP-based ingestion from Splunk REST API (`/services/search/v2/jobs/export`)
* Token-based authentication via the `Authorization` header
* Form-urlencoded parameter mapping for search queries and output formats
* Fail-safe memory guard (`max_response_size_bytes`) to protect worker heap on large exports

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| url | String | Yes | - | Splunk REST API search export URL (`/services/search/v2/jobs/export`) |
| api_key | String | Yes | - | Splunk authentication token (e.g., `Splunk <token>`) |
| method | String | No | `POST` | HTTP request method |
| keep_params_as_form | Boolean | No | `true` | Keep parameters as form urlencoded |
| max_response_size_bytes | Long | No | `20971520` | Maximum allowed HTTP response size in bytes before failing fast, to avoid unbounded memory use on large exports. |
| params | Map | No | - | Request parameters such as `search` and `output_mode`. The option is not validated as required, but a `search` parameter is needed for a meaningful export; `output_mode` defaults to `json` when not set. |
| poll_interval_millis | int | No | - | Request interval in milliseconds for streaming jobs. |
| retry | int | No | - | Maximum retry count when the request throws `IOException`. |
| retry_backoff_multiplier_ms | int | No | `100` | Retry backoff multiplier in milliseconds. |
| retry_backoff_max_ms | int | No | `10000` | Maximum retry backoff in milliseconds. |
| json_filed_missed_return_null | boolean | No | `false` | Return `null` when a field configured in `json_field` is missing. |
| enable_multi_lines | boolean | No | `false` | Accepted but ignored: `SplunkSourceParameter` always enables multi-line splitting, regardless of this option. |
| connect_timeout_ms | int | No | `12000` | HTTP connection timeout in milliseconds. |
| socket_timeout_ms | int | No | `60000` | HTTP socket (read) timeout in milliseconds. |

> Note: do not pass the search query via `body`. The HTTP client wraps a non-empty `body` in `application/json`, which the Splunk export endpoint rejects; `search`/`output_mode` must be supplied as URL-encoded form fields through `params`.

## Example Configuration

```hocon
source {
  Splunk {
    url = "https://your-splunk-instance:8089/services/search/v2/jobs/export"
    api_key = "Splunk your_splunk_auth_token"
    method = "POST"
    keep_params_as_form = true
    max_response_size_bytes = 20971520
    params {
      search = "search index=_internal | head 10"
      output_mode = "json"
    }
    plugin_output = "splunk_data"
  }
}
```

## Large Exports & Memory Considerations

Splunk's export endpoint can return arbitrarily large result sets. Because this connector buffers the full response in memory and parses it via intermediate string representations, peak memory usage during an export is a multiple (roughly 2x–3x) of the raw response size. 

* **Default Limit:** The `max_response_size_bytes` option defaults to **20MB** (`20971520` bytes). 
* **Worker Heap Sizing:** Operators should ensure that worker container/JVM heaps are budgeted appropriately relative to this limit. If your searches return high volumes of data, narrow your search window using Splunk's `earliest`/`latest` parameters or a smaller `head` limit. 
* **Tuning:** Adjust `max_response_size_bytes` only after confirming your cluster worker has sufficient heap headroom to safely handle the memory multiplication factor of larger exports.

## Ready-To-Use Job Example

The following job is complete and runs as-is: it runs a Splunk search export (`index=_internal | head 10`) and prints every returned row to the SeaTunnel log.

1. Add the connector to `${SEATUNNEL_HOME}/config/plugin_config` and install it:

```plugin_config
--seatunnel-connectors--
connector-fake
connector-http-splunk
--end--
```

```bash
sh bin/install-plugin.sh
```

2. Save the job below as `${SEATUNNEL_HOME}/config/splunk-to-console.conf`:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Splunk {
    url = "https://your-splunk-instance:8089/services/search/v2/jobs/export"
    api_key = "Splunk your_splunk_auth_token"
    method = "POST"
    keep_params_as_form = true
    max_response_size_bytes = 20971520
    params {
      search = "search index=_internal | head 10"
      output_mode = "json"
    }
  }
}

sink {
  Console {}
}
```

3. Run the job:

```bash
sh bin/seatunnel.sh --config config/splunk-to-console.conf -m local
```

4. Check the result: when the job finishes, `Job Statistic Information` appears in the log, and every row is printed above it.

<ChangeLog />