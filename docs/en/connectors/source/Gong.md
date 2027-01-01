import ChangeLog from '../changelog/connector-http-gong.md';

# Http-Gong

> Gong source connector

## Description

Reads call metadata from the Gong API (`GET /v2/calls`) for one explicit time
window. Built on `connector-http-base`. Batch mode only.

## Key Features

- [x] Batch
- [ ] Stream
- [ ] Exactly-once
- [ ] Column projection
- [ ] Parallelism

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| access_key | String | Yes | - | Gong access key. |
| access_key_secret | String | Yes | - | Gong access key secret. |
| from_date_time | String | Yes | - | Inclusive start of the call time window [from_date_time, to_date_time), ISO 8601, e.g. `2026-12-01T00:00:00Z`. |
| to_date_time | String | Yes | - | Exclusive end of the call time window [from_date_time, to_date_time), ISO 8601. Must be after `from_date_time`. |
| workspace_id | String | No | - | Optional Gong workspace id filter. |
| base_url | String | Yes | - | Required company-specific HTTPS Gong API base URL, e.g. `https://na-12345.api.gong.io` or `https://eu-12345.api.gong.io`. No default. |
| retry | Int | No | `3` | Max retries on HTTP 429 and 5xx. |
| retry_backoff_multiplier_ms | Int | No | `100` | Backoff multiplier in milliseconds. |
| retry_backoff_max_ms | Int | No | `10000` | Maximum backoff time in milliseconds. |

### access_key / access_key_secret
Gong access key and secret, sent as HTTP Basic authentication. The secret is
never logged by this connector.

### from_date_time / to_date_time
Explicit bounded window `[from_date_time, to_date_time)`: `from_date_time` is
inclusive and `to_date_time` is exclusive, so adjacent windows do not overlap.
Gong returns calls that started in this range.

### base_url

Required. Gong assigns a distinct HTTPS API base URL per company (for example
`https://na-12345.api.gong.io` or `https://eu-12345.api.gong.io`), so this connector has no default base URL and
rejects non-HTTPS URLs. Use the base URL issued for your company.

### retry
Max retries on HTTP 429 and 5xx (and, in the base client, IOExceptions).
Backoff doubles from `retry_backoff_multiplier_ms` up to `retry_backoff_max_ms`.
`Retry-After` is not honored. Every wire attempt, including cursor pages, status retries and automatic transport retries inside the HTTP client
and retries, is paced to at most 3 requests per second per loaded Gong reader class (shared classloader). It does not
coordinate across separate workers, processes, or classloaders, so it is not a process-global or distributed guarantee.

## Output columns

One row per call: `id`, `url`, `title`, `scheduled` (timestamp with time zone), `started`
(timestamp with time zone), `duration` (long, seconds), `primary_user_id`, `direction`,
`system`, `scope`, `media`, `language`, `workspace_id`, `sdr_disposition`,
`client_unique_id`, `custom_data`, `purpose`, `meeting_url`, `is_private`
(boolean). Other columns are STRING and can be null when Gong does not return
them.

## Example

```hocon
env {
  parallelism = 1
  job.mode = BATCH
}

source {
  Gong {
    access_key = "your-access-key"
    access_key_secret = "your-access-key-secret"
    base_url = "https://na-12345.api.gong.io"
    from_date_time = "2026-12-01T00:00:00Z"
    to_date_time = "2026-12-08T00:00:00Z"
    plugin_output = "gong_calls"
  }
}

sink {
  Console {
    plugin_input = "gong_calls"
  }
}
```

## Notes

Each run reads the window from the first page, following the `records.cursor`
value until Gong returns no cursor. After a failure, a restarted job re-reads
from the beginning and may emit rows that were already sent. Every row
includes the call `id`, which can assist an idempotent downstream sink in
deduplicating or upserting, but the connector provides no delivery guarantee.

<ChangeLog />
