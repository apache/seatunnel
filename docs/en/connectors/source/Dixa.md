<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
 -->

import ChangeLog from '../changelog/connector-http-dixa.md';

# Dixa

Use `Dixa` in a SeaTunnel Zeta batch job to read conversation exports from the fixed Dixa Exports API. Install `connector-http-dixa` with the SeaTunnel plugin installer. Supply an export-enabled API token through the deployment's secret mechanism.

## Output

| Column | Type | Meaning |
| --- | --- | --- |
| `id` | BIGINT | Native conversation ID. |
| `updated_at` | BIGINT | Native update time as Unix milliseconds. |
| `record` | STRING | Complete native conversation object encoded as JSON. |

The JSON preserves nested data, unknown fields, nulls and numeric precision. Dixa documents `updated_at` as optional. A result without an exact millisecond value fails its window because it cannot be safely assigned to an update-time range.

## Source options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | String | yes | — | Dixa API token with export access. |
| `start_date` | String | yes | — | Inclusive UTC date or ISO instant with millisecond precision. |
| `end_date` | String | no | Current UTC midnight | Exclusive UTC date or ISO instant. The default is frozen when the scan starts. |
| `batch_size` | Integer | no | 31 | Nominal request window in days, from 1 to 31. |
| `max_response_bytes` | Integer | no | 16777216 | Independent wire and decoded response limits, from 1024 to 67108864 bytes. |
| `max_records_per_window` | Integer | no | 100000 | Maximum native array records per response, from 1 to 1000000. |
| `max_windows` | Integer | no | 10000 | Maximum completed or oversized window reads per scan, from 1 to 1000000. |
| `min_request_interval_ms` | Integer | no | 6000 | Minimum time between request starts in this job, from 0 to 60000 milliseconds. |
| `connect_timeout_ms` | Integer | no | 10000 | TCP connection timeout, from 100 to 300000 milliseconds. |
| `request_timeout_ms` | Integer | no | 30000 | Deadline for one request attempt, from 100 to 300000 milliseconds. |
| `operation_timeout_ms` | Integer | no | 120000 | Deadline for a window read, including pacing and retries. At least `request_timeout_ms` and at most 600000 milliseconds. |
| `max_retries` | Integer | no | 3 | Additional attempts for retryable reads, from 0 to 8. |
| `max_retry_delay_ms` | Integer | no | 60000 | Maximum accepted retry delay, from 250 to 600000 milliseconds. |
| `tls_trust_certificate` | String | no | — | Optional source-local PEM or base64 DER X.509 trust anchor. HTTPS hostname verification remains active. |

## Time windows and checkpoints

Choose a range with an inclusive start and an exclusive end. Date-only values are interpreted at UTC midnight, and ISO timestamps must have an explicit offset. Equal bounds produce an empty scan. Each request includes a one-millisecond lower overlap for the API's `updated_after` boundary. The reader assigns each result to a single logical window using its native `updated_at` field, and keeps the actual wire interval within Dixa's 31-day limit.

The source validates an entire bounded response before emitting its rows. HTTP 413 and oversized responses can narrow fresh windows and retain their unvisited right-hand intervals. A response that remains oversized for a one-millisecond window fails explicitly. The default six-second request-start cadence follows Dixa's documented ten conversation requests per minute per token. The pacing setting applies to this job and valid `Retry-After` delays remain subject to the retry budgets.

A checkpoint stores the original upper bound, the pending time window, and an exact row position. A partially emitted window is reread and must match its full saved fingerprint, including excluded boundary records. Restoring a terminal window needs no request. Restore with the same token, configured date range, and batch size. Start a new scan when rotating the token, and supply the next date range for each separate job. Dixa data can change between requests, so updated conversations can appear in later time windows.

## Example

```hocon
env { job.mode = "BATCH" }

source = [
  Dixa {
    token = ${DIXA_TOKEN}
    start_date = "2026-01-01"
    end_date = "2026-02-01"
    batch_size = 7
    result_table_name = "dixa_conversations"
  }
]

sink = [ Console { source_table_name = "dixa_conversations" } ]
```

[Dixa Exports API guide](https://docs.dixa.io/docs/exports-api-guide) · [Conversation export reference](https://docs.dixa.io/openapi/exports-api/get-v1-conversation-export)

<ChangeLog />
