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

import ChangeLog from '../changelog/connector-http-cursor.md';

# Cursor

The `Cursor` source reads the Team Admin API from `https://api.cursor.com` in a bounded batch at parallelism 1. Use a Team Admin key with the `admin:*` scope. The API authenticates with the key as the Basic username and an empty password. [Cursor Admin API](https://cursor.com/docs/account/teams/admin-api.md)

| Resource | Output |
| --- | --- |
| `members` | Team members, including the removal flag returned by the API. |
| `daily_usage` | Daily records for all team members with membership in the requested period, including inactive users. |
| `spend` | Each member's spending in the current subscription cycle. |
| `usage_events` | All returned usage events, including events with identical timestamps. |

## Options

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `token` | string | - | Required Team Admin API key. |
| `resource` | string | - | Required. One resource from the table above. |
| `start_date` | string | - | Required for the two dated resources. First UTC date in YYYY-MM-DD. |
| `end_date` | string | - | Optional inclusive UTC end date in YYYY-MM-DD, capped at job initialization time. |
| `previous_watermark_ms` | long | - | Optional millisecond watermark from a prior run of the same dated report. |
| `page_size` | int | 100 | Requested users or events per page, from 1 to 1,000. |
| `max_pages` | int | 10000 | Accepted page budget across the whole read, including empty pages, from 1 to 100,000. |
| `connect_timeout_ms` | int | 10000 | TCP connect timeout from 1 to 120,000 ms. |
| `read_timeout_ms` | int | 30000 | Socket read timeout from 1 to 300,000 ms. |
| `request_deadline_ms` | int | 120000 | Per-request time budget including retries, from 1 to 300,000 ms. |
| `max_attempts` | int | 4 | Number of read attempts, including the first, from 1 to 10. |
| `max_response_bytes` | int | 8388608 | Independent compressed and decompressed response bounds in bytes, from 1,024 to 33,554,432. |
| `tls_trust_certificate` | string | - | Absolute path to a PEM or DER trust certificate on the worker. The JVM trust store is used by default. |

## Output and recovery

`entity_id` is the encoded member ID for members and spend. For daily usage it is the numeric user ID rendered as a decimal string. Usage events have a null `entity_id`. Keep these native forms as provided by each endpoint. `user_email` is the email when present. `timestamp_ms` is the event time or daily record time in epoch milliseconds. `subscription_cycle_start_ms` is populated only for spend. `data` holds the complete JSON record. Spend values retain the provider's exact decimal cents.

Daily usage and usage events use contiguous UTC windows of up to 30 days, with inclusive millisecond endpoints and an upper bound frozen when the job begins. Spending always reads the current subscription cycle. Members and spend do not use date options. Daily pagination counts users, so one page can contain multiple rows per user. The two dated reports can include data aggregated hourly.

For a new incremental run, supply the watermark saved by the caller. Daily usage looks back two UTC days from the watermark's UTC date, and events look back 24 hours. `start_date` remains the lower bound. A lookback can repeat records. The connector keeps per-job progress in SeaTunnel checkpoints. Applications save watermarks between independent jobs.

Restore validates the active page, order and continuation before skipping rows, and retains the billing cycle recorded on earlier spend pages. A changed cycle fails explicitly. A finished split performs no requests. The API can change results between requests.

Reads use fixed endpoints and bounded retries. Rate limiting honors Retry-After. [Cursor API rate limits](https://cursor.com/docs/api.md#rate-limits)

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Cursor {
    token = ${CURSOR_ADMIN_KEY}
    resource = "usage_events"
    start_date = "2026-01-01"
    end_date = "2026-01-31"
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
