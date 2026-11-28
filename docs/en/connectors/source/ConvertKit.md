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

import ChangeLog from "../changelog/connector-http-convertkit.md";

# ConvertKit

This bounded BATCH source reads creator data from the Kit V4 API at `api.kit.com`. It supports `forms`, `sequences`, `tags`, `subscribers`, `broadcasts`, `form_subscribers`, `sequence_subscribers`, `tag_subscribers`, `current_account`, `custom_fields`, `purchases`, `segments`, and `email_templates`. [Kit API V4](https://developers.kit.com/api-reference/overview)

## Options

| Name | Type | Default | Description |
| --- | --- | --- | --- |
| `auth_type` | String | api_key | Set `api_key` for a Kit V4 key or `oauth` for a bearer access token. |
| `token` | String | - | Kit V4 API key or OAuth access token, selected by `auth_type`. Provide exactly one of `token` and `token_file`. |
| `token_file` | String | - | Absolute path to a read-only externally rotated OAuth access token file. Requires `oauth` and `account_id`. |
| `account_id` | String | - | Expected Kit account ID as a positive decimal string. Required with `token_file`. |
| `resources` | List of strings | [] | Selected resources. Empty selects all thirteen, including the OAuth-only `purchases` resource. |
| `start_date` | String | - | Optional `yyyy-MM-dd` lower filter for subscriber-related resources. |
| `end_date` | String | - | Optional `yyyy-MM-dd` upper filter for subscriber-related resources. |
| `page_size` | Integer | 500 | Requested list page size, range 1–1000. |
| `max_pages_per_collection` | Integer | 10000 | Confirmed page limit per pagination chain, range 1–100000. |
| `max_pages_per_scan` | Integer | 100000 | Total accepted data pages including parent discovery, range 1–1000000. |
| `connect_timeout_ms` | Integer | 10000 | TCP connect timeout in milliseconds, range 100–300000. |
| `request_timeout_ms` | Integer | 30000 | Deadline for one HTTPS attempt in milliseconds, range 100–300000. |
| `operation_timeout_ms` | Integer | 180000 | Deadline for a read, its account checks and retries, from `request_timeout_ms` to 600000 milliseconds. |
| `request_interval_ms` | Integer | 550 | Minimum spacing between attempts in milliseconds, range 0–60000. |
| `max_retries` | Integer | 3 | Additional attempts for transient reads, range 0–8. |
| `max_retry_delay_ms` | Integer | 120000 | Accepted throttle or backoff delay in milliseconds, range 250–600000. |
| `max_response_bytes` | Integer | 8388608 | Byte limit before and after decompression, range 256–16777216. |
| `tls_trust_certificate` | String | - | Optional source-local PEM or base64 DER X.509 trust anchor. HTTPS hostname verification still applies. |

## Authentication

A personal Kit V4 key uses `X-Kit-Api-Key`. Select a subset of resources that excludes `purchases` when using a key. OAuth uses `Authorization: Bearer` and can read all thirteen resources. [Kit API authentication](https://developers.kit.com/api-reference/authentication)

Provide a current OAuth access token in `token`, or mount an externally maintained access token file at the same absolute path on every eligible worker and set `token_file` and `account_id`. The credential manager retains the OAuth refresh credential and atomically replaces the worker-readable file with one access token, optionally followed by a newline. The source reads the file before each logical request and validates the account when the token changes. After a 401 it retries once if a different access token has become available and belongs to the expected account. The source uses read-only API calls. Your external credential manager handles obtaining, refreshing and storing single-use Kit refresh credentials. [Kit OAuth refresh flow](https://developers.kit.com/api-reference/oauth-refresh-token-flow)

The source paces HTTPS attempts per scan. A throttled read without a delay header waits 60 seconds before retrying within the operation budget. [Kit rate limits](https://developers.kit.com/api-reference/rate-limits)

## Output and recovery

The output columns are `resource` (String), `id` (String), `parent_id` (nullable String), and `record` (String containing native JSON). Association rows share the numeric subscriber ID with the subscriber record and carry a form, sequence, or tag ID as `parent_id`. The current account record preserves both the native account and user objects.

The source forwards date filters as `updated_after` and `updated_before` for subscribers, `added_after` and `added_before` for form and sequence subscribers, and `tagged_after` and `tagged_before` for tag subscribers. Kit applies the date semantics. Independent jobs can reuse a date filter or choose an overlapping date interval.

Each list follows the provider's current cursor until the response reports completion. A single reader walks the selected resources. Checkpoints bind the selection, date filters, page size and credential scope. An association resumes only after the saved parent page matches. The source rereads a partially emitted page and verifies the row and continuation fingerprint before publishing its suffix. Kit data can change during the scan.

## Example

```hocon
env {
  job.mode = "BATCH"
}

source {
  ConvertKit {
    auth_type = "api_key"
    token = "${kit_key}"
    resources = ["forms", "form_subscribers", "subscribers"]
    start_date = "2026-01-01"
  }
}

sink {
  Console {}
}
```

<ChangeLog />
