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

import ChangeLog from "../changelog/connector-http-cj-affiliate.md";

# CJAffiliate

This bounded source reads advertiser commission events from the CJ Affiliate GraphQL API. Configure an advertiser company ID and a bearer token with permission to read the account. An inaccessible account can also return an empty list. [CJ Affiliate Commission Detail API](https://docs.cj.com/docs/adv-commissiondetail-api)

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | String | Yes | - | CJ bearer token. |
| `cid` | String | Yes | - | Advertiser company ID as a decimal string. |
| `start_date` | String | Yes | - | Inclusive ISO 8601 posting time with UTC offset and whole-second precision. |
| `end_date` | String | No | Scan creation time | Exclusive posting time using the same format. Omit to freeze the scan creation time. |
| `window_days` | Integer | No | 30 | Query window in UTC days, range 1–31. |
| `max_pages_per_window` | Integer | No | 10000 | Confirmed page cap per posting window including its last page, range 1–100000. |
| `max_pages_per_scan` | Integer | No | 100000 | Confirmed page cap per scan, range 1–1000000. |
| `connect_timeout_ms` | Integer | No | 10000 | TCP connect timeout in milliseconds, range 100–300000. |
| `request_timeout_ms` | Integer | No | 30000 | Deadline for an HTTPS attempt in milliseconds, range 100–300000. |
| `operation_timeout_ms` | Integer | No | 120000 | Deadline across one read and its retries, from `request_timeout_ms` to 600000 milliseconds. |
| `request_interval_ms` | Integer | No | 1600 | Minimum time between attempts per scan in milliseconds, range 0–60000. |
| `max_retries` | Integer | No | 3 | Additional attempts for transient read failures, range 0–8. |
| `max_retry_delay_ms` | Integer | No | 60000 | Maximum accepted retry delay in milliseconds, range 250–600000. |
| `max_response_bytes` | Integer | No | 16777216 | Byte cap before and after decompression, range 256–16777216. |
| `tls_trust_certificate` | String | No | - | Optional source-local PEM or base64 DER X.509 trust anchor. HTTPS hostname verification still applies. |

## Output

| Column | Type | Description |
| --- | --- | --- |
| `commission_id` | String | Native commission ID. |
| `advertiser_id` | String | Native advertiser company ID. |
| `posting_date` | String | UTC timestamp derived from the native posting date. |
| `original` | Boolean | Native flag distinguishing an original event from a correction. |
| `record` | String | JSON object containing the 49 advertiser commission fields requested by the source. |

The JSON preserves native decimal amount strings, timestamps and nulls. Events sharing an order ID remain separate, including negative corrections.

## Paging and recovery

The source sends read-only queries to `https://commissions.api.cj.com/query` and walks adjacent posting windows with inclusive starts and exclusive ends. Equal bounds complete without an API call. Reversed or future bounds fail. Each window starts without a cursor and ends when the API returns `payloadComplete`. A nonterminal page requires an advancing `maxCommissionId`.

One subtask reads the bounded scan in BATCH mode. Checkpoints keep the posting window, cursor, published row count and confirmed page fingerprint. Recovery with the same credential and query scope rereads a partially emitted page and fails if its fingerprint has changed. The API data can change during a scan. For independent jobs, configure the posting bounds and any overlap your downstream process needs.

## Example

```hocon
env {
  job.mode = "BATCH"
}

source {
  CJAffiliate {
    token = "${cj_token}"
    cid = "1234567"
    start_date = "2026-01-01T00:00:00Z"
    end_date = "2026-01-03T00:00:00Z"
  }
}

sink {
  Console {}
}
```

<ChangeLog />
