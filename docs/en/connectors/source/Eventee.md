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

import ChangeLog from '../changelog/connector-http-eventee.md';

# Eventee

## Description

Reads nine Eventee families through the current [official API](https://docs.eventee.com/), whose [OpenAPI specification](https://docs.eventee.com/openapi.yaml) declares fixed `https://eventee.com/public/api/v1/`. The event-specific `api_token` is sent only in `Authorization: Bearer`; it identifies one event, so no event ID is required. Only read-only GET requests with JSON headers are issued. Record-provided URLs are never visited, and construction, enumeration and reader initialization make no eager remote check.

The seven program families `halls`, `days`, `lectures`, `speakers`, `workshops`, `pauses`, `tracks` share one native `/content` response. The connector reads it once and publishes only selected arrays in the order listed. `partners` and `participants` use their own root-array endpoints. All nine are selected by default. Resources must be nonempty and distinct; input order does not change the canonical output/recovery order. Only required response groups are fetched. These endpoints are unpaged: no invented page, offset, event or time parameters, extra empty probes or local truncation are used.

## Output

| Field | Type | Description |
| --- | --- | --- |
| resource | STRING | Selected family name. |
| id | STRING | Exact native numeric id, or the participant's email identity. |
| record | STRING | Complete returned JSON record, including nested/null fields and native numeric precision. |

The eight numeric-identity families use `id`, normalized exactly without a double conversion. Canonical decimal strings are limited to 128 characters; precision/scale bounds are checked before expanding exponents. Participants use nonblank string `email` of at most 4096 characters, including the provider's anonymous/deleted-account placeholders without an @ character. No email-format validation, contactability assumption or email-based deduplication is applied. Native participant id, role, tickets, check-in and other fields remain in record. Duplicate records remain data.

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `api_token` | string | Yes | `-` |
| `resources` | list | No | `All nine resources below` |
| `max_rows_per_response` | int | No | `20000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

The event token must be nonempty visible ASCII, at most 4096 characters. `max_rows_per_response` ranges from 1 to 100000. It limits the combined raw rows of all selected content arrays in one response, rather than multiplying the limit by the number of families; each independent root array has the same cap. Selected arrays/records are validated before any prefix of that group can be published. Unselected content fields are not projected into rows but remain part of the complete-response recovery fingerprint.

`max_response_bytes` independently caps compressed wire and decoded bodies from 1024 to 67108864 bytes. Connect and attempt timeouts range from 100 to 300000 ms. The whole-response operation timeout includes attempts, retries, waits, parsing and fingerprinting, is at least request_timeout_ms and at most 600000 ms. Additional retries range from 0 to 8, with accepted waits bounded by max_retry_delay_ms (250 to 600000 ms) and the remaining operation time.

The native quota is 200 requests/minute. The provider documents exhaustion as HTTP 400 with X-RateLimit-Remaining: 0. Only a 400 carrying exactly one such zero header is treated as exhaustion and waits at least 60000 ms before retrying; ordinary 400 errors are not blindly retried. Eligible transport failures and HTTP 408/429/500/502/503/504 also use bounded retry handling. Invalid successful JSON, authentication failures and redirects fail without blind replay. Diagnostics omit credentials, provider bodies and nested transport causes. Reducing a retry/operation budget below a required provider wait causes an explicit failure.

Optional trust is one source-local inline PEM or Base64 DER X.509 certificate, at most 16384 characters. Hostname verification remains enabled and installation-wide trust is unchanged.

## Recovery and limitations

One active reader scans at most three response groups; additional subtasks finish idle. A checkpoint stores credential/resource scope hashes, the group index, published row count and a canonical digest of the entire raw response. It excludes tokens, records and certificates. Assignment/snapshots copy publication state. The completed group advances atomically with its last selected record; empty groups also advance without an invented probe.

Partial restore validates the complete response before emitting the suffix, including changes in unselected arrays and additional envelope metadata. Object-key reordering is accepted; changed content or array order fails. Group-relative publication offsets remain exact across selected content-array boundaries. Completed groups are not fetched again, and terminal restore issues zero requests. Restoration requires the same event token and selected resource set. Live event data is not a transaction snapshot; this bounded source provides no shared cross-job incremental watermark. Real-account interoperability and runtime behavior require validation beyond authored container fixtures.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  Eventee {
    api_token = ${EVENTEE_API_TOKEN}
    resources = ["halls", "days", "lectures", "participants"]
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
