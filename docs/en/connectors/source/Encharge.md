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

import ChangeLog from '../changelog/connector-http-encharge.md';

# Encharge

## Description

Reads seven Encharge resource families through fixed `api.encharge.io/v1`: `people`, `accounts`, `account_tags`, `segments`, `fields`, `schemas`, `segment_people`. All seven are selected by default; `resources` must be nonempty and distinct. Authentication uses the native `X-Encharge-Token` header for the user's own account. The key is not sent in URLs or as Bearer authentication. Only GET requests are issued, and record-provided URLs are never fetched. See the [REST API documentation](https://docs.encharge.io/api-documentation) and its [ReDoc specification](https://app-encharge-resources.s3.amazonaws.com/redoc.html).

`people` reads `/people/all`; segment membership reads `/segments/{segmentId}/people`. Both use native limit/offset. Full raw arrays continue at the next offset; a short/empty array ends that traversal. Anonymous people do not need email/userId, and membership is not deduplicated by email. The same person can appear in different segments. Tags, segments, fields and schemas read unpaged arrays from tags/segments/items/objects respectively, without invented paging parameters.

Selecting segment_people automatically discovers segments even when segment records are not selected for output. Duplicate segment records remain visible if selected but expand children once. Distinct segment IDs have an explicit discovery cap, checked before page publication. Full native record JSON, nested/null values and numeric precision are retained. The separate segment_id column supplies membership context without overwriting a same-named payload field.

## Account view

`account_view = "public"` uses documented `/accounts/info` and returns its complete account metadata object. `"legacy"` explicitly selects the historical `/accounts` full-object contract. The latter is absent from the current public specification, requires compatible provider access and can return credentials such as apiKeys, writeKey or webhookSeed. Those returned fields are retained in the output when this view is selected; protect its downstream storage accordingly. Current legacy endpoint interoperability has not been verified against a live account. There is no automatic fallback between these views. Excluding accounts avoids either account read.

## Output

| Field | Type | Description |
| --- | --- | --- |
| resource | STRING | Selected resource family name. |
| id | STRING | Native record identity, with exact canonical decimal spelling for numeric IDs. |
| segment_id | STRING | Segment's own id or membership's discovered segment context; null for other resources. |
| record | STRING | Complete returned native record JSON; formatting may change. |

People and membership use string id; accounts uses numeric accountId; segments uses numeric id; tags uses tag; fields/schemas uses name. Text identities must be nonblank and at most 4096 characters. Numeric IDs are normalized exactly without conversion through double, including decimal/negative/zero values permitted by the number-shaped contract. Canonical identity/path strings are limited to 128 characters, with precision/scale checks before exponent expansion.

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `api_key` | string | Yes | `-` |
| `resources` | list | No | `All seven resources below` |
| `account_view` | string | No | `public` |
| `page_size` | int | No | `100` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_rows_per_response` | int | No | `20000` |
| `max_segments` | int | No | `10000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

The API key must be nonempty visible ASCII, at most 4096 characters. `page_size` is a connector budget of 1 to 100; it is not a claim about an undocumented provider maximum. It applies only to people arrays. `max_pages_per_resource` ranges from 1 to 100000 for each resource/segment and includes the final short/empty read. A full page requiring a continuation beyond the budget fails before publishing that page. `max_rows_per_response` independently caps every raw response from 1 to 100000 records; unpaged directories are not truncated to page_size. `max_segments` caps distinct discovered numeric IDs from 1 to 100000. Over-budget responses fail instead of truncating.

`max_response_bytes` independently limits compressed wire and decoded body bytes from 1024 to 67108864. Connect/attempt timeouts range from 100 to 300000 milliseconds; the whole-page timeout includes attempts, waits, validation and fingerprinting, is at least the attempt timeout and at most 600000 milliseconds. Additional retries range from 0 to 8. HTTP 408/429/500/502/503/504 and eligible transport failures can retry within `max_retry_delay_ms` (250 to 600000) and the total deadline. Authentication failures, redirects and invalid successful responses are not blindly replayed. Diagnostics omit credentials, provider bodies and nested transport causes.

The optional trust anchor is one source-local inline PEM or Base64 DER X.509 certificate of at most 16384 characters. Hostname verification remains enabled; installation-wide trust is unchanged.

## Recovery and limitations

One active reader scans selected resources and discovered segment parents; additional subtasks finish idle. State stores resource/parent index, numeric offset/page count, publication row, a complete-response digest and bounded canonical segment IDs. It excludes credentials, raw records and certificates. Segment discovery becomes visible in state only with the completed publication transition. Partial replay validates the whole raw response before suffix output; object-key reordering is accepted, while changed content, array order or envelope fields fail. Assignment/snapshots deep-copy identity lists.

Committed discovery, segment and offset transitions resume without replaying completed work. Terminal restore sends no HTTP request. Restore requires the same key, resources, account_view and page_size. Live lists are not transaction snapshots; this bounded source has no shared cross-job incremental watermark. Native account permissions and compatibility of the explicitly selected account view remain external constraints.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  Encharge {
    api_key = ${ENCHARGE_API_KEY}
    resources = ["people", "segments", "segment_people"]
    page_size = 100
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
