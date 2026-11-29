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

import ChangeLog from '../changelog/connector-http-elasticemail.md';

# ElasticEmail

## Description

Reads nine native collections through the [Elastic Email REST API v4](https://elasticemail.com/developers/api-documentation/rest-api). The source makes read-only GET requests to the fixed `api.elasticemail.com` origin and sends the API key only in `X-ElasticEmail-ApiKey`. The key must have permission to read the selected resources. It does not follow URLs stored inside returned records.

The ordered default resources are `campaigns`, `contacts`, `events`, `files`, `inboundroute`, `lists`, `segments`, `statistics`, `templates`. `resources` must be nonempty and distinct. Campaigns, contacts, events, files, lists, segments and templates use native `limit`/`offset` arrays. A full raw page advances offset even when every event was excluded by local filtering. A short or empty raw page finishes that collection. Inbound routes returns one unpaged array; statistics returns one report object without pagination. Empty route arrays emit no rows; a valid empty statistics object is still the provider's report, not a fabricated row.

Only events use the half-open predicate `[start_date, end_date)` on `EventDate`. Native requests include the upper instant, which local filtering excludes, while retaining finer fractional response timestamps inside the interval. Configured dates require an offset and whole-second precision. An omitted upper freezes once at enumeration. Empty event windows skip events without skipping selected directories. Directories are read in full and are not filtered by their creation dates. Statistics uses its own inclusive native `from`/`to` bounds: `statistics_from` defaults to `start_date`; a lower bound after the frozen upper fails before any request rather than inventing an empty report. Equal report bounds still query the provider.

Templates requires explicit `scope_type = "Personal"` or `"Global"`; selecting the default nine resources therefore also requires that setting. Exactly that native `scopeType` is requested.

## Output

| Field | Type | Description |
| --- | --- | --- |
| resource | STRING | Selected native collection name. |
| id | STRING | Native identity metadata when present; nullable. |
| record_time | STRING | Events' EventDate normalized to UTC; null for other resources. |
| record | STRING | Complete returned record JSON, preserving nested/null fields and precise numbers. Formatting may change. |

Identity metadata is `Name` for campaigns, segments and templates; `Email` for contacts; `FileName` for files; `PublicId` for inbound routes; `PublicListID` for lists. Campaign Name and contact Email are required. Optional absent/null/blank identities remain null. Events and statistics have null identity: transaction/message IDs do not identify individual events. Duplicates, including different events for the same message, are retained.

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `api_key` | string | Yes | `-` |
| `start_date` | string | Yes | `-` |
| `resources` | list | No | All nine resources in the order below |
| `end_date` | string | No | `-` |
| `scope_type` | string | When templates is selected | `-` |
| `statistics_from` | string | No | `-` (uses start_date) |
| `page_size` | int | No | `100` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_rows_per_response` | int | No | `20000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

`page_size` ranges from 1 to 1000; it does not limit the unpaged route array or add pagination to statistics. `max_pages_per_resource` ranges from 1 to 100000. `max_rows_per_response` caps raw records independently, from 1 to 100000, including excluded events. Exceeding either limit fails rather than truncates. `max_response_bytes` independently caps wire and decoded body bytes from 1024 to 67108864.

Connect/attempt timeouts range from 100 to 300000 milliseconds. The operation timeout includes attempts, waits, validation and fingerprinting; it is at least the attempt timeout and at most 600000 milliseconds. `max_retries` is 0 to 8 additional attempts. Eligible transport failures and HTTP 408/429/500/502/503/504 can retry. Authentication failures, redirects, invalid successful responses and changed replay pages fail without blind replay. Retry waits are bounded by `max_retry_delay_ms` (250 to 600000) and the operation deadline. Neither credentials nor provider error bodies are included in source diagnostics.

The optional source-local trust anchor is a single inline PEM or Base64 DER X.509 certificate of at most 16384 characters. Hostname verification remains enabled; installation-wide trust and other connectors are unchanged.

## Recovery and limitations

One active reader scans the selected collections sequentially; additional subtasks finish idle. State contains the resource index, offset, accepted page count, published row position, frozen upper and complete raw-page digest. Partial replay validates the whole response, including filtered rows, before publishing the suffix. Object-key reordering is accepted; changed fields, array order or contents fail before the suffix. Committed resource/offset transitions resume without replaying completed work; terminal restore sends no HTTP request.

Restore requires the same API key, ordered resource selection, configured dates, statistics lower bound, template scope and page size. The key is scope-bound because changing it can change the account; raw keys, certificates and records are excluded from split state. Live offset lists are not transaction snapshots and may change between reads. Separate batch jobs have no shared incremental watermark; schedule explicit windows and handle overlap according to downstream requirements. Native account permissions and retention apply. Only the read direction is implemented.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  ElasticEmail {
    api_key = ${ELASTICEMAIL_API_KEY}
    resources = ["contacts", "events", "statistics", "templates"]
    scope_type = "Personal"
    start_date = "2026-11-01T00:00:00Z"
    end_date = "2026-11-15T00:00:00Z"
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
