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

import ChangeLog from '../changelog/connector-http-eventzilla.md';

# Eventzilla

## Description

Reads six native resource families from fixed `https://www.eventzillaapi.net/api/v2/` using the `x-api-key` header. Only GET requests are issued; credentials are excluded from URLs, returned URLs are not followed, and construction/enumeration/reader initialization make no eager account check. See the [official API reference](https://developer.eventzilla.net/).

| Resource | Path after /api/v2/ | Identity | Connector paging |
| --- | --- | --- | --- |
| events | events | numeric id | offset/limit |
| attendees | events/{event}/attendees | numeric id | Complete returned array |
| categories | categories | category string | Complete returned array |
| tickets | events/{event}/tickets | numeric id | Complete returned array |
| users | users | numeric id | offset/limit |
| transactions | events/{event}/transactions | transaction_ref string (fallback refno) | offset/limit |

All six are selected by default. Resources must be nonempty and distinct; their canonical order is the table order. Selecting attendees, tickets or transactions automatically discovers events even if events are not selected for output. Duplicate event records remain output when selected, but each distinct native event ID expands children once. No Cartesian product of unrelated configured IDs is used. Ticket output reads the native tickets array; the separate root-level donation collection is not an additional selected resource.

The current per-endpoint schemas declare offset/limit and pagination metadata for events, users and event transactions. The connector sends paging parameters to those endpoints. The attendee, ticket and category schemas declare their result arrays without those parameters; their complete returned arrays are read without invented paging or truncation to page_size. This follows the endpoint-specific contract; the API introduction's broader paging wording does not establish live-account behavior. If an unexpected pagination envelope on such an array declares more data, the connector fails explicitly rather than accepting a silently incomplete result. Metadata proving that the whole array was returned is accepted.

## Output

| Field | Type | Description |
| --- | --- | --- |
| resource | STRING | Resource family. |
| event_id | STRING | Event's own ID or discovered parent; null for categories/users. |
| id | STRING | Exact native numeric ID, category text or transaction reference. |
| record | STRING | Complete native record JSON, retaining nested/null fields and numeric precision. |

Numeric IDs are normalized exactly without conversion through double. Canonical decimal identities are limited to 128 characters, with precision/scale checks before exponent expansion. Parent path IDs additionally require canonical integers. Category and transaction reference values must be strings of at most 4096 characters; returned empty strings are preserved. Transactions use transaction_ref when present, falling back to refno only when transaction_ref is absent; an invalid present value fails. Identity columns do not establish uniqueness and records are not deduplicated by id or email. Returned nonnull event_id ownership must agree with the actual request parent. Context columns do not overwrite payload fields.

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `api_key` | string | Yes | `-` |
| `resources` | list | No | `All six resources below` |
| `page_size` | int | No | `100` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_events` | int | No | `10000` |
| `max_rows_per_response` | int | No | `20000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

The key must be nonempty visible ASCII, at most 4096 characters. page_size is a connector request budget from 1 to 100, not a claim about a provider-wide hard maximum. max_pages_per_resource ranges from 1 to 100000 for each paginated resource/event, including any final probe. max_events caps distinct discovered IDs from 1 to 100000. max_rows_per_response independently caps each raw result array from 1 to 100000; full-array endpoints may exceed page_size. All records, pagination and discovery limits are validated before a page's first row is published; limits fail rather than truncate.

A nonempty pagination array must contain exactly one object with integer offset, limit and total. Offset must match the request; a paginated response limit is positive and no greater than page_size; raw row count cannot exceed it or the remaining total. Continuation advances by the actual returned row count and uses total, so a smaller provider limit or short page does not skip records. Empty pages declaring remaining data fail. Missing/null/empty pagination uses the raw full-page/short-page rule: a full page continues, a short/empty page finishes. Required continuation beyond the page budget fails before that page is published. Parent discovery is committed only after selected page publication completes.

max_response_bytes independently caps compressed wire and decoded bodies from 1024 to 67108864 bytes. Connect/attempt timeouts are 100 to 300000 ms. Whole-page operation time includes attempts, retries, waits, parsing and fingerprinting, is at least request_timeout_ms and at most 600000 ms. Additional retries range from 0 to 8, with waits bounded by max_retry_delay_ms (250 to 600000 ms) and the remaining operation deadline. Eligible transport failures and HTTP 408/429/500/502/503/504 may retry. Authentication failures, redirects and malformed successful responses are not blindly replayed. Diagnostics omit secrets, provider bodies and nested transport causes.

The optional trust anchor is one source-local inline PEM or Base64 DER X.509 certificate, at most 16384 characters. Hostname verification remains enabled and global trust is unchanged.

## Recovery and limitations

One active reader scans resources and discovered event parents; additional subtasks finish idle. State stores scope hashes, resource/parent index, exact offset/page count, published row count, bounded event IDs and a digest of the whole raw response. It excludes credentials, raw records and certificates. Assignment and snapshots deep-copy event lists. Partial replay validates the entire response before suffix output, including unused root fields and pagination; object-key reordering is accepted, while changed content or array order fails. Completed discovery/parent/offset transitions are not replayed; terminal restoration sends no request.

Restore requires the same key, selected resource set and page_size. Live collections are not transaction snapshots and no cross-job shared watermark is provided. Account permissions, service availability, undocumented pagination behavior and real-account interoperability remain external validation constraints. Authored fixtures do not establish runtime acceptance.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  Eventzilla {
    api_key = ${EVENTZILLA_API_KEY}
    resources = ["events", "attendees", "tickets", "transactions"]
    page_size = 100
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
