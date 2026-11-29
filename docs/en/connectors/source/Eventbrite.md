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

import ChangeLog from '../changelog/connector-http-eventbrite.md';

# Eventbrite

## Description

Reads fourteen native resource families from fixed `https://www.eventbriteapi.com/v3/` using a personal token in `Authorization: Bearer`. Only GET requests are sent; credentials are excluded from URLs and record-provided URLs are never followed. Source construction, enumeration and reader initialization perform no eager account check. See the [official API reference](https://www.eventbrite.com/platform/new/api).

| Resource | Native path after /v3/ | Identity | Time predicate |
| --- | --- | --- | --- |
| organizations | users/me/organizations/ | id | created |
| events | organizations/{org}/events/ | id | changed |
| attendees | events/{event}/attendees/ | id | changed |
| categories | categories/ | id | - |
| formats | formats/ | id | - |
| orders | organizations/{org}/orders/ | id | changed |
| organizations_members | organizations/{org}/members/ | user_id | - |
| organizations_roles | organizations/{org}/roles/ | id | - |
| default_questions | events/{event}/canned_questions/ | id | - |
| custom_questions | events/{event}/questions/ | id | - |
| ticket_buyer_settings | events/{event}/ticket_buyer_settings/ | null | - |
| ticket_classes | events/{event}/ticket_classes/ | id | - |
| available_ticket_classes | events/{event}/ticket_classes/for_sale/ | optional id | - |
| venues | organizations/{org}/venues/ | id | - |

All resources are selected by default. `resources` must be nonempty and distinct. Selecting an organization-owned family automatically discovers organizations; selecting event-owned families also discovers their events. Discovery reads complete parent lists independently of the output time window, so an older event does not hide a newer attendee. Duplicate parent records remain visible if selected, but expand children once per distinct ownership pair. The combined distinct organization and organization/event counts are bounded by max_subjects. Question lists use their native endpoints; default_questions additionally sends required include_all=true.

## Time window and output

`start_date` and explicit `end_date` use exact UTC whole-second strings such as `2024-02-29T00:00:00Z`. End before start is invalid; equal bounds produce no dated output. When omitted, the upper bound freezes once when the scan is enumerated and remains unchanged on restore. Four dated families use a half-open [start_date, end_date) output window. Organization created values without a zone are interpreted as UTC; other response timestamps require an offset. Fractional response seconds are preserved. Native changed_since is sent only for attendees and orders; the connector does not invent an end-date API parameter. Undated directories/settings remain full reads even with an empty output window. A selection containing only dated resources with an empty window performs no HTTP requests.

| Field | Type | Description |
| --- | --- | --- |
| resource | STRING | Selected resource family. |
| organization_id | STRING | Organization's own id or discovered parent; null for global directories. |
| event_id | STRING | Event's own id, discovered event parent or order event_id when present; otherwise null. |
| id | STRING | Native identity; nullable for settings and available ticket classes. |
| record_time | STRING | Selected dated resource's normalized UTC timestamp; otherwise null. |
| record | STRING | Complete native record JSON, retaining nested values, nulls and numeric precision. |

Identity strings are nonblank and limited to 4096 characters. Parent path IDs are restricted to 1 to 256 ASCII letters, digits, underscores or hyphens. Settings are one root object with no invented identity. A missing/null/blank available ticket identity becomes null; nontext identities fail. Metadata columns do not overwrite payload fields. Known parent ownership fields must agree with the discovered request parent.

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `private_token` | string | Yes | `-` |
| `start_date` | string | Yes | `-` |
| `resources` | list | No | `All fourteen resources below` |
| `end_date` | string | No | `Frozen enumeration time` |
| `page_size` | int | No | `50` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_rows_per_response` | int | No | `20000` |
| `max_subjects` | int | No | `10000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

The personal token must be nonempty visible ASCII of at most 4096 characters. page_size is a connector budget from 1 to 200, sent only to the documented organization event-list endpoint; this is not a claim about a provider-wide maximum. Other endpoints receive no invented page-size parameter. max_pages_per_resource is 1 to 100000 per resource/parent, including a final probe. max_rows_per_response caps every raw response independently at 1 to 100000. max_subjects is 1 to 100000 combined distinct organization IDs and organization/event pairs. Responses exceeding limits fail before their page is published instead of being truncated.

Native pagination.has_more_items is authoritative. A terminal false finishes even when a continuation remains present. A true value requires a nonempty visible ASCII continuation of at most 4096 characters; opaque reserved characters are encoded as one query value. Empty and short pages still continue when the flag is true. Repeated continuation hashes and malformed optional numeric pagination metadata fail. A page requiring continuation beyond the page budget fails before publishing that page. Settings are not paginated.

max_response_bytes separately caps compressed wire and decoded bodies from 1024 to 67108864 bytes. Connect/attempt timeouts range from 100 to 300000 ms. The whole-page operation timeout includes retries, waits, parsing and fingerprinting, is at least request_timeout_ms and at most 600000 ms. Additional retries range from 0 to 8; eligible transport failures and HTTP 408/429/500/502/503/504 can retry within the whole-page deadline and max_retry_delay_ms (250 to 600000 ms). Authentication failures, redirects and malformed successful responses are not blindly retried. Diagnostics omit credentials, provider bodies and nested transport causes. Optional trust is one source-local inline PEM or Base64 DER X.509 certificate, at most 16384 characters; hostname verification remains enabled and global trust is unchanged.

## Recovery and limitations

One active reader traverses resources and discovered parents; additional subtasks finish idle. Checkpoints save frozen bounds, resource/parent position, bounded parent IDs, cursor/page count, committed cursor hashes, publication row and a digest of the complete raw response. They exclude credentials, raw records and certificates, but retain the current opaque pagination cursor. Parent discovery commits only after that page's selected rows finish publication. Assignment and snapshot copies isolate lists and cursor history.

Partial-page restore validates all raw records and pagination before publishing the remaining suffix. Object-key reordering is accepted; changes to already emitted, unpublished or time-excluded records, array order or pagination fail rather than silently shifting the resume position. Committed discovery/parent/cursor transitions resume without replay; terminal restoration sends no HTTP request. Restore requires the same credential, selected resource order, start_date, explicit/implicit end choice and page_size. Live provider collections are not transaction snapshots, and this bounded source does not provide a cross-job incremental watermark. Account permissions and current provider service availability remain external constraints. Real-account interoperability and runtime behavior must be validated separately from authored container fixtures.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  Eventbrite {
    private_token = ${EVENTBRITE_PRIVATE_TOKEN}
    start_date = "2024-02-29T00:00:00Z"
    end_date = "2024-03-01T00:00:00Z"
    resources = ["events", "attendees", "orders"]
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
