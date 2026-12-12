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

import ChangeLog from '../changelog/connector-http-ezofficeinventory.md';

# EZOfficeInventory

## Description

Reads seventeen legacy resource families using the [official legacy API](https://ezo.io/ezofficeinventory/developers/). Only GET requests are sent to `https://<subdomain>.ezofficeinventory.com`, with the company access token in the native `token` header. Enable API access and generate the token in Settings > Integrations > API Integration. The separate v2 Bearer/.json API is not substituted for this protocol. Returned URLs and redirects are not followed, and initialization/enumeration make no eager authenticated request.

| Resource | Native path | Records | Required identity |
| --- | --- | --- | --- |
| inventories | /inventory.api | assets | identifier |
| assets | /assets.api | assets | identifier |
| checked_out_assets | /assets/filter.api | assets | identifier |
| asset_stocks | /stock_assets.api | assets | identifier |
| members | /members.api | members | id |
| locations | /locations/get_line_item_locations.api | locations | id |
| groups | /assets/classification_view.api | groups[*].group | id |
| subgroups | /groups/get_sub_groups.api | sub_groups | id |
| vendors | /assets/vendors.api | vendors[*].vendor | id |
| labels | /print_label_templates.api | print_label_templates | id |
| custom_fields | /assets/custom_attributes.api | custom_attributes | id |
| purchase_orders | /purchase_orders.api | purchase_orders | id |
| bundles | /bundles.api | bundles | - |
| carts | /baskets.api | baskets | - |
| inventory_histories | /inventory/{sequence_num}/history.api | history | - |
| asset_histories | /assets/{sequence_num}/history_paginate.api | history | - |
| asset_stock_histories | /stock_assets/{sequence_num}/history.api | history | - |

Resources must be nonempty and distinct; traversal uses the table order. The four item listings request image/document URLs, custom fields and document details; checked_out_assets also sends status=checked_out. Members/locations/vendors request custom fields, locations uses status=all, and groups requests document details. Groups/vendors unwrap each native group/vendor object without removing its unknown fields. No unverified filters or per_page parameter are added.

All three history selections discover the complete corresponding inventory/asset/stock list, even when the parent records are not selected for output. History paths use **sequence_num**, not the item's database ID or identifier. Distinct nonnegative integer sequence numbers are collected independently for each family; duplicate parent records remain output data when selected but expand history once per sequence. A selected history fails if a discovered parent lacks a valid sequence. Directory-only reads do not require this optional field. Data rows and histories are never deduplicated.

## Native pages and time scope

Native page starts at 1, with 25 records per directory page and 5 per history page. No configurable page size is sent. Full pages continue, short/empty pages finish. Full pages require a continuation within the page budget; reaching the limit fails before that page's output instead of silently truncating. Parent limits apply to the sum of distinct sequence numbers across all three families. This connector does not invent names for undocumented total-page metadata or use v2 pagination fields. Undocumented endpoint variations still require live-account validation.

`start_date` is a required UTC second-precision YYYY-MM-DDTHH:mm:ssZ **inclusive** history bound. Optional `end_date` is **exclusive** and must be after start. When omitted, the upper instant freezes once at enumeration and remains unchanged during recovery. Directory resources are not date-filtered. History filtering traverses all native pages without assuming timestamp order or stopping when one page contains old records.

Legacy history updated_at is timezone-less YYYY-MM-DD HH:mm:ss. `history_timezone` interprets it with a Java ZoneId, default UTC. Confirm this against the actual tenant's timestamp convention and configure the correct zone; the default is an explicit interpretation, not proof that every tenant emits UTC. Ambiguous or nonexistent daylight-saving local times fail instead of guessing an offset. The complete native timestamp remains unchanged in record. This is a bounded export, not a persistent cross-job incremental watermark.

## Output

| Column | Type | Meaning |
| --- | --- | --- |
| resource | STRING | Native resource family |
| parent_sequence_num | STRING | History parent sequence; null for directories |
| record_id | STRING | Required native identifier/id; null for families without a required key |
| record | STRING | Complete unmodified extracted native JSON object |

Identifier strings, precise numeric IDs, nested/null data, original units and unknown fields are preserved. Bundles, carts and histories do not acquire synthetic IDs; any optional ID remains in record. Numeric identities are bounded before exponent expansion. Invalid envelopes/wrappers/identities, history timestamps and discovery/row/byte limits fail a whole page before publishing its valid prefix.

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `api_key` | string | Yes | `-` |
| `subdomain` | string | Yes | `-` |
| `start_date` | string | Yes | `-` |
| `end_date` | string | No | `Frozen enumeration time` |
| `history_timezone` | string | No | `UTC` |
| `resources` | list | No | `All 17 resources` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_parents` | int | No | `10000` |
| `max_rows_per_response` | int | No | `20000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

`subdomain` is one lowercase DNS label, 1..63 ASCII letters/digits/hyphens, without leading/trailing hyphens, dots, scheme, port, path or userinfo. Tokens are nonempty printable ASCII, at most 4096 characters. No arbitrary API origin is accepted.

Page/parent/row limits are 1..100000, with the native 25/5 response maximum also enforced. Wire and decoded byte limits are independently 1024..67108864. Connect/request timeouts are 100..300000 ms; operation timeout covers read/retry/wait/validation, is at least request timeout and at most 600000 ms. Retry count is 0..8 and accepted wait cap 250..600000 ms. Eligible transient I/O or HTTP 408/429/500/502/503/504 may retry within both caps. Permanent status, redirects and invalid successful payloads fail without blind replay; excessive wait advice fails. UTF-8, JSON media/duplicate keys/nesting and gzip are checked.

Optional tls_trust_certificate supplies one source-local inline PEM or Base64 DER X.509 anchor, at most 16384 characters, retaining hostname verification. Cancellation closes the active socket. Credentials, provider bodies and trust material are excluded from connector error messages.

## Recovery

Copied checkpoints contain frozen upper scope, three parent lists, resource/parent/page/row position and a canonical complete-response digest. Credentials, certificates and original records are excluded. A restored partial page must match before its unpublished suffix is emitted; object-key reordering is allowed, changed prefix/suffix/order/length fails. Discovery is committed only after complete page publication. Completed discovery/parent/pages are not fetched again. Changed tenant/key/resources/time/zone and malformed progress fail before HTTP, and terminal restoration issues no request. These are checkpoint guarantees, not an atomic transaction across the remote API and every sink.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  EZOfficeInventory {
    api_key = ${EZO_API_KEY}
    subdomain = "your-company"
    start_date = "2024-02-01T00:00:00Z"
    end_date = "2024-03-01T00:00:00Z"
    history_timezone = "UTC"
    resources = ["assets", "asset_histories", "members"]
  }
}
sink { Console {} }
```

Compilation and runtime E2E are validated only in GitHub CI. Independent TLS fixtures do not prove real-account permissions, endpoint variants, timestamp conventions or live mutable-collection consistency.

<ChangeLog />
