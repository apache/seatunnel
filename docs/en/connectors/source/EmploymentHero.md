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

import ChangeLog from '../changelog/connector-http-employmenthero.md';

# EmploymentHero

## Description

Reads ten native Employment Hero v1 collections through the fixed `api.employmenthero.com` origin: `organisations`, `employees`, `leave_requests`, `employee_certifications`, `pay_details`, `teams`, `policies`, `certifications`, `custom_fields`, `employee_custom_fields`. All are selected by default. `resources` must be nonempty and distinct.

Organisation and employee dependencies are discovered through native list requests rather than constructing a Cartesian product of unrelated IDs. Discovery runs first in organisation/employee order, followed by the other selected collections in the order above. Dependencies not selected for output contribute only bounded identities. Employee-level certifications, pay details and custom fields use each discovered employee's actual organisation. Pay details is a paginated salary-history collection, not one current salary object. Returned record URLs are retained as data and never fetched. Only resource GETs and OAuth token POSTs are issued; the source does not mutate HR data.

Every selected native record is retained in full JSON, including nested fields, nulls and precise numbers. Full bounded scans have no date predicate or shared cross-job watermark. Native access permissions and subscription availability apply; a denied child read fails rather than silently skipping its data. See the [organisation](https://developer.employmenthero.com/api-references/organisation/get-organisations), [employee](https://developer.employmenthero.com/api-references/employee/get-employees) and [pay-detail](https://developer.employmenthero.com/api-references/pay-detail) contracts.

## Authentication

Obtain a consenting user's refresh-token seed through the provider's [OAuth flow](https://developer.employmenthero.com/api-references/authentication), including PKCE for the initial authorization. This connector performs refresh grants, not interactive consent. The native token host is fixed to `oauth.employmenthero.com`: grant_type/refresh_token are query parameters, while client_id/client_secret are a URL-encoded form body. It does not substitute Basic authentication. Data requests carry the acquired Bearer token only to the API host.

The reader caches the access token with its returned expiry and keeps the latest returned refresh token for subsequent renewals. The provider documents that the same refresh token can be reused, allowing restore to start from the original configured seed. Tokens are not checkpointed. If that provider guarantee changes or a seed is revoked, reauthorization is required. One unauthorized data read can force one renewal. Only explicit token throttling permits repeating a grant; unknown POST outcomes and malformed token responses fail without blind replay.

Connector diagnostics omit token URLs, credentials, provider error bodies and nested transport causes. Configuration and infrastructure access logs must still protect credentials, including the native query-carried refresh token.

Optional `organisation_ids` narrows organisation records and every organisation-dependent scan; `employee_ids` narrows employee records and employee-level children within those organisations. Both accept distinct UUIDs (up to 100000 each); empty means all. Selectors filter validated native records locally without changing native page traversal, so a fully excluded intermediate page still continues. They are part of the restore scope.

## Output

| Field | Type | Description |
| --- | --- | --- |
| resource | STRING | Native resource name. |
| organisation_id | STRING | Discovered owning organisation UUID; an organisation record uses its own id. |
| employee_id | STRING | Employee UUID for employee records and employee-level children; null otherwise. |
| id | STRING | Required native record UUID, retained in its returned spelling. |
| record | STRING | Complete returned record JSON; formatting may change. |

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `client_id` | string | Yes | `-` |
| `client_secret` | string | Yes | `-` |
| `refresh_token` | string | Yes | `-` |
| `resources` | list | No | `All ten resources below` |
| `organisation_ids` | list | No | `[]` (all accessible) |
| `employee_ids` | list | No | `[]` (all discovered) |
| `page_size` | int | No | `20` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_subjects` | int | No | `10000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

Credentials must be nonempty visible ASCII of at most 4096 characters. `page_size` ranges from 1 to 100 and is sent as native singular `item_per_page`; `page_index` starts at 1. The response must contain data.items and integral page_index/item_per_page/total_items/total_pages metadata. Page/size mismatches, negative totals, invalid zero-page responses, oversized pages and missing metadata fail before publishing any row from that page. Total pages governs traversal, so short/empty intermediate pages do not truncate the collection.

`max_pages_per_resource` limits each resource/parent traversal from 1 to 100000 pages; a returned total beyond the budget fails. `max_subjects` ranges from 1 to 100000 and bounds the combined distinct organisation IDs and organisation/employee pairs saved for discovery. Duplicate parent records remain visible if selected, but do not expand children repeatedly. The cap is checked for the whole page before output; exceeding it fails rather than truncates. `max_response_bytes` independently limits wire and decoded body bytes, from 1024 to 67108864.

Connect/attempt timeouts range from 100 to 300000 milliseconds. The whole-page deadline includes token acquisition, retry waits, reads, validation and fingerprinting; it is at least the attempt timeout and at most 600000 milliseconds. `max_retries` permits 0 to 8 additional eligible attempts. Data HTTP 408/429/500/502/503/504 and eligible transport failures can retry. Retry waits are bounded by the operation deadline and `max_retry_delay_ms` (250 to 600000). Redirects and invalid successful responses fail.

The optional trust anchor is one source-local inline PEM or Base64 DER X.509 certificate, at most 16384 characters. Hostname verification remains enabled for both fixed hosts; installation-wide trust is unchanged.

## Recovery and limits

One active reader scans the dependency graph; additional subtasks finish idle. State retains discovered UUID relationships, resource/parent position, numeric page/count, publication row and a canonical complete-page digest. It excludes records, URLs, access/refresh tokens, client secrets and trust certificates. Discovery for a page is committed only after that page's selected rows are fully published. Partial recovery verifies the complete raw page, including metadata and unselected dependency rows, before suffix output and discovery updates. Object-key reordering is accepted; changed content, array order or metadata fails.

Committed discovery, parent and page transitions resume without rereading completed parents/pages. Terminal restore makes no token or API request. The application ID, configured refresh-token seed, resource selection and page size must match; the same application's client secret may rotate. Checkpoint state grows only to the configured discovery bound and is copied independently for assignment/snapshots.

Provider lists are live data, not transaction snapshots. Access may include only the organisations authorized for the token, especially under SSO. This source covers the listed read direction and does not claim additional write endpoints or incremental CDC.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  EmploymentHero {
    client_id = ${EMPLOYMENTHERO_CLIENT_ID}
    client_secret = ${EMPLOYMENTHERO_CLIENT_SECRET}
    refresh_token = ${EMPLOYMENTHERO_REFRESH_TOKEN}
    resources = ["employees", "pay_details", "employee_custom_fields"]
    page_size = 20
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
