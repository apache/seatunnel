<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

import ChangeLog from '../changelog/connector-http-concord.md';

# Concord

The Concord source reads agreements and organization records using HTTPS GET. Use bounded batch mode with source parallelism 1. Set `env` to `api` for production or `uat` for sandbox. The API key from `token` goes in the `X-API-KEY` header for that environment. Concord issues separate keys for production and sandbox. [Concord API reference](https://api.doc.concordnow.com/)

## Resources

All paths are under `/api/rest/1`. Organization-scoped reads use a numeric ID discovered for the API key.

| Resource | GET path | Output |
| --- | --- | --- |
| `user_organizations` | `/user/me/organizations` | Visible organizations from the `organizations` array. |
| `agreements` | `/user/me/organizations/{organizationId}/agreements` | Agreement list items, identified by the provider's `uuid` field. |
| `organization` | `/organizations/{organizationId}` | The organization detail object. |
| `folders` | `/organizations/{organizationId}/folders` | The full folder tree, including its root. |
| `reports` | `/organizations/{organizationId}/reports` | Report objects from `reports`. |
| `tags` | `/tags?organizationId={organizationId}` | Tag objects in the requested organization. |
| `organization_members` | `/organizations/{organizationId}/members` | Member objects for the requested organization. |

Each row contains five STRING fields. `resource` names the resource, `record_id` holds its provider identity, `organization_id` identifies the queried organization, `environment` is `api` or `uat`, and `payload` is the full returned object encoded as JSON. A shared agreement can belong to a different owner, whose ID remains in `payload.organizationId`. Member IDs use `userOrganizationId` when present. A user fallback uses `user:<id>` and an invitation uses `invitation:<id>`.

Agreement requests include archived items by default. When `agreement_statuses` is omitted or empty, Concord's default stage selection applies and excludes `TRASHED` and `NEGO_INVITE`. Eligible stage names come from the Concord agreement documentation. This source reads list metadata and returns any attachment references as part of the native JSON payload. [Concord API reference](https://api.doc.concordnow.com/)

## Options

| Name | Type | Default | Description |
| --- | --- | --- | --- |
| `token` | String | Required | API key issued for this target environment. |
| `env` | String | Required | `api` selects `https://api.concordnow.com`. `uat` selects `https://uat.concordnow.com`. |
| `resources` | List of strings | All seven | Resource names from the table. Organization discovery is also performed to plan child reads. |
| `organization_ids` | List of strings | All visible organizations | Optional subset of visible positive Int64 organization IDs, in decimal. |
| `agreement_statuses` | List of strings | Server default | Optional list of distinct agreement stages. |
| `include_archived_agreements` | Boolean | `true` | Include archived agreements. Disable this option to request only inbox items. |
| `include_inactive_members` | Boolean | `false` | Include inactive organization members. |
| `include_member_invitations` | Boolean | `false` | Include pending organization member invitations. |
| `page_size` | Integer | `25` | Requested page size, 1–1,000. |
| `max_requests` | Integer | `10000` | Maximum committed provider responses, 1–20,000. |
| `max_attempts` | Integer | `4` | Maximum attempts per read, 1–6. |
| `min_request_interval_ms` | Integer | `100` | Minimum spacing after an HTTP attempt completes, 0–240,000 ms. |
| `request_timeout_ms` | Integer | `30000` | Per-response deadline including retries and decoding, 100–300,000 ms and greater than spacing. |
| `max_response_bytes` | Integer | `8388608` | Decoded response size limit, 1,024–33,554,432 bytes. |
| `trust_certificate` | String | JVM trust store | Optional worker-local PEM file to trust for this HTTPS client. Hostname verification remains active. |

## Pagination and recovery

Agreements and reports use numbered pages beginning at 0. Members use a numeric offset beginning at 0 and advance by the actual row count. The source validates the returned total and any native page or offset echo. A numbered page with a gap before the reported end, inconsistent totals, or repeated adjacent identities produces an error. Organization boundaries keep overlapping record IDs distinct.

The reader saves a deterministic organization worklist, page position and the fingerprint and row offset of any partially emitted response. A restored child read first checks the current organization IDs. Added or removed IDs in the selected scope stop the restore before more child rows are emitted. Restored partial pages require the same fingerprint before emission resumes. This detects changes to the checkpointed position. Concord inventory can still change during a scan.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Concord {
    token = "${CONCORD_API_KEY}"
    env = "uat"
    resources = ["user_organizations", "agreements", "reports"]
    organization_ids = ["69"]
    page_size = 25
  }
}
sink {
  Console {}
}
```

## Changelog

<ChangeLog />
