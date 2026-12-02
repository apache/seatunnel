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

import ChangeLog from '../changelog/connector-http-devinai.md';

# DevinAI

The DevinAI source reads one resource from the Devin v3 organization API in a bounded job. Install
`connector-http-devinai` and set source parallelism to 1.

| Resource | Provider path under `/v3/organizations/{org_id}` | Entity ID |
| --- | --- | --- |
| `sessions` | `/sessions` | `session_id` |
| `sessions_insights` | `/sessions/insights` | `session_id` |
| `session_messages` | `/sessions/{devin_id}/messages` | `event_id` |
| `playbooks` | `/playbooks` | `playbook_id` |
| `secrets` | `/secrets` | `secret_id` |
| `knowledge_notes` | `/knowledge/notes` | `note_id` |

For `session_messages`, the source lists matching sessions and reads each conversation in the
API's chronological page order. It adds the `devin-` prefix to the HTTP path if needed.
`start_date` selects sessions by their creation time. All messages of a selected session are read.

| Column | Type | Description |
| --- | --- | --- |
| `entity_id` | STRING | Provider identity for the configured resource |
| `parent_id` | STRING | Original `session_id` for a message, null for other resources |
| `created_at` | BIGINT | Provider creation time in Unix seconds |
| `data` | STRING | Compact JSON preserving the provider record |

For `secrets`, `data` is restricted to the provider's scalar metadata fields `secret_id`,
`key`, `note`, `is_sensitive`, `created_by`, `created_at`, `secret_type`, `access_type`,
`updated_at` and `updated_by`. Access to session discussions and other records is governed by
the configured credential's permissions. Treat exported conversations, notes and metadata
according to your organization's data policy.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | Devin v3 `cog_` service user key or personal access token for the organization |
| `org_id` | string | yes | | Devin organization ID starting with `org-` |
| `resource` | string | yes | | One resource from the table above |
| `start_date` | string | no | | Inclusive ISO-8601 instant for the three session resources. Omit to read available history |
| `page_size` | int | no | 100 | Native `first` parameter, from 1 to 200 |
| `max_pages` | int | no | 10000 | Limit across accepted parent and output pages, from 1 to 100000 |
| `connect_timeout_ms` | int | no | 10000 | Per-attempt TCP connection timeout |
| `read_timeout_ms` | int | no | 30000 | Per-attempt socket read timeout |
| `request_deadline_ms` | int | no | 120000 | One page's total time budget across attempts and retries |
| `max_attempts` | int | no | 4 | Maximum total GET attempts, from 1 to 10 |
| `max_response_bytes` | int | no | 8388608 | Independent wire and decoded response byte caps |
| `tls_trust_certificate` | string | no | | Absolute worker path to optional PEM or DER trust anchors for this connector |

The source sends the credential as a Bearer header to `https://api.devin.ai` and verifies the
hostname. HTTP redirects are rejected. Grant the credential permission to read the organization
and the resources selected for each job. For session permissions, see the
[Devin authentication guide](https://docs.devin.ai/api-reference/authentication)
and [session messages API](https://docs.devin.ai/api-reference/v3/sessions/get-organizations-session-messages).

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DevinAI {
    org_id = "org-example"
    token = "${DEVIN_API_TOKEN}"
    resource = "session_messages"
    start_date = "2024-01-01T00:00:00Z"
  }
}
sink {
  Console {}
}
```

## Checkpoints

Checkpoints store cursor positions and offsets for the selected resource. The reader revalidates
a partially published output page and the active parent page before resuming. A changed page or
expired cursor fails the resume. A fresh job can replay rows, so use provider identities if your
sink needs deduplication. The API returns live data and a bounded read can observe changes between
pages. Keep the same organization, resource, creation bound, page size and page budget when
restoring. Credential rotation requires equivalent read access.

## Changelog

<ChangeLog />
