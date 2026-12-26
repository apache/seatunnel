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

import ChangeLog from '../changelog/connector-http-drift.md';

# Drift

## Description

Reads Drift accounts, recent conversations, organization users, contacts for one email, and messages for conversations returned by the list API. Select the resources you need. Each selected resource uses its native pagination contract. Selecting messages starts an independent conversation traversal, even if conversations are also selected.

| Resource | Required scope | Identity |
|----------|----------------|----------|
| accounts | `account_read` | Native `accountId` string. |
| conversations | `conversation_read` | Native conversation ID. |
| users | `user_read` | Native user ID. |
| contacts | `contact_read` | Native contact ID. Several contacts can share the configured email. |
| messages | `conversation_read` | Native message ID. The conversation ID is output separately. |

Configure a Drift app or OAuth access token with the necessary scopes. The app manages token authorization and renewal. Account, user, contact, and message requests use `driftapi.com`. The conversation listing uses `api.drift.com`. See the [Drift authentication guide](https://devdocs.drift.com/docs/authentication-and-scopes) and [conversation export guide](https://devdocs.drift.com/docs/how-to-export-conversations-from-drift).

## Output

| Field | Type | Description |
|-------|------|-------------|
| resource | STRING | Selected resource name. |
| id | STRING | Native account identifier or exact decimal rendering of a native 64-bit ID. |
| conversation_id | BIGINT | Parent conversation ID for messages. Null for other resources. |
| record | STRING | Complete response record as JSON. Formatting may differ from the service response. |

## Options

| Name | Type | Required | Default | Description |
|------|------|----------|---------|-------------|
| token | string | Yes | - | Drift app or OAuth access token sent as Bearer authentication. |
| contact_email | string | For contacts | - | Email to look up when `contacts` is selected. |
| resources | list | No | `[accounts, conversations, users, contacts, messages]` | Nonempty ordered selection of distinct resource names. The default selection requires `contact_email`. |
| account_page_size | int | No | 10 | Account page size, from 1 to 65. |
| conversation_page_size | int | No | 25 | Conversation and hidden parent page size, from 1 to 100. |
| max_pages_per_resource | int | No | 10000 | Maximum pages for each selected list, parent list, or individual message conversation, from 1 to 10,000. |
| max_message_conversations | int | No | 100000 | Maximum conversations traversed to read messages, from 1 to 1,000,000. |
| max_rows_per_response | int | No | 20000 | Connector limit for records per response, from 1 to 100,000. Native page limits also apply. |
| min_request_interval_ms | int | No | 100 | Minimum time between request attempts by this reader, across the two Drift API hosts. Range is 0 to 60,000 milliseconds. |
| max_response_bytes | int | No | 16777216 | Independent wire and decoded byte limit per HTTP response, from 1,024 to 67,108,864. |
| connect_timeout_ms | int | No | 10000 | TCP connect timeout, from 100 to 300,000 milliseconds. |
| request_timeout_ms | int | No | 30000 | Deadline per HTTPS attempt, from 100 to 300,000 milliseconds. |
| operation_timeout_ms | int | No | 120000 | Total read deadline including waits and retries, from the request timeout to 600,000 milliseconds. |
| max_retries | int | No | 3 | Additional attempts for retryable reads, from 0 to 8. |
| max_retry_delay_ms | int | No | 60000 | Maximum accepted retry delay, from 250 to 600,000 milliseconds. |
| tls_trust_certificate | string | No | JVM trust store | Optional inline PEM or Base64 DER X.509 trust anchor. Hostname verification stays enabled. |
| common-options |  | No |  | [Source common options](../common-options/source-common-options.md). |

The source runs as one bounded split. A checkpoint preserves native cursor progress and the current conversation for messages. Restore requires the same token, resource order, contact filter and page sizes. A partially emitted page is reread and verified, and a pending message partition also verifies the parent page. A changed page fails recovery. Provider lists can change during a scan. Each job starts from the current service listing and remains subject to Drift's visibility limits for recent conversations and email lookup. Document and attachment metadata stay in the raw record.

## Example

```hocon
env {
  job.mode = "BATCH"
  shade.options = ["contact_email"]
}
source {
  Drift {
    token = ${DRIFT_TOKEN}
    resources = ["accounts", "conversations", "users", "contacts", "messages"]
    contact_email = "customer@example.com"
  }
}
sink {
  Console {}
}
```

## Changelog

<ChangeLog />
