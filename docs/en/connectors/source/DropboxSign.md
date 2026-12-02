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

import ChangeLog from '../changelog/connector-http-dropboxsign.md';

# DropboxSign

The DropboxSign source reads signature request or template metadata in a bounded job. Install
`connector-http-dropboxsign` and set source parallelism to 1.

| Resource | API path | Identity | Time field |
| --- | --- | --- | --- |
| `signature_requests` | `/v3/signature_request/list` | `signature_request_id` | `created_at` |
| `templates` | `/v3/template/list` | `template_id` | `updated_at` |

The connector uses the Dropbox Sign API key as the HTTP Basic username with an empty password.
Requests go to `https://api.hellosign.com`, with hostname validation and redirects disabled.

| Column | Type | Description |
| --- | --- | --- |
| `entity_id` | STRING | Native resource ID |
| `cursor_time` | BIGINT | The resource's time field in Unix seconds |
| `data` | STRING | Compact JSON preserving the provider record |

Document, signing and details URLs are returned as JSON values. The source reads the two lists
and never requests the resources referenced by those URLs.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | Dropbox Sign API key |
| `resource` | string | yes | | `signature_requests` or `templates` |
| `start_date` | string | yes | | Inclusive lower ISO-8601 instant |
| `end_date` | string | no | job start | Inclusive upper ISO-8601 instant, capped at job start |
| `page_size` | int | no | 20 | Requested items per page, from 1 to 100 |
| `max_pages` | int | no | 10000 | Maximum list pages, from 1 to 100000 |
| `connect_timeout_ms` | int | no | 10000 | Per-attempt TCP connection timeout |
| `read_timeout_ms` | int | no | 30000 | Per-attempt socket read timeout |
| `request_deadline_ms` | int | no | 120000 | Total time for a page, including rate-limit waits and retries |
| `max_attempts` | int | no | 4 | Maximum GET attempts per page, from 1 to 10 |
| `max_response_bytes` | int | no | 8388608 | Independent limits for wire and decoded bytes |
| `tls_trust_certificate` | string | no | | Absolute worker path to an optional PEM or DER trust anchor |

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DropboxSign {
    token = "${DROPBOX_SIGN_API_KEY}"
    resource = "signature_requests"
    start_date = "2025-01-01T00:00:00Z"
  }
}
sink {
  Console {}
}
```

## Filtering and recovery

Signature request enumeration uses the provider's inclusive UTC day search and filters returned
creation times to the exact configured interval. Dropbox Sign's search index can lag recent
changes. Template enumeration reads all pages visible to the credential and selects by
`updated_at`, including templates that were created before `start_date`.

Checkpoints freeze the effective end and save the page and row position. A resumed partial page
must match the checkpoint's contents and continuation before publication resumes. Keep the same
credential, resource, date and page options for recovery. List pages may change while the source
runs. See [Dropbox Sign search](https://developers.hellosign.com/api/manual-reference-pages/search)
and [authentication](https://developers.hellosign.com/api/api-reference-authentication).

## Change Log

<ChangeLog />
