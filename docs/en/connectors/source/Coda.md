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

import ChangeLog from '../changelog/connector-http-coda.md';

# Coda

The `Coda` source reads the Superhuman Docs API, formerly Coda, at `https://coda.io/apis/v1`. Use a bounded batch with parallelism 1 and one resource. The API lists documents accessible to the token's user that the user has opened at least once. Resource visibility follows the token scope and the user's permissions. [API reference](https://coda.io/developers/apis/v1)

## Resources

| Resource | Scope |
| --- | --- |
| `docs` | Documents visible to the API. |
| `categories` | Available document categories. |
| `permissions` | Access control entries for each document. |
| `pages` | Pages in each document. |
| `tables` | Document tables and views available from the table list. |
| `formulas` | Named formulas in each document. |
| `controls` | Controls in each document. |
| `rows` | Rows for each discovered table and its document. |
| `content` | Plain-text content elements for each discovered page and its document. |

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | Yes | - | Coda API token for Bearer authentication. |
| `resource` | string | Yes | - | One of the nine resources above. |
| `row_value_format` | string | No | API default | Rows only. One of `simple`, `simpleWithArrays` or `rich`. Omit for the API's `simple` default. |
| `page_size` | int | No | API default | Initial page size, from 1 to 1,000. Requests for `docs` and `content` are capped at 100 and 500 respectively. `categories` has no page size. |
| `max_pages` | int | No | 10000 | Maximum total accepted pages across discovery and data, from 1 to 100,000. |
| `connect_timeout_ms` | int | No | 10000 | Connection timeout in milliseconds, from 1 to 120,000. |
| `read_timeout_ms` | int | No | 30000 | Socket read timeout in milliseconds, from 1 to 300,000. |
| `request_deadline_ms` | int | No | 60000 | Total time for one GET and its retries, from 1 to 300,000 milliseconds. |
| `max_attempts` | int | No | 4 | Total attempts for a retryable GET, from 1 to 10. |
| `max_response_bytes` | int | No | 8388608 | Independent compressed and decompressed response limits, from 1,024 to 33,554,432 bytes. |
| `tls_trust_certificate` | string | No | JVM trust | Optional absolute path to a PEM or DER trust certificate on the engine worker. Hostname verification always applies. |

## Output and recovery

All five columns are strings. `entity_id` is the resource ID or the category name. Standard content elements have a native ID. If an older or incomplete payload omits an ID, the source emits SQL null and preserves the element in its original position, including duplicates. `doc_id`, `table_id`, and `page_id` identify the applicable parent scope. `data` contains the complete returned JSON object, including cell values indexed by column IDs and any inline content. Page and record URLs remain values in the payload. The source only reads the supported API routes.

For nested lists, the reader walks available documents and their table or page inventories. Each continuation stays within the same API collection and sends only its opaque token. The provider may return fewer rows than the requested page size. Content can repeat and distinct scopes can contain equal IDs.

A checkpoint records an ordered page digest and the next raw row position in each active scope. Restore verifies each saved ancestor page before deriving its child scope. If a checkpointed page or read scope changes, the source fails before replaying from it. The API may return a slightly older document snapshot and a document can become inaccessible during a run. Checkpoint recovery cannot reconstruct data the provider no longer exposes. An inaccessible or deleted discovered resource fails the job.

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Coda {
    token = ${CODA_TOKEN}
    resource = "rows"
    row_value_format = "rich"
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
