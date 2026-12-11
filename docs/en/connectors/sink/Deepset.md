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
import ChangeLog from '../changelog/connector-http-deepset.md';

# Deepset

The Deepset sink uploads rows as UTF-8 Markdown files to a Haystack Enterprise Platform workspace. Use sink parallelism 1 and a workspace API key that can read the workspace and create files. The overwrite and deduplicated modes also need permission to list files. [Upload File API](https://deepsetcloud.readme.io/reference/upload_file_api_v1_workspaces__workspace_name__files_post) · [File lookup API](https://deepsetcloud.readme.io/reference/list_files_api_v1_workspaces__workspace_name__files_get)

## Input

Provide a nonempty STRING document key and a STRING Markdown content column. Their default names are `document_key` and `content`. Every other column, including the key, becomes typed JSON metadata. This supports extracted content from other file types after upstream conversion. A source URL remains metadata. The sink only reads the configured workspace endpoints.

A document's deterministic name has the form `seatunnel-<digest>.md`, scoped by workspace ID, `file_namespace` and key. Use a separate stable namespace for each independent logical collection. The sink adds reserved metadata keys `seatunnel_document_id` and `seatunnel_document_fingerprint` to identify the document and its exact revision.

## Write modes

| Mode | Behavior |
| --- | --- |
| `APPEND` | Uses native `FAIL`. An existing file with the same key causes a conflict. |
| `APPEND_DEDUP` | Uses native `FAIL`. An existing file is accepted only when a complete lookup proves one owned file with the exact revision fingerprint and byte length. A revised document under the same key causes a conflict. |
| `KEEP` | Uses native `KEEP` and allows separate copies with the same name. An engine replay can create another copy. |
| `OVERWRITE` | Verifies that any existing match is a unique owned file. Leaves the same revision in place or writes the changed revision with the native overwrite mode. |

All modes accept INSERT. `OVERWRITE` also accepts UPDATE_AFTER for a full replacement document. DELETE, UPDATE_BEFORE and runtime changes to the bound input schema fail. The operation applies to one document key at a time. Keep overwrite namespaces exclusive to a single job. The provider's same-name overwrite has no conditional fencing against concurrent writers. [Native upload modes](https://deepsetcloud.readme.io/reference/synchronous-client)

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | Haystack Enterprise Platform API key. |
| `workspace` | string | yes | | Exact workspace name. |
| `file_namespace` | string | yes | | Stable identifier for the logical document collection. |
| `endpoint` | string | no | `https://api.cloud.deepset.ai` | HTTPS origin without an API path. The US cloud uses `https://api.us.deepset.ai`. |
| `trust_certificate` | string | conditional | | Worker-local X.509 PEM file required for custom HTTPS origins. |
| `document_key_field` | string | no | `document_key` | STRING column that identifies the document. |
| `content_field` | string | no | `content` | STRING column containing Markdown. |
| `write_mode` | enum | no | `APPEND_DEDUP` | One of the four modes above. |
| `max_document_bytes` | integer | no | `16777216` | Maximum UTF-8 bytes per document, from 1 to 200000000. |
| `max_metadata_bytes` | integer | no | `32766` | Maximum UTF-8 bytes per metadata object, from 256 to 32766. |
| `max_response_bytes` | integer | no | `1048576` | Maximum decoded bytes per HTTP response, from 1024 to 8388608. |
| `request_timeout_ms` | integer | no | `30000` | Deadline per HTTP operation including any read retries, from 100 to 300000 ms. |
| `max_read_attempts` | integer | no | `4` | Attempts per read, including the first, from 1 to 6. |

## Acknowledgements and recovery

An upload completes when the provider returns HTTP 201 and a valid file ID, or when deduplication confirms an exact existing revision. Indexing is asynchronous. Checkpoints keep the workspace identity and input scope. A restored writer verifies that the workspace ID is the same before its next write.

The connector retries only safe GET operations. A missing or ambiguous upload acknowledgement fails the task. Before restarting after an ambiguous result, reconcile the owned file in Haystack Enterprise Platform. Engine-level retries can replay input independently of the connector, and an overwrite has no provider guarantee that fences a delayed earlier write. For jobs using overwrite where an ambiguous result requires reconciliation, disable automatic job retries.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
  job.retry.times = 0
}
sink {
  Deepset {
    plugin_input = ["documents"]
    token = ${DEEPSET_TOKEN}
    workspace = "my-workspace"
    file_namespace = "product-documents"
    write_mode = "APPEND_DEDUP"
  }
}
```

## Changelog

<ChangeLog />
