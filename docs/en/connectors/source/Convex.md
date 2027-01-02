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

import ChangeLog from '../changelog/connector-http-convex.md';

# Convex Source

Reads Convex documents and change records with a single SeaTunnel Zeta scan. The deployment must
enable streaming export and the deployment key must have permission to view data.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| deployment_url | string | Yes | | HTTPS deployment origin, such as `https://example.convex.cloud`. |
| token | string | Yes | | Convex deployment access key. Use secret injection. |
| allow_self_hosted | boolean | No | false | Permit the configured HTTPS origin outside `*.convex.cloud:443`. |
| trust_certificate | string | No | | Worker-local X.509 CA PEM file. Standard JVM trust is used when omitted. |
| read_mode | enum | No | SNAPSHOT | `SNAPSHOT`, `SNAPSHOT_AND_DELTAS`, or `STREAMING`. |
| component_paths | list | No | [] | All components by default. An empty string within the list selects the root component. |
| table_names | list | No | [] | Exact table names within the selected components. Empty selects all visible tables. |
| start_cursor | long | No | | Exclusive Convex delta timestamp in nanoseconds. Accepted in delta modes. Zero is valid. |
| max_pages | int | No | 4096 | Page limit per snapshot or delta catch-up interval. Allowed range 1–20000. |
| poll_interval_ms | int | No | 1000 | Minimum wait after reaching the current end in streaming mode. |
| request_timeout_ms | int | No | 30000 | Deadline in milliseconds for one page, including retry and parsing. |
| min_request_interval_ms | int | No | 100 | Minimum milliseconds between completion of one attempt and the next. Must be less than the request deadline. |
| max_attempts | int | No | 4 | Attempts per read, including the first. Allowed range 1–6. |
| max_response_bytes | int | No | 8388608 | Decoded response cap in bytes. Allowed range 1024–33554432. |

## Records and recovery

| Column | SeaTunnel type | Value |
| --- | --- | --- |
| component | STRING | Convex component path. An empty string represents the root. |
| table_name | STRING | Table name. |
| document_id | STRING | Native Convex document ID. |
| change_timestamp_ns | BIGINT | Native document timestamp. |
| operation | STRING | `SNAPSHOT`, `UPSERT`, or `DELETE`. |
| payload | STRING | Complete provider JSON record, including native metadata. |

Snapshot rows have the SeaTunnel row kind `INSERT`. Delta upserts have `UPDATE_AFTER`. Tombstones
have `DELETE` and may contain only the document identity and export metadata. Payload values use the
provider's clean JSON representation. For example, native Int64 values are strings inside the
payload. The envelope timestamp and the connector's saved delta cursor retain all 64 bits.

`SNAPSHOT_AND_DELTAS` reads a pinned snapshot followed by changes until the provider reports its
current end. `STREAMING` follows new changes and should be used with a streaming job. Setting
`start_cursor` skips the snapshot and starts strictly after that position. The selected table set
is fixed at discovery. Rescan to discover newly created tables.

A checkpoint stores the selected tables, pinned snapshot, native cursor and progress within an
incomplete page. A changed replay page or expired provider cursor fails the job. Resume with the
original deployment and selection. HTTP reads can retry within the request deadline. Redirects
are disabled and TLS checks the configured hostname.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Convex {
    deployment_url = "https://example.convex.cloud"
    token = "${convex_access_token}"
    read_mode = "SNAPSHOT_AND_DELTAS"
    component_paths = [""]
    table_names = ["items"]
  }
}
sink {
  Console {}
}
```

See [Convex deployment authentication](https://docs.convex.dev/http-api/) and
[Convex value types](https://docs.convex.dev/database/types).

## Changelog

<ChangeLog />
