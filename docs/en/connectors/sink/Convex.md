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

# Convex Sink

Writes ordered mutations to one table in the root component of a Convex deployment. Use SeaTunnel
Zeta with parallelism 1. The deployment key needs data viewing and backup import permissions.
Schema validators on the destination must accept the mapped types and any fields required by the mode.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| deployment_url | string | Yes | | Convex HTTPS deployment origin. |
| token | string | Yes | | Convex deployment access key supplied through secret injection. |
| table_name | string | Yes | | Exact root-component target table name. |
| write_mode | enum | No | APPEND | `APPEND`, `APPEND_DEDUP`, or `OVERWRITE`. |
| primary_keys | list | Conditional | [] | Ordered list of 1–15 distinct field paths for `APPEND_DEDUP`. Dots traverse nested fields. |
| append_event_id_field | string | No | | Optional stable, unique, non-null scalar event ID for `APPEND` or `OVERWRITE`. Dots traverse nested fields. |
| overwrite_epoch_millis | long | Conditional | | Required positive UTC generation in milliseconds for `OVERWRITE`, up to year 9999. |
| manage_indexes | boolean | No | true | Create missing native indexes. An incompatible existing definition fails. |
| batch_size | int | No | 100 | Rows per write request, from 1 to 500. Encoded batches are also capped at 4 MiB. |
| setup_timeout_ms | int | No | 120000 | Total deadline for target checks, index readiness and overwrite setup. Range 100–900000. |
| overwrite_validation_max_pages | int | No | 4096 | Max snapshot pages checked before overwriting. Range 1–20000. |
| allow_self_hosted | boolean | No | false | Permit the configured HTTPS origin outside `*.convex.cloud:443`. |
| trust_certificate | string | No | | Worker-local X.509 CA PEM file. Standard JVM trust is used when omitted. |
| request_timeout_ms | int | No | 30000 | Deadline in milliseconds per request, including pacing and read retries. |
| min_request_interval_ms | int | No | 100 | Minimum milliseconds after a request attempt completes before the next starts. |
| max_attempts | int | No | 4 | Attempts per read-only request, including the first. Range 1–6. |
| max_response_bytes | int | No | 8388608 | Decoded response cap in bytes for setup reads. Range 1024–33554432. |

## Mutation modes

- `APPEND` accepts `INSERT`. Identical rows create separate documents. The writer stores a generated
  `seatunnelEventId`. When a stable event ID field is configured, the same event ID addresses the same
  document on replay. The field must identify exactly one logical event.
- `APPEND_DEDUP` accepts `INSERT`, `UPDATE_AFTER` and `DELETE`. Inserts and updates replace a whole
  document by the ordered composite key. Deletes send only the key. Normalize before-images
  upstream. A key change requires a delete for the old key and an upsert for the new key.
- `OVERWRITE` accepts `INSERT` in an exclusive, generation-managed target. The writer checks the
  complete target snapshot and rejects unmanaged rows and newer generations. It purges rows with
  `fivetran.synced` strictly below the supplied generation, then stamps inserted rows with the
  supplied generation. Reserve both `seatunnelEventId` and `fivetran` in the input schema. Use a
  higher generation for each independent overwrite and the same generation for recovery of that
  execution. The destination may be partially replaced while loading. Keep other writers and index
  changes away from the target during these operations.

Before writing, the connector checks the exact native primary-key index. Overwrite also requires
the provider's native synchronization-timestamp index. Leave `manage_indexes` enabled to create
missing definitions. The connector waits for required indexes to become ready.

## Documents and delivery

Each input field becomes a field in the destination document. Use an explicit transform to unpack
an envelope such as the Convex Source's `payload` column. The connector encodes SeaTunnel integers
as native Int64, floating-point values as Float64, bytes as native binary values, and decimal and
temporal types as strings. It preserves nulls, nested rows, arrays and maps with string keys.
Convex manages its own reserved document fields. The connector caps one encoded operation at
1 MiB and enforces limits on nesting and collection sizes.

A checkpoint flushes pending writes and saves acknowledged setup. Restoring acknowledged overwrite
setup skips the purge. A timeout, disconnect or unacknowledged mutation may have committed all,
some or none of its records. The writer fails the job before sending another batch. Reconcile an
uncertain result before starting independent work on the same table. In particular, replay of an
append without stable event IDs can duplicate rows. This connector uses at-least-once delivery.
TLS checks the deployment hostname and the HTTP client disables redirects.

## Example

```hocon
sink {
  Convex {
    source_table_name = "item_changes"
    deployment_url = "https://example.convex.cloud"
    token = "${convex_access_token}"
    table_name = "items"
    write_mode = "APPEND_DEDUP"
    primary_keys = ["tenant.id", "item_id"]
  }
}
```

See [Convex value types](https://docs.convex.dev/database/types) and
[deployment permission scope](https://docs.convex.dev/deployment-api/).

## Changelog

<ChangeLog />
