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

import ChangeLog from "../changelog/connector-databricks-lakehouse.md";

# DatabricksLakehouse

This sink loads staged records into a Unity Catalog Delta table through a SQL warehouse. A managed volume or an external volume backed by S3 or ADLS can hold the stage. Provision the workspace, warehouse, volume, target catalog and schema before the job. The workspace Files API v2 is in Public Preview. [Files API](https://docs.databricks.com/api/files/v2/upload-file) · [Load from volumes](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/copy-into/unity-catalog)

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `workspace` | String | Yes | - | Databricks workspace HTTPS origin. |
| `token` | String | Yes | - | Workspace PAT or a valid OAuth access token. |
| `warehouse_id` | String | Yes | - | SQL warehouse ID. |
| `table` | String | Yes | - | Target Delta table in catalog.schema.table form. |
| `staging_directory` | String | Yes | - | Existing directory under /Volumes/catalog/schema/volume. |
| `load_id` | String | Yes | - | Unique identifier for this load. Reuse it when restoring that load. |
| `write_mode` | String | No | append | Use `append` for COPY or `merge` for ordered keyed changes. |
| `primary_keys` | List of strings | Merge | [] | Comparable input keys. Null key values are rejected. |
| `operation_column` | String | No | - | Merge-only input field for INSERT, UPDATE, UPSERT or DELETE. |
| `create_table` | Boolean | No | false | Create the target if missing before its first nonempty commit. |
| `partition_by` | List of strings | No | [] | Scalar column names used when creating a new table. |
| `schema_evolution` | Boolean | No | false | Enable native additive schema evolution for COPY and MERGE. |
| `purge_staged_files` | Boolean | No | true | Purge owned staging data only after durable commit confirmation. |
| `batch_rows` | Integer | No | 1000 | Rows per file, range 1–10000. |
| `batch_bytes` | Integer | No | 2097152 | UTF-8 bytes per file, range 256–8388608. |
| `max_files_per_checkpoint` | Integer | No | 128 | Files per writer checkpoint, range 1–1024. |
| `connect_timeout_ms` | Integer | No | 10000 | TCP connect timeout, range 100–300000 milliseconds. |
| `request_timeout_ms` | Integer | No | 30000 | Request deadline, range 100–300000 milliseconds. |
| `statement_timeout_ms` | Integer | No | 300000 | Commit and polling deadline, from `request_timeout_ms` to 3600000 milliseconds. |
| `poll_interval_ms` | Integer | No | 500 | SQL status polling interval, range 50–60000 milliseconds. |
| `max_retries` | Integer | No | 3 | Additional attempts for safe file and status calls, range 0–8. |
| `max_retry_delay_ms` | Integer | No | 30000 | Maximum accepted backoff, range 250–600000 milliseconds. |
| `tls_trust_certificate` | String | No | - | Optional sink-local PEM or base64 DER trust anchor with hostname verification. |

## Write behavior

- `append` accepts INSERT rows and uses `COPY INTO` with an immutable staged file and `force=false`.
- `merge` requires sink parallelism 1 and input ordered for its keys. INSERT adds a new key and reports a conflict for an existing key. UPDATE changes a matching row. UPSERT changes or adds a row. DELETE removes a matching row. The optional operation column supplies these actions and is excluded from the target schema.
- With native row kinds, a same-key UPDATE_BEFORE and UPDATE_AFTER pair becomes one UPDATE, including across checkpoints. A key-changing update requires explicit DELETE and UPSERT events. Repeated keys go into separate files in source order.
- Decimal values keep their declared scale up to precision 38. Binary values, arrays, structures and string-keyed maps are supported. TIMESTAMP uses `TIMESTAMP_NTZ`, TIMESTAMP_TZ keeps the instant, and TIME uses a string representation. Timestamp values finer than a microsecond are rejected.
- Each job uses one input schema and target table. An in-flight schema change fails before additional data is staged. Additive `schema_evolution` requires a warehouse that supports the selected COPY or MERGE syntax. The scope is volume-backed append and ordered changes. Whole-table replacement and direct cloud storage credential configuration are outside this scope. [Delta MERGE](https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into)

## Checkpoint and recovery

The writer stages data for a checkpoint. The aggregate committer sends SQL for acknowledged files and records the statement ID. It retains a durable success marker before deleting staged data. A later file failure can leave earlier files committed. Restoration uses the same load ID, input schema, writer parallelism and staging directory.

Keep the staging namespace dedicated to this load and retain its journal through the recovery lifetime. A known statement is reconciled by ID. Databricks can expire terminal status after at least 12 hours. An expired statement requires reconciliation if its durable success marker is unavailable. If a prepared intent has no confirmed ID, the sink stops with a reference to check in Databricks query history. Workspace permissions, OAuth token issuance and volume configuration are managed externally.

## Example

```hocon
sink {
  DatabricksLakehouse {
    workspace = "https://dbc-example.cloud.databricks.com"
    token = "${workspace_token}"
    warehouse_id = "abcdef0123456789"
    table = "main.analytics.events"
    staging_directory = "/Volumes/main/analytics/ingest/events"
    load_id = "events-20261128"
    write_mode = "append"
  }
}
```

<ChangeLog />
