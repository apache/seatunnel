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

import ChangeLog from '../changelog/connector-http-dust.md';

# Dust

## Description

Reads workspace analytics from the [Dust analytics export API](https://docs.dust.tt/api-reference/analytics/export-workspace-analytics) as a bounded batch source. Create a Dust API key with admin scope in the workspace you want to read. Set job parallelism to 1.

## Resources and output

Select one resource per source instance. Each row has three STRING columns. `entity_id` is the provider identity below, `event_date` is the corresponding UTC day or SQL null, and `data` is the complete JSON object. Optional fields, explicit JSON nulls, repeated rows and numeric precision are preserved.

| Resource | `entity_id` | `event_date` | Request window |
| --- | --- | --- | --- |
| `usage_metrics` | `date` | `date` | One export per day |
| `active_users` | `date` | `date` | One export per day |
| `source` | `source` | `date` | One export per day |
| `tool_usage` | `toolName` | `date` | One export per day |
| `skill_usage` | `skillName` | `date` | One export per day |
| `users` | `userId` | Requested day | One export per day |
| `messages` | `messageId` | UTC date of `createdAt` | One export per day |
| `agents` | `agentId` | SQL null | One export for the entire range |

For `source`, `tool_usage`, `skill_usage` and `users`, combine `entity_id` with `event_date` to identify a daily record. The connector adds `snapshot_date` to each user object and checks any existing value against the request. For `messages`, date-only and offset-free timestamps are interpreted in UTC, and explicit offsets are converted to UTC for `event_date`. The original timestamp remains in `data`. Analytics can contain user identifiers and email addresses. Apply the workspace's access and retention rules to the destination.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `workspace_id` | string | yes | | Workspace identifier. Use 1–128 ASCII letters, digits, underscores or hyphens. |
| `token` | string | yes | | Dust API key with workspace admin scope. Inject through secret configuration. |
| `resource` | string | yes | | One of the eight resources above. |
| `region` | string | no | `us` | `us` uses `dust.tt`. `eu` uses `eu.dust.tt`. |
| `start_date` | string | yes | | Inclusive UTC start date in `YYYY-MM-DD` format. |
| `end_date` | string | no | Yesterday UTC | Inclusive UTC end date in `YYYY-MM-DD` format. The job fixes the effective end when creating its initial split. A default end before the start yields zero requests. |
| `max_days` | int | no | `3660` | Maximum inclusive calendar days per job. Range 1–36600. |
| `max_rows_per_export` | int | no | `50000` | Maximum rows in a single export array. Range 1–100000. |
| `max_response_bytes` | int | no | `8388608` | Independent wire and decompressed byte limits. Range 1024–33554432. |
| `max_attempts` | int | no | `4` | Total attempts for one export, including the first. Range 1–10. |
| `connect_timeout_ms` | int | no | `10000` | TCP connect timeout. Range 1–120000 ms. |
| `read_timeout_ms` | int | no | `30000` | Socket read timeout. Range 1–300000 ms. |
| `request_deadline_ms` | int | no | `120000` | Deadline for each export's HTTPS attempts and retry delays. Range 1–300000 ms. |
| `tls_trust_certificate` | string | no | | Absolute worker path to a PEM or DER trust anchor. Uses JVM trust by default. Hostname verification remains active. |

The source requests JSON over HTTPS from the selected region. Dust documents a workspace limit of 60 requests per minute. Each reader spaces new attempts at least 1.05 seconds after the previous reply. Separate jobs share the workspace quota. The source honors `Retry-After` on retryable responses if the delay fits the request deadline. Oversized or malformed responses fail before publishing rows from that export. For daily tables, a job reads through each requested day in order. For large `agents` aggregates, choose a shorter range when separate aggregates suit your analysis.

## Checkpoint recovery

The checkpoint records the effective end, the current day and its source row offset. For a partially emitted day or agents aggregate, the source downloads the same interval again and checks an ordered content digest before resuming at the saved offset. If Dust changes the rows or their order, recovery fails before resuming that export. A completed split restores without making a request.

Provider analytics may refresh after a day closes. The job reads the export available at request time. Choose the date range for each new job, and re-export recent dates when you need to capture updates from late refreshes.

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
  checkpoint.interval = 10000
}
source {
  Dust {
    workspace_id = "ws_example"
    token = "${DUST_ADMIN_TOKEN}"
    region = "us"
    resource = "usage_metrics"
    start_date = "2026-10-01"
    end_date = "2026-10-07"
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
