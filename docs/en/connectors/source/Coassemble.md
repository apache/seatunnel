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

import ChangeLog from "../changelog/connector-http-coassemble.md";

# Coassemble

The Coassemble source reads course definitions and learner tracking records in a bounded batch. It connects to the global `https://api.coassemble.com` API with a workspace API key. Supply the complete `COASSEMBLE:<workspaceId>:<secret>` value issued by Coassemble. The workspace plan must grant access to each selected API operation. The key's test or live mode determines which tracking records are visible.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | String | Yes | - | Complete Authorization value, including the `COASSEMBLE:` prefix. |
| `resources` | List of strings | No | [] | Select `courses` or `trackings`. An empty list reads both. |
| `include_deleted` | Boolean | No | false | Include soft-deleted courses in course discovery and output. |
| `page_size` | Integer | No | 100 | Records requested per page, from 1 to 100. |
| `max_pages_per_collection` | Integer | No | 10000 | Maximum page requests for the course collection or one course's trackings, including the terminating empty page. Range 1–100000. |
| `max_pages_per_scan` | Integer | No | 100000 | Maximum confirmed pages across the job. Range 1–1000000. |
| `connect_timeout_ms` | Integer | No | 10000 | TCP connection timeout in milliseconds. Range 100–300000. |
| `request_timeout_ms` | Integer | No | 30000 | Deadline for one HTTPS attempt in milliseconds. Range 100–300000. |
| `operation_timeout_ms` | Integer | No | 120000 | Total deadline for one page, including waits and retries. Minimum `request_timeout_ms`, maximum 600000 milliseconds. |
| `request_interval_ms` | Integer | No | 650 | Minimum time between attempts in milliseconds. Range 0–60000. |
| `max_retries` | Integer | No | 3 | Additional attempts for retryable reads. Range 0–8. |
| `max_retry_delay_ms` | Integer | No | 60000 | Maximum accepted provider retry delay or local backoff in milliseconds. Range 250–600000. |
| `max_response_bytes` | Integer | No | 8388608 | Maximum response bytes before and after decompression. Range 256–16777216. |
| `tls_trust_certificate` | String | No | - | Optional connector-local PEM or base64 DER X.509 trust anchor. HTTPS hostname verification still applies. |

## Resources and output

| Resource | Read operation | Scope |
| --- | --- | --- |
| `courses` | GET `/api/v1/headless/courses` | Courses visible to the selected workspace key and deletion policy. |
| `trackings` | GET `/api/v1/headless/trackings` | Tracking rows for each visible course, using that course's native ID. |

Pages start at zero. The source reads until the API returns an empty array for the current collection. Selecting only `trackings` still discovers courses, then emits only tracking rows. The source fails visibly if Coassemble denies access to any requested tracking collection. Coassemble uses the same key quota across API clients. The source paces requests locally and honors `Retry-After` and the provider reset timestamp on throttling responses. [Coassemble API rate limits](https://developers.coassemble.com/errors)

The output has four STRING columns. `resource` is the resource name. `id` represents a native numeric ID when provided. `course_id` contains the enclosing course ID for tracking rows and is null for course rows. `record` contains the native JSON object. Tracking rows keep learner, client, dates, progress, attempts, and score values as supplied. Rows that share a native tracking ID remain distinct. Nested course content, numeric precision, and null fields are preserved.

## Checkpoint recovery

The source uses one active reader for the workspace. A checkpoint records the course and tracking page positions and the published row within each page. Recovery verifies a previously read page and its enclosing course page when applicable. If a replayed page changes, the source fails before collecting its remaining rows. The provider serves live data, which may change between requests.

## Example

```hocon
env {
  job.mode = "BATCH"
}
source {
  Coassemble {
    token = ${COASSEMBLE_AUTHORIZATION}
    resources = ["courses", "trackings"]
    result_table_name = "coassemble"
  }
}
sink {
  Console {
    source_table_name = "coassemble"
  }
}
```

<ChangeLog />
