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

import ChangeLog from '../changelog/connector-http-clickup.md';

# ClickUp

The ClickUp source reads one resource from the ClickUp v2 API in a bounded job with source parallelism 1.

| Resource | Read scope |
| --- | --- |
| `user` | The authenticated user as a single record. |
| `team` | Authorized Workspaces. ClickUp uses `team` in the v2 API. |
| `space` | Spaces in each authorized Workspace. |
| `folder` | The flat Folder list for each Space. The JSON retains the `parent_folder` field for subfolders. |
| `list` | Lists directly in each Space and Lists in its Folders. |
| `task` | Tasks in each List, using the native home-List and top-level task defaults. |
| `time_tracking_tags` | Tags from time entries in each Workspace. |
| `time_tracking` | Legacy tracked time grouped by user for each Task, including the original intervals and millisecond values. |
| `list_custom_fields` | Custom Fields accessible in each List. |
| `team_custom_fields` | Custom Fields accessible in each Workspace. |
| `space_tags` | Tags in each Space. |
| `team_goals` | The Workspace endpoint's top-level `goals` array. |
| `list_comments` | Comments on each List, with older pages retrieved by timestamp and comment ID. |

Output columns are `id`, `workspace_id`, `space_id`, `folder_id`, `list_id`, `task_id`, and `data`. All seven are strings. The parent columns reflect the request scope. A List directly in a Space has no Folder ID. For tags the record ID is the provider's name, and for tracked time it is the group's user ID, when present. The `data` column preserves the complete JSON record, including numeric precision, URLs, nested objects and explicit nulls. The source uses read-only requests and does not follow links in the payload.

| Option | Default | Description |
| --- | --- | --- |
| `api_token` | Required | ClickUp personal API token beginning with `pk_`. The connector sends it verbatim in the Authorization header. |
| `resource` | Required | Select one resource from the table. |
| `include_closed_tasks` | `false` | Include closed Tasks when selecting `task`. The `time_tracking` resource always discovers closed parent Tasks so that their history remains readable. |
| `max_pages` | `10000` | Maximum accepted responses per job, including hidden parent discovery. |
| `connect_timeout_ms` | `10000` | TCP connection timeout in milliseconds. |
| `read_timeout_ms` | `30000` | Socket read inactivity timeout in milliseconds. |
| `request_deadline_ms` | `60000` | Total time for one request including retries and wait time. |
| `max_attempts` | `4` | Total attempts for a retryable HTTP response, including the initial request. |
| `max_response_bytes` | `8388608` | Byte limit for both network and decompressed response bodies. |
| `tls_trust_certificate` | JVM trust store | Optional absolute worker path to a PEM or DER trust anchor. Hostname verification remains enabled. |

The connector visits direct Space Lists before Folder Lists. It reads a native List ID once per active Space even if both routes return it. The source can remember up to 65536 List IDs in one Space. Fields shared by several Lists remain distinct relationships. Task pages start at zero and contain at most 100 Tasks. The connector honors `last_page` if present. When it is absent, a full page leads to another request. List comments use the last comment's timestamp and ID together, so comments can share a timestamp.

For rate limits, the source honors `Retry-After` and a valid `X-RateLimit-Reset` on HTTP 429 within the request deadline. Permission and missing-resource errors fail the read. Checkpoint recovery verifies the active ancestor and result pages before using saved offsets or comment cursors. It fails if a saved page has changed. ClickUp can change during pagination, so one traversal does not provide a point-in-time snapshot.

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  ClickUp {
    api_token = "<pk_personal_api_token>"
    resource = "task"
    include_closed_tasks = true
  }
}
sink {
  Console {}
}
```

## Changelog

<ChangeLog />
