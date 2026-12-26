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

import ChangeLog from '../changelog/connector-http-clockify.md';

# Clockify

The Clockify source reads one workspace using the regular HTTPS API v1. Use a Clockify API key with access to the workspace and all selected resources. Configure the key for the workspace's subdomain when Clockify requires one. The source uses bounded batch mode and source parallelism 1.

## Resources

All paths are under `/api/v1/workspaces/{workspace_id}`. The source preserves each returned record as a complete JSON object.

| Resource | GET path suffix | Selection |
| --- | --- | --- |
| `users` | `/users` | All workspace membership statuses, the provider's default account statuses, and a separate LIMITED account pass. |
| `projects` | `/projects` | Active and archived projects visible to the caller. |
| `clients` | `/clients` | Unarchived and archived clients. |
| `tags` | `/tags` | Unarchived and archived tags. |
| `user_groups` | `/user-groups` | Workspace groups. |
| `time_entries` | `/user/{user_id}/time-entries` | Visible time entries for each visible workspace user, including running entries returned by the API. |
| `tasks` | `/projects/{project_id}/tasks` | Active and done tasks for each visible project, including archived projects. |

When only a child resource is selected, the source reads the parent pages required to discover its owners. It emits parent rows when the parent resource is also selected. Workspace visibility and API permissions determine the users, projects and entries available. The separate LIMITED pass covers a documented account status outside the provider's default account set.

The source uses `page` and `page-size`. It advances on `Last-Page: false`, including empty or short pages. If the header is absent, it continues to an empty response within the configured request budget. Repeated record identities within or across adjacent pages fail as a possible sign of data changes during pagination.

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `access_key` | string | Yes | | Workspace API key sent in `X-Api-Key`. |
| `workspace_id` | string | Yes | | Clockify workspace ID. |
| `resources` | list of strings | Yes | | One or more unique resource names from the table. |
| `region` | string | No | `global` | Fixed API origin. Also accepts `euc1`, `use2`, `euw2`, and `apse2`. |
| `include_limited_users` | boolean | No | `true` | Read the separate LIMITED account-status list during user discovery. |
| `page_size` | integer | No | `50` | Requested records per response, range 1–5000. |
| `max_requests` | integer | No | `10000` | Maximum committed parent and child pages per scan, range 1–20000. |
| `max_attempts` | integer | No | `4` | Maximum GET attempts per page, range 1–6. |
| `min_request_interval_ms` | integer | No | `50` | Minimum delay after this worker completes an HTTP attempt, range 0–240000. |
| `request_timeout_ms` | integer | No | `30000` | Total acquisition deadline per page, range 100–300000. Must exceed the request interval and includes spacing, retries, transfer, and decoding. |
| `max_response_bytes` | integer | No | `8388608` | Maximum decoded bytes per page, range 1024–33554432. |
| `trust_certificate` | string | No | | Optional worker-local X.509 PEM trust file for the fixed regional host. Hostname verification applies. |

Clockify documents 30 API requests per hour for a Free workspace, 20 per second for Trial, Basic, Standard and Pro, and 50 per second for Enterprise. For a Free workspace, set `min_request_interval_ms = 120000` and allow additional time in `request_timeout_ms`, for example `150000`. This controls one worker, and other applications may share the workspace quota. HTTP 429 retries observe a valid `Retry-After` within the page deadline.

## Output and recovery

| Column | Type | Description |
| --- | --- | --- |
| `resource` | string | Selected resource name. |
| `record_id` | string | Provider ID. |
| `workspace_id` | string | Workspace ID selected by the job. |
| `parent_id` | nullable string | User ID for a time entry or project ID for a task. |
| `payload` | string | Complete JSON record, including exact numeric values, duration strings, nested fields and nulls. |

The source retains the native time interval, including null end or duration values for a running entry and an absent or null interval on other returned entry types. Checkpoints preserve the current page, its pending child scopes and the emitted row offset. A partially emitted response must match its saved fingerprint before the source resumes it. The result is a bounded read of provider-visible data and can reflect changes made during an active scan.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  Clockify {
    access_key = ${CLOCKIFY_ACCESS_KEY}
    workspace_id = "64a687e29ae1f428e7ebe303"
    resources = ["users", "time_entries", "projects", "tasks"]
    region = "global"
    plugin_output = "clockify_records"
  }
}

sink {
  Console {
    plugin_input = "clockify_records"
  }
}
```

[Clockify API reference](https://docs.clockify.me/), [Clockify pagination guide](https://clockify.me/help/troubleshooting/how-to-retrieve-more-than-50-results-via-api).

## Changelog

<ChangeLog />
