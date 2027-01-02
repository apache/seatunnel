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

import ChangeLog from '../changelog/connector-http-commcare.md';

# CommCare

The CommCare source reads form submissions and related cases for one application in a CommCare HQ project. Use bounded batch mode with source parallelism 1. The source uses HTTPS GET and sends `Authorization: ApiKey <username>:<token>`. Allow API Access, Edit Apps for application discovery, and Edit Data for forms and cases. [CommCare API overview](https://dimagi.atlassian.net/wiki/spaces/commcarepublic/pages/2279637003)

## Read contract

1. The source reads a single application via `/a/{project_space}/api/application/v1/{app_id}/` with `extras=true`. It walks all modules and uses each distinct form XML namespace. Different namespaces with the same name remain distinct. For a repeated namespace, the source keeps the first available label. It prefers English within a form definition and otherwise uses its first nonblank translation by language code. [Application Structure API](https://commcare-hq.readthedocs.io/api/application-structure.html)
2. It reads `/a/{project_space}/api/form/v1/` with the selected application ID and one XML namespace at a time. It retains the form IDs from the configured time window for case matching. [List Forms API](https://commcare-hq.readthedocs.io/api/list-forms.html)
3. It reads `/a/{project_space}/api/case/v1/` and emits a case when any of its `xform_ids` matches a form selected in the same scan. With `resources = ["cases"]`, the form requests still run to establish that relationship. An empty form index completes the scan without case requests. [Case Data API v1](https://commcare-hq.readthedocs.io/api/cases-v1.html)

## Output

| Field | Type | Description |
| --- | --- | --- |
| `resource` | STRING | `forms` or `cases`. |
| `record_id` | STRING | Provider form ID or case ID. |
| `app_id` | STRING | Selected application scope. |
| `xmlns` | STRING | Form XML namespace. Null for cases. |
| `form_name` | STRING | Form display name when available. Null for cases. |
| `indexed_on` | STRING | Provider index time normalized to UTC. |
| `payload` | STRING | The native form or case record encoded as JSON, including arrays, nested fields and nulls. |

The source uses application structure for discovery and emits form and case rows. Payloads include native submission and case data, which may contain personal information. Attachment locations are carried as data.

## Options

| Name | Type | Default | Description |
| --- | --- | --- | --- |
| `username` | String | Required | CommCare HQ web username that owns the key. |
| `token` | String | Required | CommCare HQ API key. |
| `project_space` | String | Required | Project slug, using lowercase ASCII letters, digits or hyphens. |
| `app_id` | String | Required | ID of the application used for namespace discovery and form filtering. |
| `start_date` | String | Required | Inclusive RFC 3339 timestamp with at most six fractional digits. |
| `end_date` | String | Scan start time | Exclusive RFC 3339 timestamp with at most six fractional digits. The chosen value is held through recovery. |
| `resources` | List of strings | `["forms", "cases"]` | Select forms, cases or both. |
| `endpoint` | String | `https://www.commcarehq.org` | CommCare HQ HTTPS origin without a path or credentials. |
| `trust_certificate` | String | JVM trust store | Optional worker-local X.509 PEM file. Hostname verification remains active. |
| `form_page_size` | Integer | `500` | Number of form records requested per page, 1–1,000. |
| `case_page_size` | Integer | `1000` | Number of case records requested per page, 1–5,000. |
| `max_window_rows` | Integer | `10000` | Row capacity for a time window, 1–10,000 and at least the selected page sizes. Rounded down to a multiple of the page size for each operation. |
| `max_form_ids` | Integer | `100000` | Maximum form IDs retained for case matching, 1–250,000. |
| `max_requests` | Integer | `10000` | Maximum logical responses per scan, 1–20,000, including discovery and time-window subdivisions. |
| `max_attempts` | Integer | `4` | Total attempts for a read, 1–6. |
| `min_request_interval_ms` | Integer | `100` | Minimum spacing from one HTTP attempt's completion to the next, 0–240,000 ms. |
| `request_timeout_ms` | Integer | `30000` | Deadline for one response including retries and decoding, 100–300,000 ms and greater than spacing. |
| `max_response_bytes` | Integer | `8388608` | Maximum decoded JSON response size, 1,024–33,554,432 bytes. |

## Time windows and recovery

The server indexes time at millisecond precision. Requests cover the millisecond buckets touched by the configured range and the reader checks each returned timestamp against the exact microsecond bounds. When a first page reports more records than the time window can page through, the source divides that window at a millisecond boundary. An oversized single millisecond bucket or a window that outgrows its capacity after publication produces an error.

Within a window, the source uses the next native offset for both full and short pages. It checks any continuation against the current origin, project, resource and fixed filters. It checkpoints the window, namespace plan, offset, case index and any published row prefix. Recovery re-reads a partial response and requires its original fingerprint before emitting the remaining rows. Later independent scans use their own windows and form IDs. Project data can change while a scan is in progress.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  CommCare {
    username = "user@example.com"
    token = "${COMMCARE_API_KEY}"
    project_space = "field-project"
    app_id = "your-app-id"
    start_date = "2026-11-01T00:00:00Z"
    end_date = "2026-11-02T00:00:00Z"
    resources = ["forms", "cases"]
  }
}
sink {
  Console {}
}
```

## Changelog

<ChangeLog />
