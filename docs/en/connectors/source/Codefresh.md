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

import ChangeLog from '../changelog/connector-http-codefresh.md';

# Codefresh

The Codefresh source reads 13 resources in bounded batch mode with source parallelism 1.
It uses the API key from `token` as the raw `Authorization` header on HTTPS GET requests.
Choose API key scopes that grant access to the selected resources and account.

## Resources

| Resource | GET path | Rows |
| --- | --- | --- |
| `accounts` | `/api/accounts/{accountId}/users` | Users in the explicit account, identified by `_id`. |
| `account_settings` | `/api/account-settings` | One settings object for the API key's account. |
| `agents` | `/api/agents` | Agents identified by `id` or, when absent, `name`. |
| `builds` | `/api/workflow` | Workflow objects in `workflows.docs`, identified by `id`. |
| `audit` | `/api/audit` | Audit entries in `data`, with native integer or string IDs. |
| `analytics_metadata` | `/api/analytics/metadata` | Report descriptions in the `reports` dictionary, identified by `reportName`. |
| `analytics_reports` | `/api/analytics/reports/{reportName}` | Data objects in the report's `data` array, or a single cube object when the response uses that shape. |
| `execution_contexts` | `/api/execution-contexts` | Execution context objects identified by `_id`. |
| `contexts` | `/api/contexts` | Context objects identified by `metadata.name`, returned with normal provider redaction or encryption. |
| `projects` | `/api/projects` | Project objects identified by `id`. |
| `pipelines` | `/api/pipelines` | Pipeline objects in `docs`, identified by `metadata.name`. |
| `step_types` | `/api/step-types` | Step types in the `docs` array or dictionary, identified by `metadata.name`. The payload retains the version. |
| `helm_repos` | `/api/helm/repos` | Helm repository objects, using `Name` when available. |

Each row has five STRING fields. `resource` identifies the selection and `payload` holds the full emitted object as JSON, including nested values, numbers and nulls. `record_id` is nullable for singleton settings, analytics data and unnamed Helm repositories. `parent_id` is the selected account for account users and the discovered report name for analytics data. `record_time` carries the native time string when the operation provides one.

Analytics reports are preaggregated OLAP data. Each report defines its own supported periods and granularities. The source discovers reports through analytics metadata and uses the configured names when provided. Choose a common valid time window for every selected report. For example, use one to 45 days as appropriate for a credit report and consult the provider's limits before including other reports. [Analytics API guide](https://codefresh.io/docs/docs/kb/articles/retrieve-usage-data-api/)

## Options

| Name | Type | Default | Description |
| --- | --- | --- | --- |
| `token` | String | Required | Codefresh API key. |
| `resources` | List of strings | Required | One or more distinct resource names from the table. |
| `account_id` | String | | Required for `accounts`. Selects whose users are returned by that operation. Other operations use the effective account of the API key. |
| `start_date` | String | | Required for `builds` or `audit`. RFC 3339 lower bound at millisecond precision or coarser. |
| `end_date` | String | Scan start time | RFC 3339 upper bound later than `start_date`, at millisecond precision or coarser. The effective bound stays fixed across checkpoints. |
| `report_date_range` | List of strings | | Two ordered `yyyy-MM-dd` dates, required for `analytics_reports`. Sent as two `dateRange` values. |
| `report_names` | List of strings | All discovered reports | Optional subset of up to 512 report names. |
| `report_granularity` | String | Provider aggregate | Optional `day` or `month`. Available modes depend on the report. |
| `endpoint` | String | `https://g.codefresh.io` | HTTPS origin for the configured Codefresh deployment. The source appends the `/api` path. |
| `trust_certificate` | String | JVM trust store | Optional worker-local PEM file containing the CA or certificate for the configured HTTPS origin. Hostname verification remains active. |
| `page_size` | Integer | `100` | Requested page size, 1–1,000. |
| `max_requests` | Integer | `10000` | Maximum committed responses per scan, 1–20,000, including analytics discovery and empty pages. |
| `max_attempts` | Integer | `4` | Maximum attempts for a stateless read, 1–6. Each build-cursor request has one attempt. |
| `min_request_interval_ms` | Integer | `100` | Minimum spacing from the end of one HTTP attempt to the next, 0–240,000 ms. |
| `request_timeout_ms` | Integer | `30000` | Deadline for each response including spacing, transfer, retries and decoding. Range 100–300,000 ms and greater than the configured spacing. |
| `max_response_bytes` | Integer | `8388608` | Maximum decoded bytes per response, 1,024–33,554,432. |

## Pagination and recovery

Builds walk consecutive pages beginning at page 1 in a unique provider session. The `nextPage` flag controls continuation, including after an empty response page. A failed cursor request stops the scan because the provider may already have advanced the cursor. When recovering a saved build page, the source creates a fresh session and validates up to 4,096 committed response fingerprints while replaying the preceding pages. Those pages produce no rows during recovery. Changes to a replayed response cause the scan to fail. Use a narrower date range for history that exceeds the recovery limit. [Codefresh build pagination](https://codefresh.io/docs/docs/kb/articles/paging-issues-builds-images/)

Audit uses page 0 and Unix epoch milliseconds. Projects, pipelines and step types use offsets that advance by the number of returned records. These scans continue to an empty page. They report duplicate identities on adjacent pages and remain subject to changes in the provider's live inventory. Analytics checkpoints retain the discovered child worklist. If a page was partially published, its saved fingerprint and emitted prefix must match the replay before the source emits the rest. A completed source restores without another provider request.

The source follows the provider's retry timing for eligible stateless reads. HTTPS uses the configured origin and enforces strict JSON and decoded size limits. Plan storage access for full payloads such as account user data, audit bodies and context objects. [Codefresh API reference](https://g.codefresh.io/api/)

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Codefresh {
    token = "${CODEFRESH_API_KEY}"
    resources = ["accounts", "builds", "audit", "analytics_reports"]
    account_id = "your-account-id"
    start_date = "2026-09-01T00:00:00Z"
    end_date = "2026-10-01T00:00:00Z"
    report_names = ["creditConsumption"]
    report_date_range = ["2026-09-01", "2026-10-01"]
    report_granularity = "month"
  }
}
sink {
  Console {}
}
```

<ChangeLog />
