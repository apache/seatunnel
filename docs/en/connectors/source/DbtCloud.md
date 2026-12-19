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

import ChangeLog from '../changelog/connector-http-dbt-cloud.md';

# DbtCloud

`DbtCloud` reads account-level records from the dbt Administrative API in a bounded job with source parallelism 1. Use an access token with permission to read each selected resource. It can be a personal access token or a service account token. The connector sends it only in the HTTPS `Authorization: Bearer` header. [Administrative API](https://docs.getdbt.com/docs/dbt-apis/admin-api)

## Resources

| Resource | Native GET path |
| --- | --- |
| `runs` | `/api/v2/accounts/{account_id}/runs/` |
| `projects` | `/api/v3/accounts/{account_id}/projects/` |
| `repositories` | `/api/v2/accounts/{account_id}/repositories/` |
| `users` | `/api/v3/accounts/{account_id}/users/` |
| `environments` | `/api/v2/accounts/{account_id}/environments/` |

The v2 environment endpoint lists the whole account. The v3 environment list is project-scoped. The connector emits the complete record returned by the configured listed operation, with the fields present in that API version. Account records, job artifacts and local dbt project files are outside these five list resources. [OpenAPI v2](https://github.com/dbt-labs/dbt-cloud-openapi-spec/blob/master/openapi-v2.yaml) · [OpenAPI v3](https://github.com/dbt-labs/dbt-cloud-openapi-spec/blob/master/openapi-v3.yaml)

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | dbt personal or service account access token. |
| `endpoint` | string | yes | | Account-specific Admin API HTTPS origin without an API path, such as `https://ab123.us1.dbt.com`. |
| `account_id` | string | yes | | Positive integer account ID in decimal notation, up to the signed 64-bit limit. |
| `resources` | list of strings | no | `["runs", "projects", "repositories", "users", "environments"]` | Ordered, nonempty subset of the five resource names. |
| `page_size` | integer | no | `100` | Requested records per page, from 1 to 100. |
| `max_requests` | integer | no | `10000` | Logical response budget for a scan, from 1 to 100000. |
| `max_attempts` | integer | no | `4` | Attempts for a single read, including the first, from 1 to 6. |
| `min_request_interval_ms` | integer | no | `100` | Worker-local minimum spacing after an HTTP attempt, from 0 to 240000 ms. |
| `request_timeout_ms` | integer | no | `30000` | Response deadline including pacing, retries and decoding, from 100 to 600000 ms. It must exceed `min_request_interval_ms`. |
| `max_response_bytes` | integer | no | `8388608` | Decoded response size limit, from 1024 to 33554432 bytes. |
| `trust_certificate` | string | conditional | | Worker-local X.509 PEM trust file. Required for origins outside dbt.com and getdbt.com subdomains on port 443. |

Find your Admin API access URL in dbt account settings. The legacy region URLs for multi-tenant accounts are scheduled to reach end of support on February 3, 2027. Single-tenant deadlines follow the account assignment notice. Supply the URL for your account directly. The connector keeps HTTPS hostname validation and disables redirects. [Account URL migration](https://docs.getdbt.com/docs/platform/about-platform/account-url-migration)

## Pagination and recovery

The connector reads ascending native IDs with `limit` and `offset`. It checks the success envelope, follows the actual page count and finishes once the initial reported total is consumed. A changed total, invalid count, premature empty page or out-of-order identity fails the affected resource. If the record has a native account ID, it must match the requested account. Provider offsets enumerate live data. Membership changes can still shift pages even when the reported total stays the same.

The checkpoint stores account scope, resource, offset, total and published row count. To resume inside a page, the source verifies a fingerprint of the returned data before emitting the suffix. A terminal restore makes no new request. The logical request budget excludes HTTP retries and the replay of a partial page.

The dbt Admin API imposes a five-minute cooldown after a 429. The client waits at least that long before retrying and also observes longer `Retry-After` values. If the wait cannot fit within the configured response deadline, it fails immediately. [Administrative API rate limits](https://docs.getdbt.com/docs/dbt-apis/rate-limits)

## Output

| Field | Type | Description |
| --- | --- | --- |
| `resource` | string | The selected record family. |
| `record_id` | string | Exact native numeric record ID in decimal notation. |
| `account_id` | string | The requested dbt account ID. |
| `payload` | string | Complete native JSON record, preserving nested fields and numeric precision. |

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DbtCloud {
    endpoint = "https://ab123.us1.dbt.com"
    token = ${DBT_CLOUD_TOKEN}
    account_id = "123456"
    resources = ["runs", "projects", "repositories", "users", "environments"]
    plugin_output = "dbt_records"
  }
}
sink {
  Console {
    plugin_input = "dbt_records"
  }
}
```

<ChangeLog />
