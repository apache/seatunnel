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

import ChangeLog from '../changelog/connector-http-deputy.md';

# Deputy

Use `Deputy` in a SeaTunnel Zeta batch job to read authorized records from one Deputy installation. Install `connector-http-deputy` with the SeaTunnel plugin installer.

## Resources

| Resource | Native operation | View |
| --- | --- | --- |
| `locations` | `POST /api/v1/resource/Company/QUERY` | Resource API locations |
| `employees` | `GET /api/v1/supervise/employee` | Supervisory employee list |
| `award_lists` | `GET /api/v1/payroll/listAwardsLibrary` | Available payroll awards |
| `departments` | `POST /api/v1/resource/OperationalUnit/QUERY` | Resource API departments |
| `timesheets` | `GET /api/v1/my/timesheets` | Authenticated user's timesheets |
| `tasks` | `GET /api/v1/my/tasks` | Authenticated user's tasks |
| `news_feed` | `GET /api/v1/my/memo` | Authenticated user's news feed |
| `addresses` | `POST /api/v1/resource/Address/QUERY` | Resource API addresses |
| `categories` | `POST /api/v1/resource/Category/QUERY` | Resource API categories |
| `comments` | `POST /api/v1/resource/Comment/QUERY` | Resource API comments |
| `company_periods` | `POST /api/v1/resource/CompanyPeriod/QUERY` | Resource API company periods |
| `employee_agreements` | `POST /api/v1/resource/EmployeeAgreement/QUERY` | Resource API employee agreements |
| `employee` | `POST /api/v1/resource/Employee/QUERY` | Resource API employee records |

The output contains three STRING columns, `resource`, `id`, and `record`. The identifier is `AwardCode` for awards and the decimal representation of the native integer `Id` for other records. `record` contains the complete native JSON object, including nested fields, nulls, and precise numeric values.

## Source options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `base_url` | String | yes | — | HTTPS installation origin in the form `https://<install>.<region>.deputy.com`. |
| `token` | String | yes | — | Deputy permanent token or externally issued OAuth access token. |
| `resources` | Array[String] | no | All listed in table order | Nonempty ordered selection with unique resource names. |
| `page_size` | Integer | no | 500 | Records requested per Resource API query, from 1 to 500. |
| `max_pages_per_resource` | Integer | no | 10000 | Maximum query requests per resource, including its terminating empty query. From 1 to 1000000. |
| `max_response_bytes` | Integer | no | 16777216 | Independent size limit for wire bytes and decoded bytes, from 1024 to 67108864. |
| `connect_timeout_ms` | Integer | no | 10000 | TCP connection timeout, from 100 to 300000. |
| `request_timeout_ms` | Integer | no | 30000 | Deadline for one HTTPS attempt, from 100 to 300000. |
| `operation_timeout_ms` | Integer | no | 120000 | Deadline for a page including retries, from `request_timeout_ms` to 600000. |
| `max_retries` | Integer | no | 3 | Additional attempts after a retryable read failure, from 0 to 8. |
| `max_retry_delay_ms` | Integer | no | 60000 | Maximum accepted retry delay, from 250 to 600000. |
| `tls_trust_certificate` | String | no | — | Optional source-local PEM or base64 DER X.509 trust anchor. Hostname verification remains active. |

## Authentication and read scope

Provide a token authorized for the requested resources through the deployment's secret mechanism. The personal views use the authenticated user's permissions and scope. The supervisory and Resource API employee records are separate views. The connector reads from the specified HTTPS installation and treats redirects as errors.

The eight Resource API views use ascending numeric IDs and continue after each nonempty page until a query returns an empty array. Each direct GET view is read once. A direct view reaching the API's published 500-record ceiling fails before emitting that response because its API definitions do not provide a continuation. Time windows and company-wide replacements for personal views are outside this connector's scope.

## Checkpoints

An active scan resumes from its saved resource, keyset position and emitted row count. A partial page is reread and must match the saved fingerprint before additional rows can be emitted. A saved terminal position requires no provider request. The same token, installation, selected resource order and page size are required for restore. Start a new scan after rotating the token.

Deputy can change data between requests. The scan does not obtain a tenant-wide snapshot. A restored reader fails if its current page has changed. HTTP 429 and other retryable reads use bounded retry intervals, including a valid `Retry-After` when present.

## Example

```hocon
env {
  job.mode = "BATCH"
}

source = [
  Deputy {
    base_url = "https://example.au.deputy.com"
    token = ${DEPUTY_TOKEN}
    resources = ["locations", "employees", "timesheets"]
    result_table_name = "deputy_records"
  }
]

sink = [
  Console {
    source_table_name = "deputy_records"
  }
]
```

[Deputy API setup](https://developer.deputy.com/docs/the-hello-world-of-deputy) · [Deputy Resource API](https://developer.deputy.com/docs/resource-api-objects)

<ChangeLog />
