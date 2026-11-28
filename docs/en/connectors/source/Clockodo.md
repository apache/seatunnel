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

import ChangeLog from "../changelog/connector-http-clockodo.md";

# Clockodo

The Clockodo source reads projects, customers, services, time entries, and workforce records in a bounded batch. It uses the fixed HTTPS API at `my.clockodo.com`. Use a Clockodo login email and API key and provide an application name and technical contact for `X-Clockodo-External-Application`. The key's permissions determine visible records.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| token | String | Yes | - | Clockodo API key. |
| access_key | String | Yes | - | Clockodo login email. |
| application_name | String | Yes | - | Application identification. Use up to 128 printable ASCII characters without semicolons. |
| application_contact | String | Yes | - | Technical contact email included in the application header. |
| resources | List of strings | No | [] | Select the resource names below. An empty list reads the 16 resources in the current documented API. |
| start_date | String | No | Current UTC date minus 7 days | First UTC date `YYYY-MM-DD` or UTC instant `YYYY-MM-DDTHH:mm:ssZ`. An instant sets the exact start of the entries request and its UTC date starts the work-time scan. |
| end_date | String | No | Current UTC date | Last UTC date `YYYY-MM-DD` for entries and work times. It cannot precede the start date or be in the future. |
| years | List of integers | No | [] | Years for non-business days and user reports, read in ascending order. An empty list uses the current UTC year. Non-business days accept 2000 through 2037, and user reports accept 1910 through the earlier of next year and 2027, the maximum in the current API specification. |
| page_size | Integer | No | 1000 | Between 1 and 5000. Entries, users, and teams use at most 1000. |
| max_pages_per_collection | Integer | No | 10000 | Maximum native pages in a collection, from 1 to 100000. |
| max_pages_per_scan | Integer | No | 100000 | Maximum confirmed responses across all collections, years, and user slices, from 1 to 1000000. |
| max_unpaginated_items | Integer | No | 10000 | Maximum records in one unpaginated response, from 1 to 100000. |
| connect_timeout_ms | Integer | No | 10000 | TCP connect timeout, from 100 to 300000 milliseconds. |
| request_timeout_ms | Integer | No | 30000 | Deadline for one HTTPS attempt, from 100 to 300000 milliseconds. |
| operation_timeout_ms | Integer | No | 120000 | Total read deadline including retries and waits. Minimum `request_timeout_ms`, maximum 600000. |
| request_interval_ms | Integer | No | 0 | Minimum spacing between request attempts in milliseconds, from 0 to 60000. |
| max_retries | Integer | No | 3 | Additional attempts for retryable reads, from 0 to 8. |
| max_retry_delay_ms | Integer | No | 60000 | Maximum accepted delay for retry backoff or `Retry-After`, from 250 to 600000 milliseconds. |
| max_response_bytes | Integer | No | 8388608 | Maximum response size before and after decompression, from 256 to 16777216 bytes. |
| tls_trust_certificate | String | No | - | Optional PEM or base64 DER X.509 trust anchor used only by this source. HTTPS hostname validation still applies. |

## Resources

| Resource | GET path relative to `/api` | Read scope |
| --- | --- | --- |
| projects | `/v4/projects` | Paged |
| absences | `/v4/absences` | Visible collection |
| customers | `/v3/customers` | Paged |
| entries | `/v2/entries` | Paged, native UTC time period |
| holidays_carry | `/v3/holidaysCarry` | Visible collection |
| holidays_quota | `/v2/holidaysQuota` | Visible collection |
| lumpsum_services | `/v4/lumpSumServices` | Paged |
| non_business_days | `/v2/nonbusinessDays` | Per year |
| overtime_carry | `/v3/overtimeCarry` | Visible collection |
| services | `/v4/services` | Paged |
| surcharges | `/v2/surchargeModels` | Legacy route, explicit selection required |
| target_hours | `/targethours` | Visible collection |
| teams | `/v3/teams` | Paged |
| user_reports | `/userreports` | Per year, native annual summary |
| users | `/v3/users` | Paged |
| customers_projects | `/v2/users/{id}/access/customers-projects` | Single access object per visible user |
| work_times | `/v2/workTimes` | Per visible user, inclusive UTC date slices of up to 31 days |

`surcharges` uses the historical surcharge-model route. The current [Clockodo API specification](https://docs.clockodo.com/openapi.yaml) omits that route. Enable it only if your account supports it. An unavailable route fails the job with its HTTP status.

For entries, the source asks the API for `time_since` and `time_until`. The end is the next UTC midnight after a past `end_date`, or the scan start instant rounded down to a second for the current date. Each record retains its native `time_last_change` field when the API returns it. Treat entries as a batch over the requested API time period. Running a new job starts a new scan with that job's dates.

Both user-scoped resources read the visible users even when the users collection is omitted from the output. Work-time slices send `users_id`, `date_since`, and `date_until`. If the returned metadata indicates an additional page for a slice, the connector fails with a diagnostic because the documented operation has no page parameter.

## Output and recovery

The source outputs one table with five STRING columns. `resource` identifies the selected resource, `id` contains the native decimal record ID when provided, `user_id` contains the applicable user ID, `year` contains the request year or native year when applicable, and `record` contains the original record fields as JSON. User reports, access objects, and work-time days have a null `id`. The JSON preserves native units, numeric precision, nested fields, and nulls.

The batch uses a single active source reader. Checkpoints preserve frozen dates and the current resource, year, page, user, and row position. Recovery checks the saved page and any enclosing user page before continuing. A changed replay response fails visibly. The API serves live data, so a scan may observe changes between requests.

## Example

```hocon
env {
  job.mode = "BATCH"
}
source {
  Clockodo {
    token = ${CLOCKODO_API_KEY}
    access_key = ${CLOCKODO_EMAIL}
    application_name = "SeaTunnel"
    application_contact = "support@example.com"
    resources = ["projects", "entries", "work_times"]
    start_date = "2026-01-01"
    end_date = "2026-01-31"
    result_table_name = "clockodo"
  }
}
sink {
  Console {
    source_table_name = "clockodo"
  }
}
```

<ChangeLog />
