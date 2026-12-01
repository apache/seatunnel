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

import ChangeLog from '../changelog/connector-http-datascope.md';

# DataScope

The DataScope source reads locations, form answers, list elements and notifications in a bounded job with source parallelism 1. It sends the project API key as the value of the HTTPS `Authorization` header. The DataScope user associated with the key needs export permission for form answers. [DataScope API reference](https://dscope.github.io/docs/)

## Resources

| Resource | Native request relative to `/api/external` | Behavior |
| --- | --- | --- |
| `locations` | `GET /locations` | One native array of visible locations. |
| `answers` | `GET /v2/answers` | Offset paging in each creation-date window. Preserves the flat v2 response, including dynamic form questions. |
| `lists` | `GET /metadata_objects` | One native array of list elements, optionally scoped by `metadata_type`. |
| `notifications` | `GET /notifications` | One native array per creation-date window. Keeps notification URLs as record values. |

Answers use `limit` and `offset` and advance by the number of records received before date filtering. An empty answer page completes the window. Locations, list elements and notifications use the documented array reads. The source fails on malformed records, duplicate IDs within a response and IDs repeated across adjacent answer pages. [Answers](https://dscope.github.io/docs/#get-all-answers) · [Locations](https://dscope.github.io/docs/#get-all-locations) · [Lists](https://dscope.github.io/docs/#get-all-list-elements) · [Notifications](https://dscope.github.io/docs/#list-last-notifications)

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | DataScope API key. |
| `resources` | list of strings | no | `["locations", "answers", "lists", "notifications"]` | Ordered, nonempty subset of resources. |
| `start_date` | string | conditional | | Inclusive start. Required for answers and notifications. Accepts an account date `YYYY-MM-DD`, an ISO 8601 timestamp with offset, or a local time `dd/MM/yyyy HH:mm`. |
| `end_date` | string | no | scan start time | Exclusive account date `YYYY-MM-DD`. Defaults to the instant the enumeration starts, retained on restore. Applies to answers and notifications. |
| `account_timezone` | string | no | `UTC` | Account timezone as an IANA zone or fixed offset. Use the timezone configured in DataScope for its date filters. |
| `window_days` | integer | no | `7` | Local calendar days in each answer or notification window, from 1 to 30. |
| `metadata_type` | string | no | | Native DataScope list code for `lists`. Omit it to use the API's default list scope. |
| `page_size` | integer | no | `200` | Requested rows per answer page, from 1 to 200. |
| `max_requests` | integer | no | `10000` | Logical response budget for one scan, from 1 to 100000. |
| `max_attempts` | integer | no | `4` | Attempts per read, including the first, from 1 to 6. |
| `min_request_interval_ms` | integer | no | `1000` | Worker-local spacing after each HTTP attempt, from 0 to 240000 ms. |
| `request_timeout_ms` | integer | no | `30000` | Deadline including pacing, retries and decoding, from 100 to 300000 ms. Must exceed `min_request_interval_ms`. |
| `max_response_bytes` | integer | no | `8388608` | Maximum decoded bytes per response, from 1024 to 33554432. |
| `endpoint` | string | no | `https://www.mydatascope.com` | HTTPS origin without a path, user information or query. |
| `trust_certificate` | string | conditional | | Worker-local X.509 PEM file required for a custom endpoint. The default origin uses JVM trust. |

## Date windows and recovery

Answers and notifications are filtered on `created_at`. Each request covers a date range that overlaps the preceding window, and the source retains only records in the precise half-open output interval. Answers use ISO dates on the wire and notifications use `dd/MM/yyyy`. Native offset timestamps keep their original text in the output. Ambiguous or nonexistent local times at daylight-saving changes fail the read. [Answer date parameters](https://help.mydatascope.com/es/articles/3833022-puedo-conectar-datascope-a-powerbi) · [Notification date parameters](https://dscope.github.io/docs/#list-last-notifications)

Checkpoints keep the frozen scan end, resource, window, offset and published row count. If a partially emitted response is fetched again, the source verifies its fingerprint before emitting the suffix. Provider offset paging operates on live data and concurrent changes can shift page boundaries. Start a later scan with an explicit date or timestamp when scheduling recurring exports.

The source retries transient GET failures within the original deadline. It observes a supplied `Retry-After` and backs off on 429 responses without that header. DataScope counts requests per source IP, so concurrent jobs can share the same provider rate limit. [DataScope rate limits](https://dscope.github.io/docs/#rate-limiting)

## Output

| Field | Type | Description |
| --- | --- | --- |
| `resource` | string | One of the selected resources. |
| `record_id` | string | Native ID as text, including exact decimal integer IDs. |
| `created_at` | nullable string | Native timestamp text when available. |
| `payload` | string | Complete JSON record with its original fields and numeric precision. |

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DataScope {
    token = ${DATASCOPE_TOKEN}
    resources = ["locations", "answers", "lists", "notifications"]
    start_date = "2026-10-01"
    end_date = "2026-11-01"
    account_timezone = "America/Santiago"
    plugin_output = "datascope_records"
  }
}
sink {
  Console {
    plugin_input = "datascope_records"
  }
}
```

## Change Log

<ChangeLog />
