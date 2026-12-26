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

import ChangeLog from '../changelog/connector-http-everhour.md';

# Everhour

## Description

Reads six native resource families from fixed `https://api.everhour.com`, using the native `X-Api-Key` header. Only GET requests are issued; credentials are excluded from URLs, returned URLs are not followed, and construction/enumeration/reader initialization make no eager account check. The current [official documentation](https://developers.everhour.com/introduction) describes [per-endpoint pagination](https://developers.everhour.com/pagination) and [inclusive date ranges](https://developers.everhour.com/dates-and-timezones).

| Resource | Native path | Identity | Paging |
| --- | --- | --- | --- |
| projects | /projects | string id | page/limit |
| tasks | /projects/{project}/tasks | string id | page/limit |
| time_records | /projects/{project}/time | numeric id | page/limit |
| clients | /clients | numeric id | Complete returned array |
| time | /team/time | numeric id | page/limit |
| users | /team/users | numeric id | Complete returned array; limit omitted |

All six resources are selected by default, so time bounds must be supplied with the default selection. Resources must be nonempty and distinct; canonical traversal order is the table order. Tasks and project time automatically discover the complete project list, even if project records are not selected for output. Duplicate project records remain data when selected but expand child reads once per distinct native ID. Task duplicates across projects and the same time record in global/project time families are retained with their actual context.

Native platform prefixes such as as: or ev: remain in project IDs and are encoded as one URL path segment. Parent IDs must be nonblank valid UTF-8 strings of at most 512 characters, without slash, backslash, control characters or dot path segments. Supplied task project relationships and project-time task relationships must include the requested parent; metadata does not overwrite the original payload.

## Explicit time range

Selecting `time` or `time_records` requires both `start_date` and `end_date` in exact YYYY-MM-DD format. Both endpoints receive native from/to values, **inclusive at both ends**. Equal bounds select one day. End before start, invalid dates and incomplete pairs fail before HTTP. Directory-only selections may omit both dates; supplying either date still requires a valid pair.

This explicit requirement avoids the provider's current-day default for /team/time when from/to are omitted. It does not silently present today's data as historical coverage. Response date values for the two time families must be valid date-only strings inside the configured inclusive range; an invalid/out-of-range record fails its entire page. Other provider datetime fields remain unchanged in record; the connector applies no timezone conversion.

## Output

| Field | Type | Description |
| --- | --- | --- |
| resource | STRING | Selected family name. |
| project_id | STRING | Project's own ID or discovered parent; null for global directories/time. |
| id | STRING | Exact native string or normalized numeric ID. |
| record | STRING | Complete returned JSON, retaining nested values, nulls, time seconds and numeric precision. |

String record IDs must be nonblank and at most 4096 characters. Numeric IDs are normalized without double rounding, with precision/scale checks before exponent expansion and a 128-character canonical identity limit. IDs are not used to deduplicate records. Native time quantities and monetary fields are not converted to different units.

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `api_key` | string | Yes | `-` |
| `resources` | list | No | `All six resources below` |
| `start_date` | string | For time selections | `-` |
| `end_date` | string | For time selections | `-` |
| `page_size` | int | No | `100` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_projects` | int | No | `10000` |
| `max_rows_per_response` | int | No | `20000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

The key must be nonempty visible ASCII, at most 4096 characters. page_size is a connector request budget from 1 to 100, not a claim about a provider-wide hard maximum. It applies only to the four paginated families. Page numbers are 1-based; native bare arrays have no pagination headers, envelope or total. Full raw pages continue; a short/empty page ends the traversal. Clients are unpaged; users are read without their optional limiting parameter because that endpoint declares no page parameter. These directory arrays may exceed page_size and are not truncated.

max_pages_per_resource is 1 to 100000 for each paginated resource/project and includes the last empty probe when needed. A full page requiring continuation beyond the budget fails before publishing that page. max_projects caps distinct discovered IDs from 1 to 100000. max_rows_per_response independently caps each raw array from 1 to 100000. Whole-page identity/date/ownership and discovery validation precedes the first output row; limits fail rather than truncate.

max_response_bytes separately caps compressed wire and decoded bodies from 1024 to 67108864 bytes. Connect/attempt timeouts are 100 to 300000 ms. Whole-page operation time includes attempts, retries, waits, parsing and fingerprinting, is at least request_timeout_ms and at most 600000 ms. Additional retries range from 0 to 8, with waits bounded by max_retry_delay_ms (250 to 600000 ms) and remaining operation time. Eligible transport failures and HTTP 408/429/500/502/503/504 may retry. Authentication failures, redirects and invalid successful responses are not blindly replayed. Diagnostics omit credentials, provider bodies and nested transport causes.

Optional trust is one source-local inline PEM or Base64 DER X.509 certificate, at most 16384 characters. Hostname verification remains enabled and global trust is unchanged.

## Recovery and limitations

One active reader traverses resources/projects; extra subtasks finish idle. The reader yields the checkpoint lock between accepted records. State stores scope hashes binding key/resources/page_size/explicit dates, resource/parent index, committed full-page count, published row count, bounded project IDs and a complete raw-array digest. It excludes keys, raw records and certificates. Lists are deep-copied for assignments/snapshots. Project discovery commits only after selected page publication completes.

Partial replay validates the whole array before suffix output. Object-key reordering is accepted; changed records, array order or page length fails. Completed discovery, project and page transitions are not repeated; terminal recovery makes zero HTTP requests. Live data is not a transaction snapshot and no shared cross-job incremental watermark is provided. Account access, service availability and real-account interoperability remain external constraints; authored fixtures do not establish runtime acceptance.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  Everhour {
    api_key = ${EVERHOUR_API_KEY}
    resources = ["projects", "tasks", "time_records", "time"]
    start_date = "2024-02-01"
    end_date = "2024-02-29"
    page_size = 100
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
