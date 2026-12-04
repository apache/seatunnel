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

import ChangeLog from '../changelog/connector-http-dwolla.md';

# Dwolla

## Description

Reads Dwolla customers, customer funding sources, events, exchange partners, and the business classification directory. The connector uses the HAL list endpoints and preserves the full JSON record for each result. Business classifications retain their nested industry classifications.

Customer, funding source, event, and exchange partner records use the local half-open creation window `[start_date, end_date)`. For funding sources, the connector traverses customers of any creation date because an older customer can have a newly created funding source. The business classification directory is read in full even when the configured time bounds are equal. A missing creation timestamp on a dated record fails the read.

Dwolla retains events for 30 days. A job can read the events visible within that retention period. See the [Dwolla API reference](https://developers.dwolla.com/api-reference) and [event schema](https://github.com/Dwolla/dwolla-openapi/blob/607e27de881aacf06c3e3a7dd267952cc10504da/specs/resources/events/listEvents.yml).

## Output

| Field | Type | Description |
|-------|------|-------------|
| resource | STRING | Selected resource name. |
| id | STRING | Native resource ID. |
| customer_id | STRING | Parent customer ID for funding sources. Null for other resources. |
| created_at | STRING | Native creation timestamp normalized to ISO 8601 UTC. Null for business classifications. |
| record | STRING | Complete result as JSON, preserving nested fields and values. JSON formatting may change. |

## Options

| Name | Type | Required | Default | Description |
|------|------|----------|---------|-------------|
| access_key | string | Yes | - | Dwolla application key for the selected environment. |
| secret_key | string | Yes | - | Dwolla application secret for OAuth client credentials. |
| environment | string | No | `production` | `production` uses `api.dwolla.com`, and `sandbox` uses `api-sandbox.dwolla.com`. |
| start_date | string | Yes | - | Inclusive creation lower bound as an ISO 8601 timestamp with an offset. |
| end_date | string | No | Scan start time | Exclusive creation bound, frozen when the scan starts. |
| resources | list | No | `[customers, funding_sources, events, exchange_partners, business-classifications]` | Nonempty ordered list of distinct resources. |
| page_size | int | No | 25 | Requested page size for customers and events, from 1 to 200. |
| max_pages_per_resource | int | No | 10000 | Request page limit per resource or customer partition, from 1 to 10,000. |
| max_customer_partitions | int | No | 100000 | Maximum customer partitions used to read funding sources, from 1 to 1,000,000. |
| max_rows_per_response | int | No | 20000 | Maximum records in a single response, from 1 to 100,000. |
| max_response_bytes | int | No | 16777216 | Independent wire and decoded byte limit per HTTPS response, from 1,024 to 67,108,864. |
| connect_timeout_ms | int | No | 10000 | TCP connect timeout, from 100 to 300,000 milliseconds. |
| request_timeout_ms | int | No | 30000 | Deadline per HTTPS attempt, from 100 to 300,000 milliseconds. |
| operation_timeout_ms | int | No | 120000 | Total read deadline including token acquisition and retries, from the request timeout to 600,000 milliseconds. |
| max_retries | int | No | 3 | Additional attempts for eligible requests, from 0 to 8. |
| max_retry_delay_ms | int | No | 60000 | Maximum accepted retry delay, from 250 to 600,000 milliseconds. |
| tls_trust_certificate | string | No | JVM trust store | Optional inline PEM or Base64 DER X.509 trust anchor. Hostname verification stays enabled. |
| common-options |  | No |  | [Source common options](../common-options/source-common-options.md). |

The connector acquires and renews an application access token using OAuth client credentials. Resource operations are read-only. A request follows a HAL continuation only within the same environment, resource, and customer partition.

The source runs as one bounded split. A checkpoint saves the frozen date range and the current HAL and customer positions. Recovery verifies a partial page and, for a funding-source partition, its parent page before emitting the remainder. Restore requires the same application key, environment, page size, resource order, and date configuration. The application secret can rotate for that key. Provider lists can change during a scan. Set the time window for each independent job.

## Example

```hocon
env {
  job.mode = "BATCH"
}
source {
  Dwolla {
    environment = "sandbox"
    access_key = ${DWOLLA_ACCESS_KEY}
    secret_key = ${DWOLLA_SECRET_KEY}
    start_date = "2026-11-01T00:00:00Z"
    end_date = "2026-11-15T00:00:00Z"
    resources = ["customers", "funding_sources", "events"]
  }
}
sink {
  Console {}
}
```

## Changelog

<ChangeLog />
