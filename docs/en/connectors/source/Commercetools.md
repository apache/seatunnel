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

import ChangeLog from '../changelog/connector-http-commercetools.md';

# commercetools

The `Commercetools` source reads one collection from one project in a bounded batch with parallelism 1.

| Resource | Default OAuth scope |
| --- | --- |
| `customers` | `view_customers:<project_key>` |
| `discount_codes` | `view_discount_codes:<project_key>` |
| `orders` | `view_orders:<project_key>` |
| `payments` | `view_payments:<project_key>` |
| `products` | `view_products:<project_key>` |

## Region and OAuth scopes

Supported regions are `us-central1.gcp`, `us-east-2.aws`, `europe-west1.gcp`, `eu-central-1.aws`, and `australia-southeast1.gcp`. The equivalent legacy configuration supplies the cloud as `host` and the short region separately. The source pairs the region's authorization and API hosts and obtains an expiring token with client credentials. It uses the token only on the selected API host. [API authorization](https://docs.commercetools.com/api/authorization)

Use an OAuth client with the default read scope above. If an existing client uses a different supported scope, `scope` accepts the same-project `manage_project` scope or the documented alternatives `view_orders` for Discount Codes and `view_published_products` for published Products. The published-products scope can restrict returned results. Scope changes affect the checkpoint identity.

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `resource` | string | Yes | - | One of the resources above. |
| `region` | string | Yes | - | The project region from the list below. |
| `host` | string | No | - | Legacy cloud provider, either `gcp` or `aws`. It must match the region. |
| `project_key` | string | Yes | - | The key of the project to query. |
| `client_id` | string | Yes | - | OAuth client identifier for the project. |
| `client_secret` | string | Yes | - | OAuth client secret sent only to the regional authorization service. |
| `scope` | string | No | resource read scope | Optional same-project override. See OAuth scopes below. |
| `start_date` | string | Yes | - | Inclusive lower bound for `lastModifiedAt`. |
| `end_date` | string | No | first poll time | Inclusive upper bound for `lastModifiedAt`. |
| `page_size` | int | No | 500 | Number of requested results, from 1 to 500. |
| `max_pages` | int | No | 10000 | Maximum accepted query pages, from 1 to 100,000. |
| `connect_timeout_ms` | int | No | 10000 | TCP connection timeout in milliseconds, from 1 to 120,000. |
| `read_timeout_ms` | int | No | 30000 | Socket read timeout in milliseconds, from 1 to 300,000. |
| `request_deadline_ms` | int | No | 60000 | Shared time for one page query including token acquisition and retries, from 1 to 300,000 milliseconds. |
| `max_attempts` | int | No | 4 | Maximum attempts for the page query or a token acquisition, including the first, from 1 to 10. |
| `max_response_bytes` | int | No | 8388608 | Independent compressed and decoded response byte limits, from 1,024 to 33,554,432. |
| `tls_trust_certificate` | string | No | JVM trust | Engine-local absolute path to a PEM or DER trust certificate. Hostname verification always applies. |

## Rows and recovery

The source emits three string columns. `entity_id` is the resource ID, `last_modified_at` is normalized to UTC, and `data` is the complete JSON record as returned by the API. Resource versions and money representations such as `centAmount`, `fractionDigits` and `preciseAmount` stay in the payload.

Date bounds accept a UTC calendar date at midnight or an ISO offset timestamp with up to millisecond precision. Both bounds are inclusive. If `end_date` is omitted, the source freezes it at the first read. It queries the fixed window in ascending ID order and continues after the last ID of each full page. This allows records with equal modification timestamps and avoids the API's offset cap. [Pagination](https://docs.commercetools.com/api/general-concepts#iterate-over-all-elements)

A checkpoint records the frozen end, the page's prior ID cursor and the next raw position. Restore authenticates again and checks a partially consumed page's digest before skipping its saved rows. Data changed or deleted on the service can change later query results or invalidate a replayed page.

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Commercetools {
    region = "europe-west1.gcp"
    project_key = "sample-shop"
    client_id = ${COMMERCETOOLS_CLIENT_ID}
    client_secret = ${COMMERCETOOLS_CLIENT_SECRET}
    resource = "orders"
    start_date = "2026-01-01"
    end_date = "2026-02-01T00:00:00Z"
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
