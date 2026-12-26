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

import ChangeLog from '../changelog/connector-http-countercyclical.md';

# Countercyclical

The `Countercyclical` source exports investments or memos available to a workspace API key. Use a bounded batch task with parallelism 1. Each job reads one selected v1 collection from `https://api.countercyclical.io`. [Investments API](https://docs.countercyclical.io/developers/endpoints-catalog/investments.md) [Memos API](https://docs.countercyclical.io/developers/endpoints-catalog/memos.md)

## Options

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `token` | string | - | Required. Workspace API key sent via `X-API-Key`. |
| `resource` | string | - | Required. `investments` or `memos`. |
| `page_size` | int | 100 | Requested records per page, from 1 to 200. |
| `max_pages` | int | 10000 | Maximum pages including the empty terminal page, from 1 to 100,000. |
| `connect_timeout_ms` | int | 10000 | TCP connect timeout, from 1 to 120,000 ms. |
| `read_timeout_ms` | int | 30000 | Socket read timeout, from 1 to 300,000 ms. |
| `request_deadline_ms` | int | 60000 | Total budget for a page request and all retries, from 1 to 300,000 ms. |
| `max_attempts` | int | 4 | Maximum GET attempts including the first, from 1 to 10. |
| `max_response_bytes` | int | 8388608 | Independent wire and decompressed body limits, from 1,024 to 33,554,432 bytes. |
| `tls_trust_certificate` | string | JVM | Absolute path to a PEM or DER trust certificate on the worker. |

## Results and recovery

The two output columns are strings. `entity_id` contains the original nonblank ID, and `data` contains the entire JSON object, including financial precision, nested properties, nulls, and optional fields. Memo body markup remains plain data.

The source advances pages from 1 until the provider returns an empty array. A short page may reflect a service-side limit. The source continues even when the returned size is smaller than requested. Repeated recent pages or overlapping adjacent page IDs fail explicitly. Workspace changes between requests can affect results. Page numbers provide no workspace snapshot.

Checkpoints store the raw page offset and hashes. Restore verifies the saved page and record order before skipping published rows. A completed split restores without requests. Retries respect the response's Retry-After and the documented absolute rate-limit reset within the configured request budget. [Rate limiting](https://docs.countercyclical.io/developers/rate-limiting.md)

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Countercyclical {
    token = ${COUNTERCYCLICAL_API_KEY}
    resource = "investments"
    page_size = 100
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
