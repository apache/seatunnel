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

import ChangeLog from '../changelog/connector-http-copper.md';

# Copper

The `Copper` source exports people, projects, companies, or opportunities from the Copper Developer API. Use a bounded batch job with parallelism 1 and one resource. The connector issues read-only search requests to `https://api.copper.com/developer_api/v1`. [Copper Developer API search pagination](https://developer.copper.com/introduction/pagination.html)

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `username` | string | yes | - | Email address of the developer API token owner. |
| `token` | string | yes | - | Developer API token. |
| `resource` | string | yes | - | One of `people`, `projects`, `companies`, or `opportunities`. |
| `minimum_created_date` | long | no | 0 | Inclusive minimum creation time in Unix seconds, from 0 through 253402300799. |
| `maximum_created_date` | long | no | job initialization time | Inclusive maximum creation time in Unix seconds within the same range. Must be at least the minimum. |
| `page_size` | int | no | 200 | Requested records per page, from 1 to 200. |
| `max_pages` | int | no | 10000 | Maximum accepted search responses, including subdivision probes and empty responses, from 1 to 100,000. |
| `connect_timeout_ms` | int | no | 10000 | TCP connection timeout in milliseconds, from 1 to 120,000. |
| `read_timeout_ms` | int | no | 30000 | Socket read timeout in milliseconds, from 1 to 300,000. |
| `request_deadline_ms` | int | no | 60000 | Time budget for one search and its retries, from 1 to 300,000 milliseconds. |
| `max_attempts` | int | no | 4 | Maximum search attempts, from 1 to 10. |
| `max_response_bytes` | int | no | 8388608 | Independent limits for compressed and decompressed bytes, from 1,024 to 33,554,432. |
| `tls_trust_certificate` | string | no | JVM trust | Absolute path to a PEM or DER trust certificate on the engine worker. Hostname verification always applies. |

## Output and recovery

The output columns are `entity_id` (BIGINT), `date_created` (BIGINT Unix seconds), and `data` (STRING). The JSON data retains the full response record, including optional values, nested properties, and exact numbers.

The source freezes the inclusive creation-time range when its split is initialized. It requests pages in ascending creation order. A short or empty page ends a window. Copper caps search results at 100,000 records per filter. When a window's first page is full and the provider estimate reaches that cap, the source searches two consecutive creation-time windows before publishing records from the original window. If a search still reaches the cap, the source fails explicitly. A single creation second cannot be subdivided.

Checkpoints store the frozen range, pending windows, raw page offset and digests. Any partially published page is fetched and verified before skipping saved rows. A completed traversal performs no requests after restore. Copper can change data between searches, and docs do not specify an ordering among records with the same creation second. For a consistent export, keep that data stable throughout the job.

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Copper {
    username = ${COPPER_USER_EMAIL}
    token = ${COPPER_API_TOKEN}
    resource = "opportunities"
    minimum_created_date = 1704067200
    maximum_created_date = 1735689599
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
