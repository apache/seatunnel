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

import ChangeLog from '../changelog/connector-http-configcat.md';

# ConfigCat

The `ConfigCat` source reads management metadata from `https://api.configcat.com` using Public Management API credentials. Use a bounded batch with parallelism 1 and one resource selection. [Management API reference](https://configcat.com/docs/api/reference/configcat-public-management-api/)

| Resource | Scope | Identity |
| --- | --- | --- |
| `organizations` | Organizations visible to the credentials. | `organizationId` |
| `organization_members` | User list for each discovered organization. | `userId` |
| `products` | Products visible to the credentials. | `productId` |
| `tags` | Tag list for each discovered product. | `tagId` |
| `environments` | Environment list for each discovered product. | `environmentId` |

The source reads each array as one unpaged list. It visits parent lists in API order and records the parent for each child row. An empty list is valid. Each response is limited to 100,000 rows, 500,000 JSON tokens and the configured byte limit.

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `username` | string | yes | - | ConfigCat Public Management API username. |
| `password` | string | yes | - | ConfigCat Public Management API password. |
| `resource` | string | yes | - | One of the supported resources listed above. |
| `max_collections` | int | no | 10000 | Maximum accepted lists, including parent inventories and empty lists, from 1 to 100,000. |
| `connect_timeout_ms` | int | no | 10000 | TCP connection timeout in milliseconds, from 1 to 120,000. |
| `read_timeout_ms` | int | no | 30000 | Socket read timeout in milliseconds, from 1 to 300,000. |
| `request_deadline_ms` | int | no | 60000 | Shared budget for one list request and its retries, from 1 to 300,000 milliseconds. |
| `max_attempts` | int | no | 4 | Maximum GET attempts including the first, from 1 to 10. |
| `max_response_bytes` | int | no | 8388608 | Independent compressed and decompressed response limits, from 1,024 to 33,554,432 bytes. |
| `tls_trust_certificate` | string | no | JVM trust | Absolute path to a PEM or DER trust certificate on the engine worker. Hostname verification always applies. |

## Output and recovery

The three output columns are strings. `entity_id` is the listed identity. Numeric tag IDs become exact decimal strings in that column. `parent_id` is the discovered organization or product identifier for a child row and SQL null for a top-level row. `data` is the complete returned JSON object. Nested properties, optional values, and repeated identifiers in different parent collections are preserved.

A checkpoint records the raw positions and digests of currently active lists. For a child list, restore verifies the saved parent inventory before retrieving and verifying the corresponding child list. It skips previously published rows only after verification. Changed lists or unavailable parents fail the job. ConfigCat can change collections between requests.

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  ConfigCat {
    username = ${CONFIGCAT_USERNAME}
    password = ${CONFIGCAT_PASSWORD}
    resource = "tags"
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
