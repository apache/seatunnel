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

import ChangeLog from '../changelog/connector-http-dockerhub.md';

# DockerHub

The DockerHub source reads public repository metadata for a Docker Hub user or organization.
Install `connector-http-dockerhub` and set source parallelism to 1 for a bounded job.

The connector uses the public namespace listing API on `https://hub.docker.com`. It requests
pages ordered by name, verifies the HTTPS hostname, and rejects redirects. The namespace listing
supports anonymous access. See the [Docker Hub API reference](https://docs.docker.com/reference/api/hub/latest/operations/listNamespaceRepositories/).

| Column | Type | Description |
| --- | --- | --- |
| `entity_id` | STRING | Repository identity in `namespace/name` form |
| `namespace` | STRING | Configured Docker Hub user or organization |
| `name` | STRING | Repository name |
| `data` | STRING | Compact JSON preserving the returned repository fields |

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `namespace` | string | yes | | Lowercase Docker Hub user or organization name |
| `page_size` | int | no | 10 | Requested repositories per page, from 1 to 100 |
| `max_pages` | int | no | 10000 | Maximum repository pages, from 1 to 100000 |
| `connect_timeout_ms` | int | no | 10000 | Per-attempt TCP connection timeout |
| `read_timeout_ms` | int | no | 30000 | Per-attempt socket read timeout |
| `request_deadline_ms` | int | no | 120000 | Total time for one page, including rate-limit waits and retries |
| `max_attempts` | int | no | 4 | Maximum GET attempts per page, from 1 to 10 |
| `max_response_bytes` | int | no | 8388608 | Independent limits for wire and decoded response bytes |
| `tls_trust_certificate` | string | no | | Absolute worker path to an optional PEM or DER trust anchor |

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DockerHub {
    namespace = "apache"
  }
}
sink {
  Console {}
}
```

## Pagination and recovery

The source validates next-page links and constructs each request on the configured namespace
path. It stops when Docker Hub returns a null next link. Counts can change during a scan.

Checkpoints save the next page or the position within a partially emitted page. During restore,
the reader checks that page's records and continuation before applying the saved offset. Keep
the same namespace, page size and page budget when restoring. The namespace listing is live.
Changes between pages can affect which records appear, and a fresh job can repeat records.

## Changelog

<ChangeLog />
