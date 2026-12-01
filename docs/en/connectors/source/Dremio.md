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

import ChangeLog from '../changelog/connector-http-dremio.md';

# Dremio

`Dremio` reads the top-level catalog visible to an access token in a bounded SeaTunnel job. Use source parallelism 1. Each output row represents one native catalog entity. The source supports Dremio Software and the project-scoped Dremio Cloud API. [Software catalog API](https://docs.dremio.com/current/reference/api/catalog/) · [Cloud catalog API](https://docs.dremio.com/dremio-cloud/api/catalog/)

| Deployment | Native GET path | Authorization |
| --- | --- | --- |
| `SOFTWARE` | `/api/v3/catalog` on the configured coordinator | `Bearer <token>`, or `_dremio<token>` with `auth_scheme = "LEGACY"`. |
| `CLOUD` | `/v0/projects/{project_id}/catalog` | `Bearer <token>`. |

Configure the native API origin. For Dremio Cloud, select `CLOUD` and use your project UUID. The browser portal is separate from the API origin. Supply a raw token with catalog access. For Software, use the documented legacy self-contained header only if you need it for an authentication token. [Software authentication](https://docs.dremio.com/current/reference/api/#authentication) · [Cloud authentication](https://docs.dremio.com/dremio-cloud/api/#prerequisites)

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | Raw access or authentication token without the header prefix. |
| `deployment` | enum | no | `SOFTWARE` | `SOFTWARE` or `CLOUD`. |
| `auth_scheme` | enum | no | `BEARER` | `BEARER`, or `LEGACY` for Software. |
| `endpoint` | string | for Software | `https://api.dremio.cloud` in Cloud mode | HTTPS origin without path, query, fragment, or credentials. |
| `project_id` | string | for Cloud | | Dremio Cloud project UUID. |
| `trust_certificate` | string | for a custom Cloud origin | | Inline X.509 PEM chain for a private endpoint. The standard Cloud origin uses JVM trust. Software uses JVM trust when this option is omitted. |
| `max_attempts` | integer | no | `4` | Total attempts per read, including the first, from 1 to 6. |
| `request_timeout_ms` | integer | no | `30000` | Deadline for acquisition, retries and decoding, from 100 to 600000 milliseconds. |
| `max_response_bytes` | integer | no | `16777216` | Maximum decoded bytes per response, from 1024 to 33554432. |

## Output

| Column | Type | Native value |
| --- | --- | --- |
| `id` | string | Catalog entity ID. |
| `path` | array of strings | Ordered native path components. |
| `type` | string | Entity type. |
| `container_type` | string | Container type, when returned. |
| `tag` | string | Provider version tag, when returned. |
| `created_at` | string | Creation timestamp, when returned. |
| `project_id` | string | Requested Cloud project UUID. Null in Software mode. |
| `payload` | string | Complete native catalog entity as JSON. |

The source reads the root catalog response and emits its `data` entries in provider order. An empty catalog emits zero rows. The response is fully validated, with a 50,000-entry limit. Catalog children, table data, and SQL jobs are outside this source. Native version tags, permission fields when present, Unicode paths, and nested content are kept in the payload.

The connector validates HTTPS hostnames and keeps authentication on the configured origin. Bounded retry attempts apply to transient transport failures and HTTP 408, 429, 500, 502, 503 and 504. Valid `Retry-After` timing applies within the same deadline. A partial or malformed successful response fails.

A checkpoint stores the catalog scope, emitted count, and a fingerprint of the entire ordered array. After restoring a partial read, the source verifies the fingerprint before sending the remaining rows. Changes in item order or content can require a fresh scan. A terminal checkpoint makes zero provider requests. Resume with the original origin, authentication, project and size settings.

## Examples

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Dremio {
    endpoint = "https://dremio.example.net"
    token = ${DREMIO_TOKEN}
    plugin_output = "dremio_catalog"
  }
}
sink {
  Console {
    plugin_input = "dremio_catalog"
  }
}
```

For a Cloud project, use this source configuration with the same environment and sink.

```hocon
source {
  Dremio {
    deployment = "CLOUD"
    project_id = "73fca69a-0385-4781-8320-342a5063e492"
    token = ${DREMIO_TOKEN}
    plugin_output = "dremio_catalog"
  }
}
```

<ChangeLog />
