import ChangeLog from '../changelog/connector-http-freshdesk.md';

# Http-Freshdesk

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

> Freshdesk Tickets source connector

## Description

Reads tickets from one Freshdesk account with [`GET /api/v2/tickets`](https://developers.freshdesk.com/api/#list_all_tickets). Run the source in batch mode at parallelism 1. The API supplies the current ticket records, and `updated_since` selects which updates to include. Deleted and spam tickets are excluded by the API's default behavior.

## Key Features

- [x] Batch
- [ ] Stream
- [ ] Exactly-once
- [ ] Parallelism

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| base_url | String | Yes | - | Trusted HTTPS origin for one Freshdesk account, such as `https://example.freshdesk.com`. |
| token | String | Yes | - | Freshdesk API key. It is sent as the username in HTTP Basic authentication with `X` as the password. |
| updated_since | String | Yes | - | ISO-8601 timestamp passed to the ticket list API. |
| schema | Config | Yes | - | Output fields defined with SeaTunnel's JSON schema mapping. |
| page_size | Int | No | 100 | Tickets per request, from 1 to 100. |
| retry | Int | No | 3 | Additional attempts per page on HTTP 429 or 5xx, from 0 to 10. |
| retry_backoff_ms | Int | No | 1000 | Initial retry delay in milliseconds, from 1 to 60000. A valid `Retry-After` header takes precedence. The job fails when the server requires a wait over 60 seconds. |
| request_timeout_ms | Int | No | 30000 | Connection, pool acquisition and socket timeout in milliseconds, from 1 to 300000. |
| allow_insecure_http | Boolean | No | false | Allow HTTP for isolated test fixtures with dummy credentials. |

The source follows the pagination indicated by the API's `Link` header and keeps the original date filter on every request. Freshdesk limits ticket listing to 300 pages. The job fails if the last permitted page is full or advertises another page. If that happens, use a more recent `updated_since`.

Freshdesk pagination can change while tickets are updated. A restarted split reads again from page 1, so pipelines that retry should handle duplicate ticket IDs.

## Task Example

Using a Zeta batch job, set `base_url` and provide the API key through your job secret configuration.

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  Freshdesk {
    base_url = "https://example.freshdesk.com"
    token = "${freshdesk_token}"
    updated_since = "2026-01-01T00:00:00Z"
    schema {
      fields {
        id = bigint
        status = int
        priority = int
        created_at = string
        updated_at = string
      }
    }
  }
}

sink {
  Console {}
}
```

## Changelog

<ChangeLog />
