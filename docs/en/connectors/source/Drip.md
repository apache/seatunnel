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

import ChangeLog from '../changelog/connector-http-drip.md';

# Drip

`Drip` reads accessible accounts and account-level resources from the Drip v2 API in a bounded SeaTunnel job. Configure source parallelism 1. Supply a personal API token as `token`. The client sends the token as the Basic authentication username with an empty password, over HTTPS. [Drip authentication](https://developer.drip.com/#authentication)

## Resources

| Resource | Native GET path after `/v2` | Native pagination |
| --- | --- | --- |
| `accounts` | `/accounts` | None |
| `broadcasts` | `/{account_id}/broadcasts` | `page`, `per_page` up to 100 |
| `campaigns` | `/{account_id}/campaigns` | `page` |
| `users` | `/user` | None |
| `workflows` | `/{account_id}/workflows` | `page` |
| `subscribers` | `/{account_id}/subscribers` | `page`, `per_page` up to 1000 |
| `custom_fields` | `/{account_id}/custom_field_identifiers` | None |
| `conversions` | `/{account_id}/goals` | None |
| `events` | `/{account_id}/event_actions` | `page`, `per_page` up to 1000 |
| `tags` | `/{account_id}/tags` | None |
| `webhooks` | `/{account_id}/webhooks` | None |

The source discovers account IDs once when account rows or account-level resources are selected. When selected, accounts are emitted first. The other selected resources are scanned in configuration order, using every discovered account for each account-scoped resource. A job selecting only `users` needs no account request. Subscriber and broadcast lists use the provider's defaults, which include active subscribers and exclude deleted broadcasts. [Drip API resources and paging](https://developer.drip.com/#pagination)

Paged results are validated using `meta.page`, `meta.count`, `meta.total_pages` and `meta.total_count`. The source follows the declared page count, including after a short nonempty page. Inconsistent totals, overlapping adjacent pages, or non-progressing metadata fail explicitly. The API serves live lists, where a change can shift entries across pages.

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | Drip personal API token. |
| `resources` | list of strings | no | All eleven in table order | Nonempty, ordered subset. |
| `endpoint` | string | no | `https://api.getdrip.com` | HTTPS origin without a path, query, fragment, or credentials. |
| `trust_certificate` | string | for a custom origin | | Inline X.509 PEM chain. The standard endpoint uses JVM trust. |
| `page_size` | integer | no | `100` | Page size where the endpoint accepts `per_page`, from 1 to 1000. Broadcasts are capped at 100. |
| `max_requests` | integer | no | `10000` | Maximum logical responses in one scan, including account discovery, from 1 to 100000. HTTP retries do not take additional logical slots. |
| `max_attempts` | integer | no | `4` | Attempts per response, including the first, from 1 to 6. |
| `min_request_interval_ms` | integer | no | `1000` | Minimum worker-local gap after an attempt, from 0 to 240000 milliseconds. |
| `request_timeout_ms` | integer | no | `30000` | Deadline for one response, including pacing, retries and decoding, from 100 to 600000 milliseconds. Must exceed the request interval. |
| `max_response_bytes` | integer | no | `16777216` | Maximum decoded bytes per response, from 1024 to 33554432. |

The client uses TLS hostname verification, and sends credentials only to the configured origin. It honors seconds or HTTP dates in `Retry-After` within its deadline. After an HTTP 429 without retry timing, the provider advises waiting an hour. Since that exceeds the supported response deadline, the job fails without an early retry. Account discovery supports up to 10,000 accounts. Other unpaged responses support up to 50,000 entries. [Drip rate limits](https://developer.drip.com/#rate-limiting)

## Output and recovery

| Field | Type | Description |
| --- | --- | --- |
| `resource` | string | Resource name. |
| `account_id` | string | Native account ID. Null for the authenticated user. |
| `record_id` | string | Native account or entity ID, user email, or exact custom field, event action or tag name. |
| `payload` | string | Complete native object or JSON-encoded string item. |

The checkpoint stores the discovered account IDs, next request position and the partial response fingerprint with its emitted row count. A restored child reuses the saved accounts. After a partial publication, the source verifies the complete response before emitting its remainder. A terminal checkpoint makes no HTTP requests.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Drip {
    token = ${DRIP_TOKEN}
    resources = ["accounts", "subscribers", "tags", "events"]
    plugin_output = "drip_records"
  }
}
sink {
  Console {
    plugin_input = "drip_records"
  }
}
```

<ChangeLog />
