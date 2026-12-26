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

import ChangeLog from '../changelog/connector-http-emailoctopus.md';

# EmailOctopus

## Description

Reads the account-level [campaigns](https://emailoctopus.com/api-documentation/v1/campaigns/get-all) and [lists](https://emailoctopus.com/api-documentation/v1/lists/get-all) collections. This source explicitly implements `/api/1.6`, which the provider labels [API v1 legacy](https://emailoctopus.com/api-documentation/v1); it does not implement the v2 protocol. Account access and continued availability of the legacy API are prerequisites.

Only GET requests to fixed `emailoctopus.com` are issued. The native legacy API requires `api_key` in the HTTPS query, not a Bearer or custom API-key header. The connector never logs request targets or includes provider error bodies/transport causes in its own diagnostics. Protect configuration and infrastructure access logs according to the legacy credential-delivery contract. Redirects and record-embedded URLs are not followed.

`resources` is an ordered nonempty distinct selection of `campaigns` and `lists`; both are selected by default. Full returned record JSON is preserved, including campaign HTML/plain-text content, list fields/counts, tags, nulls and precise numbers. This source does not request contacts or detailed reports, send messages or mutate lists. It performs full bounded scans without date predicates or a cross-job incremental watermark.

## Output

| Field | Type | Description |
| --- | --- | --- |
| resource | STRING | campaigns or lists. |
| id | STRING | Required nonblank native string id. |
| record | STRING | Complete returned native record JSON; formatting may change. |

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `api_key` | string | Yes | `-` |
| `resources` | list | No | `[campaigns, lists]` |
| `page_size` | int | No | `50` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

`page_size` is 1 to 100 and `max_pages_per_resource` is 1 to 100000. Responses exceeding the requested record count fail rather than truncate. `max_response_bytes` independently caps compressed wire and decoded bytes, from 1024 to 67108864. The API key is nonempty visible ASCII and at most 4096 characters.

Connect/attempt timeouts range from 100 to 300000 milliseconds. The whole-page deadline covers requests, retry waits, parsing and fingerprinting; it is at least the attempt timeout and at most 600000 milliseconds. `max_retries` permits 0 to 8 additional eligible GET attempts. HTTP 408/429/500/502/503/504 and eligible transport failures can retry; authentication failures, redirects and invalid successful responses stop without blind replay. Retry waits are bounded by the operation deadline and `max_retry_delay_ms` (250 to 600000).

The optional source-local anchor is one inline PEM or Base64 DER X.509 certificate, at most 16384 characters. Hostname verification remains enabled; global installation trust is unchanged.

## Pagination and recovery

Native pages start at 1. Every successful envelope must contain a data array and an explicit `paging.next`. Null ends the collection, including a full terminal page. A nonnull next link continues even after a short or empty page. Before publishing any row, the source checks the link's HTTPS host/port, exact current resource path, API key, limit and strictly next page. Duplicate/extra query parameters, changed credentials, user information, fragments, loops and page jumps fail. Only the validated page number is used to reconstruct the next request; the returned URL is not fetched or serialized.

One active reader scans resources in order; extra subtasks complete idle. Checkpoints retain account/resource/page-size scope, resource index, accepted page count, numeric page, published row count and a complete-envelope digest. Partial recovery validates all records and pagination before emitting only the unpublished suffix. Object-key reordering is accepted; content, array order or continuation changes fail. Completed pages/resources are not replayed, and terminal restoration sends no request. Keys, URLs, raw records and certificates are excluded from split state. Changing the API key, ordered resource selection or page size is rejected on restore.

Native pages reflect live lists rather than a transaction snapshot. Permissions, record changes and legacy API availability remain provider constraints.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  EmailOctopus {
    api_key = ${EMAILOCTOPUS_API_KEY}
    resources = ["campaigns", "lists"]
    page_size = 50
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
