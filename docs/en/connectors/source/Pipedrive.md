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

import ChangeLog from '../changelog/connector-http-pipedrive.md';

# Pipedrive

> Pipedrive API v2 deals source connector

## Description

Reads deals using [`GET /api/v2/deals`](https://developers.pipedrive.com/docs/api/v1/Deals#getDeals).
This endpoint returns non-archived deals and, by default, excludes deleted deals. The source reads only records visible to the API-token user. It does not read archived deals, deleted records, other entities, or change events.

## Key Features

- [x] Batch
- [ ] Stream
- [ ] Exactly-once
- [ ] Column projection
- [ ] Parallelism

Set source parallelism to **1**. The connector uses the existing HTTP/JSON dependencies and requires no Pipedrive SDK.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| base_url | String | Yes | - | Explicitly trusted company API root, e.g. `https://your-company.pipedrive.com/api/v2`. Must end in `/api/v2` (optional trailing slash), with no user info, query, or fragment. |
| token | String | Yes | - | Personal API token, sent only in the `x-api-token` header. OAuth is not supported. |
| schema | Config | Yes | - | Nonempty schema mapped to each deal object, not the response envelope. |
| page_size | Int | No | 100 | Requested page size, from 1 to 500. |
| updated_since | String | No | - | Inclusive `update_time` lower bound in RFC3339 format, including seconds and an explicit offset. |
| updated_until | String | No | - | Exclusive `update_time` upper bound in RFC3339 format, including seconds and an explicit offset. Must be after `updated_since` when both are set. |
| retry | Int | No | 3 | Additional attempts per page for HTTP 429 and 5xx, from 0 to 10. Other statuses, transport errors and malformed responses fail the job. |
| retry_backoff_ms | Int | No | 1000 | Initial exponential retry delay, from 1 to 60000 ms, capped at 60000 ms. |
| request_timeout_ms | Int | No | 30000 | Connection, connection-pool and socket inactivity timeout, from 1 to 300000 ms. This is not a whole-job deadline. |
| allow_insecure_http | Boolean | No | false | Permit HTTP only for isolated test fixtures with dummy tokens. Never enable for a real token. |
| common-options | Config | No | - | [Source common options](../common-options/source-common-options.md). |

## Authentication and pagination

Use the company API root associated with the token. Requests use HTTPS by default and redirects are never followed. Do not put a token in `base_url`; provide it through secret configuration such as the environment substitution in the example.

The reader requests stable `id` ascending order and follows the opaque `additional_data.next_cursor` without interpreting or persisting it. A null cursor ends the batch, including a full final page. An empty intermediate page with a next cursor continues. Missing/malformed cursor metadata, a repeated cursor, an unsuccessful API envelope, duplicate JSON object keys, or a row that cannot be converted by the JSON format fails the job instead of reporting a successful empty read. Individual responses are limited to 32 MiB after decompression. Exceeding this limit fails with an explicit message to reduce `page_size`.

To detect pagination cycles, the reader tracks up to 100,000 cursors per batch. Each cursor can contain up to 4,096 UTF-16 code units, with a total limit of 8,388,608 code units per batch. Exceeding any limit fails the job before the reader emits rows from that page. If the history fills up, split the scan into smaller time ranges using `updated_since` and `updated_until`.

For HTTP 429/5xx, a valid `Retry-After` header (seconds or HTTP date) takes precedence over exponential backoff. If it requires more than 60 seconds, the job fails explicitly so it can be retried later; it does not retry before the server's requested time. Missing or malformed headers use the configured backoff. Cancellation aborts active HTTP requests and wakes retry waits.

## Schema and recovery

The connector requests the default deal fields. It does not send `include_fields`, `include_labels` or `include_option_labels`; adding such optional fields to the schema does not request them from the API. Custom field keys are the API's 40-character hashes, not their display names. Use ROW for custom fields with mixed types; MAP requires a common value type.

Fields are selected by name from each `data` object. Undeclared fields are ignored and missing fields become null. Nested values use the existing JSON format's ROW/MAP/ARRAY conversion. Use an appropriate DECIMAL type for amounts and STRING for RFC3339 timestamps when preserving the original offset is required.

This is a bounded API scan, **not a transactional snapshot or CDC feed**. Records can change or become invisible while pages are being fetched; date filters do not freeze the data. Checkpoints retain the whole split, and recovery starts from the first page with the same configured filters. Previously emitted records can therefore be emitted again. Use an idempotent/upsert sink keyed by deal ID if deduplication is needed. The connector does not persist a cross-job incremental watermark; callers manage successive date windows.

## Example

Set `PIPEDRIVE_API_TOKEN` in the runtime environment before submission. `Console` is suitable for a development sandbox; choose the destination appropriate for your data.

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}
source {
  Pipedrive {
    base_url = "https://your-company.pipedrive.com/api/v2"
    token = ${PIPEDRIVE_API_TOKEN}
    page_size = 100
    updated_since = "2026-01-01T00:00:00Z"
    updated_until = "2026-02-01T00:00:00Z"
    schema {
      fields {
        id = bigint
        title = string
        value = "decimal(30, 8)"
        currency = string
        status = string
        update_time = string
      }
    }
  }
}
sink {
  Console {}
}
```

<ChangeLog />
