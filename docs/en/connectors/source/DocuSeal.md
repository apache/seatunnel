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

import ChangeLog from '../changelog/connector-http-docuseal.md';

# DocuSeal

## Description

Reads DocuSeal submissions, templates, and submitters in a bounded batch. Each output row identifies its resource and preserves the complete JSON object returned by that list endpoint.

The source scans by resource ID and applies the half-open update window `[start_date, end_date)` locally. It follows the API's numeric continuation ID through short or empty pages that provide one. A record with a missing or invalid `updated_at` fails the read because its inclusion cannot be determined. Each resource uses the provider's default list scope. Document URLs remain part of the JSON metadata.

The US and EU cloud API bases are `https://api.docuseal.com` and `https://api.docuseal.eu`. For an on-premises deployment exposing these list APIs, use its HTTPS base with the `/api` path. Obtain an API key from the matching installation. See the [DocuSeal API reference](https://www.docuseal.com/docs/api) and [API base examples](https://www.docuseal.com/resources/automate-with-n8n).

## Output

| Field | Type | Description |
|-------|------|-------------|
| resource | STRING | `submissions`, `templates`, or `submitters`. |
| id | BIGINT | Positive native record ID. |
| updated_at | STRING | Update timestamp normalized to UTC, including available fractional seconds. |
| record | STRING | Complete native JSON object, including nested fields, null values, and numeric values. JSON formatting may change. |

## Options

| Name | Type | Required | Default | Description |
|------|------|----------|---------|-------------|
| token | string | Yes | - | DocuSeal API key sent in the `X-Auth-Token` header. |
| start_date | string | Yes | - | Inclusive `updated_at` lower bound. Use an ISO 8601 timestamp with an offset. |
| end_date | string | No | Scan start time | Exclusive update bound, frozen when the scan starts. Equal bounds produce no rows. |
| api_url | string | No | `https://api.docuseal.com` | HTTPS base at the origin root or `/api`. The URL can include a port. User info, query, and fragment are disallowed. |
| resources | list | No | `[submissions, templates, submitters]` | Nonempty ordered selection of distinct resources. |
| page_size | int | No | 10 | Native list page size, from 1 to 100. |
| max_pages_per_resource | int | No | 10000 | Page budget per resource, including the final request. Range is 1 to 1,000,000. A further continuation after the budget fails the job. |
| max_response_bytes | int | No | 16777216 | Independent wire and decoded size limits per HTTPS response, from 1,024 to 67,108,864 bytes. |
| connect_timeout_ms | int | No | 10000 | TCP connect timeout, from 100 to 300,000 milliseconds. |
| request_timeout_ms | int | No | 30000 | Deadline per HTTPS attempt, from 100 to 300,000 milliseconds. |
| operation_timeout_ms | int | No | 120000 | Total deadline per read including retries, from the request timeout to 600,000 milliseconds. |
| max_retries | int | No | 3 | Additional attempts for retryable reads, from 0 to 8. |
| max_retry_delay_ms | int | No | 60000 | Maximum accepted retry delay, from 250 to 600,000 milliseconds. |
| tls_trust_certificate | string | No | JVM trust store | Inline PEM or Base64 DER X.509 trust anchor for the configured installation. Hostname verification stays enabled. |
| common-options |  | No |  | [Source common options](../common-options/source-common-options.md). |

Each selection runs as one source split. An engine checkpoint preserves the selected resource, ID continuation, frozen end, and row position. A partial page is reread and verified before emitting its remaining rows. Verification checks all response values, including filtered records, and ignores JSON object member order. Restore requires the same endpoint, token, resource order, page size, and date configuration. A changed reread page fails the restore. Concurrent changes in DocuSeal can affect the scan. Schedule each subsequent scan with its own update window.

## Example

```hocon
env {
  job.mode = "BATCH"
}
source {
  DocuSeal {
    token = ${DOCUSEAL_TOKEN}
    start_date = "2026-01-01T00:00:00Z"
    end_date = "2026-02-01T00:00:00Z"
    resources = ["submissions", "submitters"]
    page_size = 50
  }
}
sink {
  Console {}
}
```

## Changelog

<ChangeLog />
