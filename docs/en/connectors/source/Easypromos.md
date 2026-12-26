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

import ChangeLog from '../changelog/connector-http-easypromos.md';

# Easypromos

## Description

Reads Easypromos account data through the [Easypromos REST API](https://easypromos-apiref.redoc.ly/) as a bounded batch source. Use an access token from a White Label or Corporate account. The API includes promotions accessible to that token. Configure job parallelism to 1.

## Resources and output

| Resource | API family | Scope |
| --- | --- | --- |
| `promotions` | `/v2/promotions` | Account |
| `organizing_brands` | `/v2/organizing_brands` | Account |
| `stages` | `/v2/stages/{promotion_id}` | Promotion |
| `users` | `/v2/users/{promotion_id}` | Promotion |
| `participations` | `/v2/participations/{promotion_id}` | Promotion |
| `prizes` | `/v2/prizes/{promotion_id}` | Promotion |
| `rankings` | `/v2/ranking/{promotion_id}` | Default overall ranking of up to 25 users per promotion |

The source discovers all accessible promotions for promotion-scoped resources. Discovery rows supply the scopes for the selected collection. The first six resources follow the API's positive `next_cursor` in its collection response. Rankings use one array response per promotion.

Each output row has three STRING columns. `entity_id` is the decimal representation of the native `id`. `promotion_id` identifies the parent for promotion-scoped rows and is SQL null for account resources. `data` is the complete provider JSON object, including nulls, nested values and numeric precision. The source preserves repeated rows. Consider access controls at the destination because records can contain personal data and prize information.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | Easypromos access token for the selected account. |
| `resource` | string | yes | | One resource from the table above. |
| `max_pages` | int | no | `10000` | Maximum logical pages in a job, including promotion discovery. Range 1–100000. |
| `max_response_bytes` | int | no | `8388608` | Separate wire and decompressed response limits. Range 1024–33554432. |
| `max_attempts` | int | no | `4` | Maximum HTTPS attempts for a page. Range 1–10. |
| `connect_timeout_ms` | int | no | `10000` | TCP connect timeout in milliseconds. Range 1–120000. |
| `read_timeout_ms` | int | no | `30000` | Socket read timeout in milliseconds. Range 1–300000. |
| `request_deadline_ms` | int | no | `120000` | Time limit for one page, including HTTPS attempts and waits. Range 1–300000. |
| `tls_trust_certificate` | string | no | | Absolute worker path to PEM or DER trust anchors. Defaults to JVM trust. Hostname verification remains active. |

The source uses HTTPS GET requests to `api.easypromosapp.com`. Each reader paces requests for the documented rate of 800 per minute per token. Concurrent jobs using the same token share its provider quota. The source honors usable `Retry-After` advice and uses a 60-second fallback for HTTP 429 within the configured deadline.

## Checkpoint recovery

A checkpoint records promotion discovery and result positions, accepted pagination cursors and any partial page digest. If a partially emitted page changes, or promotion identities or cursors change at a saved position, restore fails before resuming its output. Restoring a completed split makes zero API requests. This is a bounded read of the live API. Upstream changes between completed requests can affect the set of records read.

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
  checkpoint.interval = 10000
}
source {
  Easypromos {
    token = "${EASYPROMOS_ACCESS_TOKEN}"
    resource = "participations"
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
