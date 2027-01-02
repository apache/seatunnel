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

import ChangeLog from '../changelog/connector-http-ebayfulfillment.md';

# EbayFulfillment

## Description

Reads the seller's orders from the native `GET /sell/fulfillment/v1/order` endpoint as one bounded scan. See the [Fulfillment API specification](https://developer.ebay.com/api-docs/master/sell/fulfillment/openapi/3/sell_fulfillment_v1_oas3.json). Use a seller user refresh token whose consent includes `sell.fulfillment` or `sell.fulfillment.readonly`. Application-only access tokens do not provide seller order consent.

The source always sends the native lowercase `lastmodifieddate` filter. It emits records with `lastModifiedDate` in the half-open interval `[start_date, end_date)`, independently of order creation time. Configured timestamps have millisecond precision and an offset. The optional upper bound freezes once when the scan is enumerated. The native inclusive filter includes that upper instant, which local filtering excludes before output; finer fractional response timestamps within the interval are retained. Empty windows complete without authentication.

The provider can return orders up to two years old. Account access and data retention still apply. A modification predicate does not override order retention, and the source does not silently substitute the default unfiltered 90-day listing. Native `getOrders` returns an empty `cancelStatus.cancelRequests` array even when cancellation details exist; this source preserves that listing response and does not fetch individual `getOrder` details.

## Output

| Field | Type | Description |
| --- | --- | --- |
| order_id | STRING | Required native orderId. |
| last_modified_at | STRING | Required lastModifiedDate normalized to UTC. |
| record | STRING | Complete returned order JSON, including nested/null fields and precise values. JSON formatting may change. |

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `client_id` | string | Yes | `-` |
| `client_secret` | string | Yes | `-` |
| `refresh_token` | string | Yes | `-` |
| `environment` | string | No | `production` |
| `start_date` | string | Yes | `-` |
| `end_date` | string | No | `-` |
| `page_size` | int | No | `200` |
| `max_pages` | int | No | `10000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

`environment` selects fixed production or sandbox API and token endpoints. `page_size` ranges from 1 to 200. `max_pages` limits logical order pages from 1 to 100000. `max_response_bytes` independently caps wire and decoded bytes, from 1024 to 67108864.

Connect and attempt timeouts range from 100 to 300000 milliseconds. The operation timeout includes token acquisition, attempts, retry waits and response validation; it is at least the attempt timeout and at most 600000 milliseconds. Additional retries range from 0 to 8. Maximum retry delay ranges from 250 to 600000 milliseconds. Eligible data failures can retry; only explicit token throttling permits repeating a token POST. Unknown token outcomes fail without blind replay. An unauthorized read permits one forced bearer renewal. Redirects and changed-scope pagination fail.

The optional source-local trust anchor is an inline single PEM or Base64 DER X.509 certificate, at most 16384 characters. Hostname verification remains enabled. It does not change other connectors' trust configuration. Order GET requests do not require the refund-signing configuration used by native refund operations.

## Recovery

State retains the frozen upper bound, offset, accepted page count, published row position and complete-page digest. Restoring a partial page validates all raw records, including excluded records, and pagination before publishing the suffix. JSON object-key reordering is accepted; changed content or row order is rejected. Terminal restoration makes no token or order request. The source rejects a response that claims remaining results but omits its native next link.

Restore requires the same environment, application and refresh-token identity, configured dates and page size. The same application's secret may rotate. Raw records, tokens, secrets and trust certificates do not enter the split. The provider's live list is not a transaction snapshot; separate jobs have no shared incremental watermark.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  EbayFulfillment {
    environment = "sandbox"
    client_id = ${EBAY_CLIENT_ID}
    client_secret = ${EBAY_CLIENT_SECRET}
    refresh_token = ${EBAY_REFRESH_TOKEN}
    start_date = "2026-11-01T00:00:00.000Z"
    end_date = "2026-11-15T00:00:00.000Z"
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
