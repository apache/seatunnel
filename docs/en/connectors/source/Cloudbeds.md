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

import ChangeLog from '../changelog/connector-http-cloudbeds.md';

# Cloudbeds

The Cloudbeds source reads hotel data in bounded batch mode with source parallelism 1. It connects to `https://api.cloudbeds.com` with the credentials for each selected API. Use a Cloudbeds API v1.2 bearer credential for hospitality data and a separate OAuth bearer token with `read:payment` for posted accounting transactions.

## Resources

| Resource | Operation | Native output |
| --- | --- | --- |
| `guests` | `GET /api/v1.2/getGuestList` | One guest object per entry in the guest-ID dictionary. |
| `hotels` | `GET /api/v1.2/getHotels` | One property object per result. |
| `rooms` | `GET /api/v1.2/getRoomBlocks` | One property room-block object per page, including its nested blocks and rooms. |
| `reservations` | `GET /api/v1.2/getReservations` | One reservation with its original status, guest, room and time fields. |
| `packages` | `GET /api/v1.2/getItems` | One hotel inventory item, including returned prices, taxes and fees. |
| `transactions` | `POST /accounting/v1.0/transactions` | One immutable posted accounting event with the native transaction ID. The POST is a read-only search. |

The provider scheduled `getTransactions` to stop returning data on December 1, 2026. The source uses its posted Accounting Service replacement. Results retain individual events for allocations, adjustments and reversals, as well as the returned amount, currency, scale and property-time fields. Pending transactions are handled by a separate provider API.

Set `property_ids` to read one explicit scope at a time. Each configured property is sent as `X-Property-ID` and in the corresponding v1.2 query parameter. Without this option, the v1.2 credential determines the default visible property or association. Accounting always requires explicit properties.

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `resources` | list of strings | Yes | | Unique resource names from the table. |
| `access_key` | string | For a v1.2 resource | | API credential sent as a Bearer token to legacy hospitality routes. |
| `token` | string | For `transactions` | | Valid OAuth bearer token scoped for `read:payment`. Supply a token that lasts through the scan. |
| `property_ids` | list of strings | For `transactions` | | Up to 100 distinct positive numeric property IDs. |
| `guest_use_cursor` | boolean | No | `false` | Use native guest pagination tokens when the provider enables them for the property. |
| `room_block_start_date` | string | For `rooms` | | First local calendar date in `yyyy-MM-dd` format, inclusive. |
| `room_block_end_date` | string | For `rooms` | | Last local calendar date, inclusive. Select at most 35 calendar dates. |
| `transaction_start` | string | For `transactions` | | Inclusive RFC 3339 timestamp with a UTC offset. |
| `transaction_end` | string | For `transactions` | | Exclusive RFC 3339 timestamp with a UTC offset. |
| `page_size` | integer | No | `20` | Requested rows for a paginated v1.2 resource, range 1–100. |
| `transaction_limit` | integer | No | `100` | Requested posted transactions per page, range 1–1100. |
| `max_requests` | integer | No | `10000` | Maximum committed responses per scan, range 1–20000. |
| `max_attempts` | integer | No | `4` | Maximum attempts per page, including the first request, range 1–6. |
| `min_request_interval_ms` | integer | No | `100` | Worker-local spacing after an HTTP attempt completes, range 0–240000. |
| `request_timeout_ms` | integer | No | `30000` | Deadline including spacing, retries, transfer, and decoding, range 100–300000. Must exceed request spacing. |
| `max_response_bytes` | integer | No | `8388608` | Maximum decoded response bytes, range 1024–33554432. |
| `trust_certificate` | string | No | | Worker-local X.509 PEM trust file for the fixed hostname. Hostname verification applies. |

Numbered lists use the provider's count and total, and a changed total fails the active scan. Cursor reads follow the native continuation even on a short page. Posted transactions use a fixed UTC window sorted by transaction time and ID. The source validates returned transaction times. Cloudbeds v1.2 documents a limit of 10 requests per second. The interval controls this worker, and other applications may share the quota.

## Output and recovery

| Column | Type | Description |
| --- | --- | --- |
| `resource` | string | Selected resource name. |
| `record_id` | string | Provider identity, or the guest dictionary member key. For room blocks, this is the property ID. |
| `property_id` | nullable string | Configured or returned property ID. Null when a legacy response has neither. |
| `page` | integer | One-based response position within the resource and property. |
| `payload` | string | Complete provider JSON, retaining nested objects, exact numeric values, nulls and original local time fields. |

A checkpoint retains the committed resource, property, page and cursor. A partially emitted response must match its fingerprint on recovery. Provider data can change across requests, so a paginated extract can reflect activity during the scan.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Cloudbeds {
    resources = ["reservations", "transactions"]
    property_ids = ["200934"]
    access_key = ${CLOUDBEDS_ACCESS_KEY}
    token = ${CLOUDBEDS_ACCOUNTING_TOKEN}
    transaction_start = "2026-11-01T00:00:00Z"
    transaction_end = "2026-11-02T00:00:00Z"
    plugin_output = "hotel_records"
  }
}
sink {
  Console {
    plugin_input = "hotel_records"
  }
}
```

[Cloudbeds API specifications](https://developers.cloudbeds.com/v1.2/reference/tech-specs), [posted transaction search](https://developers.cloudbeds.com/reference/listtransactions-1), [legacy transaction retirement](https://developers.cloudbeds.com/v1.2/changelog/october-2026-important-action-required-gettransactions-endpoint-will-become-inactive-on-december-1st-2026).

## Change Log

<ChangeLog />
