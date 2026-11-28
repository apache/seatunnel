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

import ChangeLog from "../changelog/connector-http-coinmarketcap.md";

# CoinMarketCap

The CoinMarketCap source reads cryptocurrency categories, listings, quotes, fiat currencies, and exchange metadata in a bounded batch. It connects to the Pro API at `pro-api.coinmarketcap.com` using the `X-CMC_PRO_API_KEY` header. Historical availability and API credit usage depend on the account plan. [CoinMarketCap Pro API](https://coinmarketcap.com/api/documentation/pro-api-reference)

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | String | Yes | - | CoinMarketCap Pro API key. |
| `data_type` | String | No | latest | Choose `latest` or `historical` for listings and quotes. |
| `resources` | List of strings | No | [] | Select `categories`, `listing`, `quotes`, `fiat`, and `exchange`. Empty selects all five. |
| `symbols` | List of strings | For quotes | [] | One to 100 quote lookup symbols. Matching is case-insensitive. |
| `convert_symbols` | List of strings | No | [] | Up to three conversion currency symbols for lists and quotes. Empty uses the API default. |
| `snapshot_date` | String | For historical listing | - | Completed UTC snapshot day, in `YYYY-MM-DD` format. |
| `quotes_time_start` | String | No | - | Optional ISO 8601 historical quote start with a UTC offset. |
| `quotes_time_end` | String | No | Scan creation time | Inclusive ISO 8601 historical quote end with a UTC offset. Omit to freeze the scan creation time. |
| `quotes_count` | Integer | No | 10 | Requested historical intervals per matching asset, range 1–10000. |
| `quotes_interval` | String | No | 5m | CoinMarketCap calendar or relative historical quote interval. |
| `page_size` | Integer | No | 100 | Requested records per offset page, range 1–5000. The source caps latest listings at 100. |
| `max_pages_per_collection` | Integer | No | 10000 | Maximum confirmed pages per collection, including its terminal page, range 1–100000. |
| `max_pages_per_scan` | Integer | No | 100000 | Maximum confirmed responses across all resources, range 1–1000000. |
| `connect_timeout_ms` | Integer | No | 10000 | TCP connection timeout in milliseconds, range 100–300000. |
| `request_timeout_ms` | Integer | No | 30000 | Deadline for one HTTPS attempt in milliseconds, range 100–300000. |
| `operation_timeout_ms` | Integer | No | 120000 | Total deadline for one read including retries and waits, from `request_timeout_ms` to 600000 milliseconds. |
| `request_interval_ms` | Integer | No | 0 | Minimum spacing between attempts in milliseconds, range 0–60000. |
| `max_retries` | Integer | No | 3 | Additional attempts for retryable reads, range 0–8. |
| `max_retry_delay_ms` | Integer | No | 60000 | Maximum accepted retry delay or backoff in milliseconds, range 250–600000. |
| `max_response_bytes` | Integer | No | 8388608 | Response size limit before and after decompression, range 256–16777216 bytes. |
| `tls_trust_certificate` | String | No | - | Optional connector-local PEM or base64 DER X.509 trust anchor. HTTPS hostname verification still applies. |

## Resources

| Resource | Latest mode | Historical mode |
| --- | --- | --- |
| `categories` | `/v1/cryptocurrency/categories` | Same categories lookup |
| `listing` | `/v3/cryptocurrency/listings/latest` | `/v1/cryptocurrency/listings/historical` for `snapshot_date` |
| `quotes` | `/v3/cryptocurrency/quotes/latest` | `/v3/cryptocurrency/quotes/historical` for the configured time and interval |
| `fiat` | `/v1/fiat/map` | Same fiat lookup |
| `exchange` | `/v1/exchange/map` | Same active exchange lookup |

Historical listings use one completed UTC date per job. Historical quotes include up to `quotes_count` requested observations per matching asset and retain the provider's time series. Without `quotes_time_start`, CoinMarketCap calculates backward from the end. Calendar `daily` uses the first available quote of each UTC day. Relative `24h` follows the requested time anchor. Other supported values include `hourly`, `weekly`, `monthly`, `yearly`, `5m`, `10m`, `15m`, `30m`, `45m`, `1h`, `2h`, `3h`, `4h`, `6h`, `12h`, `1d`, `2d`, `3d`, `7d`, `14d`, `15d`, `30d`, `60d`, `90d`, and `365d`. [Historical quote API](https://coinmarketcap.com/api/documentation/pro-api-reference/cryptocurrency)

## Output and recovery

The six STRING columns are `resource`, `id`, `symbol`, `data_type`, `snapshot_date`, and `record`. The ID is the native asset, category, fiat, or exchange ID. `symbol` can be null. `snapshot_date` is set on historical listing rows. `record` preserves numeric precision, nulls, native conversion arrays or maps, and each asset's historical observations. A ticker can match more than one asset, and the source emits each matching asset.

Offset-based lists start at one, advance by the number of rows returned, and finish on an empty page. Checkpoints preserve the resource, offset, row, and frozen historical quote end. Recovery verifies the data fingerprint before resuming publication. Response status timestamps can change between requests. Live rankings can also change during a scan.

## Example

```hocon
env {
  job.mode = "BATCH"
}
source {
  CoinMarketCap {
    token = ${CMC_PRO_API_KEY}
    data_type = "latest"
    resources = ["categories", "listing", "quotes", "fiat", "exchange"]
    symbols = ["BTC", "ETH"]
    result_table_name = "market_data"
  }
}
sink {
  Console {
    source_table_name = "market_data"
  }
}
```

<ChangeLog />
