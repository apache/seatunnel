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

import ChangeLog from "../changelog/connector-http-coinapi.md";

# CoinAPI

The `CoinApi` source reads historical candles, trades, and quotes for one market symbol in a bounded batch. It sends the API key in `X-CoinAPI-Key` to the fixed CoinAPI Market Data endpoint at `rest.coinapi.io`. CoinAPI has retired the sandbox. The provider may charge for returned data and for repeated reads during subdivision or recovery. [CoinAPI API limits and billing metrics](https://www.coinapi.io/products/market-data-api/docs/api-limits-and-billing-metrics)

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | String | Yes | - | CoinAPI key. |
| `symbol_id` | String | Yes | - | Exact CoinAPI market symbol ID, for example `BITSTAMP_SPOT_BTC_USD`. |
| `start_date` | String | Yes | - | Inclusive ISO 8601 timestamp. |
| `end_date` | String | No | Scan start time | Exclusive ISO 8601 timestamp. Omit to freeze the current UTC instant at scan creation. |
| `period` | String | For OHLCV | - | Native OHLCV period ID, for example `5SEC` or `1MIN`. |
| `environment` | String | No | production | Environment selection. Use `production`. The retired `sandbox` value fails before requests are made. |
| `resources` | List of strings | No | [] | Resource names from the table below. An empty list reads all three. |
| `limit` | Integer | No | 100 | Maximum items requested from CoinAPI, range 1–100000. |
| `max_slice_seconds` | Integer | No | 86400 | Maximum initial time slice in seconds, range 1–86400. Saturated windows can be smaller. |
| `max_windows_per_scan` | Integer | No | 10000 | Maximum completed logical window responses across the job, range 1–1000000. Includes saturated windows. Retry attempts and restore replays can result in extra requests. |
| `connect_timeout_ms` | Integer | No | 10000 | TCP connect timeout in milliseconds, range 100–300000. |
| `request_timeout_ms` | Integer | No | 30000 | Deadline for one HTTPS attempt, range 100–300000 milliseconds. |
| `operation_timeout_ms` | Integer | No | 120000 | Total time for one window, including retries and waits. Minimum `request_timeout_ms`, maximum 600000 milliseconds. |
| `request_interval_ms` | Integer | No | 0 | Minimum time between request attempts in milliseconds, range 0–60000. |
| `max_retries` | Integer | No | 3 | Additional attempts for retryable reads, range 0–8. |
| `max_retry_delay_ms` | Integer | No | 60000 | Maximum accepted server delay or local backoff in milliseconds, range 250–600000. |
| `max_response_bytes` | Integer | No | 8388608 | Maximum response bytes before and after decompression, range 256–16777216. |
| `tls_trust_certificate` | String | No | - | Optional connector-local PEM or base64 DER X.509 trust anchor. HTTPS hostname verification still applies. |

Use a timestamp with seconds and up to seven fractional digits. Examples include `2024-02-01T00:00:00`, `2024-02-01T00:00:00.1234567Z`, and `2024-02-01T08:00:00+08:00`. An omitted offset means UTC. Bounds must be in chronological order and at or before the scan creation time. Equal bounds complete without requests.

## Resources and output

| Resource | Read operation | Row time |
| --- | --- | --- |
| `ohlcv_historical_data` | GET `/v1/ohlcv/{symbol_id}/history` with `period_id` | Candle start |
| `trades_historical_data` | GET `/v1/trades/{symbol_id}/history` | Exchange timestamp |
| `quotes_historical_data` | GET `/v1/quotes/{symbol_id}/history` | Exchange timestamp |

The five STRING columns are `resource`, `id`, `symbol_id`, `event_time`, and `record`. The ID is the UTC candle start for OHLCV, the native UUID when present for trades, and null for quotes. `event_time` is UTC with seven fractional digits. `record` is the native JSON object with prices, sizes, receive timestamps, numeric precision, and nulls preserved. Rows sharing a timestamp are retained, including identical quotes.

## Window completeness and recovery

The source reads the half-open interval `[start_date, end_date)`. CoinAPI may return nearby candles outside an empty OHLCV window. The source keeps candles whose start falls within the requested interval. It sends the native bounds on every request.

A response with exactly `limit` records may be truncated. The source divides that window into adjacent halves and reads each one before collecting records from it. If a 100-nanosecond window is still saturated, the job fails with a clear diagnostic. A larger `limit` can help if the API's cap and response budget permit it. The source verifies ascending native timestamps and preserves rows that share a boundary without advancing by guesswork.

Checkpoints retain the frozen end, the current interval, deferred halves, and the published row offset. Recovery checks the raw response fingerprint before collecting the remaining rows. If that response changed, recovery reports the mismatch. The API can return updated data over time.

## Example

```hocon
env {
  job.mode = "BATCH"
}
source {
  CoinApi {
    token = ${COINAPI_KEY}
    symbol_id = "BITSTAMP_SPOT_BTC_USD"
    resources = ["ohlcv_historical_data", "trades_historical_data", "quotes_historical_data"]
    period = "1MIN"
    start_date = "2024-02-01T00:00:00Z"
    end_date = "2024-02-01T00:05:00Z"
    result_table_name = "market_history"
  }
}
sink {
  Console {
    source_table_name = "market_history"
  }
}
```

<ChangeLog />
