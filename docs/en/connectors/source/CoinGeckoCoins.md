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

import ChangeLog from '../changelog/connector-http-coingecko-coins.md';

# CoinGecko Coins

The `CoinGeckoCoins` source reads one historical chart or one sequence of daily snapshots for a CoinGecko coin in a bounded batch. Select one resource and set parallelism to 1.

| Resource | Output |
| --- | --- |
| `market_chart` | One provider object containing ordered price, market capitalization and total-volume observations for the selected quote currency. |
| `history` | One provider object per date in the inclusive UTC range, oldest first. The response can contain multiple quote currencies. |

## API plans

`public` uses `api.coingecko.com` without an access key. Its request limit is shared by IP. `demo` uses the same hostname with the Demo key header, while `pro` uses `pro-api.coingecko.com` with the Pro key header. The connector uses the selected plan for the entire batch. [Demo authentication](https://docs.coingecko.com/demo/reference/authentication) · [Pro authentication](https://docs.coingecko.com/reference/authentication) · [Rate limits](https://docs.coingecko.com/docs/errors-and-rate-limits)

Public and Demo can read the past 365 days. The Basic paid plan documents two years of history. Longer Pro history depends on the subscription and available coin data. Chart `max` sends 365 days in Public and Demo mode and sends the provider’s `max` value in Pro mode. CoinGecko determines chart sampling. [Demo chart API](https://docs.coingecko.com/demo/reference/coins-id-market-chart) · [Pro chart API](https://docs.coingecko.com/reference/coins-id-market-chart)

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `coin_id` | string | yes | - | One API coin ID, for example `bitcoin`. |
| `resource` | string | yes | - | `market_chart` or `history`. |
| `api_plan` | string | no | public | `public`, `demo` or `pro`. Determines the API hostname and access-key header. |
| `access_key` | string | conditional | - | API access key required for `demo` and `pro`. Omit for `public`. |
| `vs_currency` | string | conditional | - | Quote currency required for `market_chart`. |
| `days` | string | no | 30 | `market_chart` lookback as a positive integer or `max`. Numeric requests for `public` or `demo` may use at most 365. |
| `start_date` | string | conditional | - | Inclusive first date for `history`, as `YYYY-MM-DD` or `DD-MM-YYYY`. |
| `end_date` | string | no | latest published UTC date | Inclusive final date for `history` in the same format as `start_date`. |
| `max_history_days` | int | no | 10000 | Maximum daily history requests per batch, from 1 to 100,000, before retries. |
| `connect_timeout_ms` | int | no | 10000 | TCP connect timeout in milliseconds, from 1 to 120,000. |
| `read_timeout_ms` | int | no | 30000 | Socket read timeout in milliseconds, from 1 to 300,000. |
| `request_deadline_ms` | int | no | 90000 | Total time for a GET and its retries, from 1 to 300,000 milliseconds. |
| `max_attempts` | int | no | 4 | Maximum GET attempts including the first, from 1 to 10. |
| `max_response_bytes` | int | no | 8388608 | Independent compressed and decoded response limits, from 1,024 to 33,554,432 bytes. |
| `tls_trust_certificate` | string | no | JVM trust | Optional absolute engine-local path to a PEM or DER trust certificate. Hostname verification always applies. |

## Rows and recovery

All output columns are strings. `coin_id` is the configured identifier, `date` is an ISO UTC date for history and SQL null for charts, and `vs_currency` is the normalized chart quote and SQL null for history. `data` contains the returned JSON object. Chart arrays keep native order, repeated timestamps, and precise numeric/null observations. Historical properties are preserved when present. CoinGecko stopped including `community_data` and `developer_data` in current history responses.

The default history end is frozen when reading starts. Before 00:50 UTC, it is two UTC dates before the current date. From 00:50 UTC it is the previous UTC date. A later explicit end is rejected before the first data request. If the selected start is later than the implicit end, the source completes with zero rows. The connector sends dates as ISO for Public and Pro, and as day-month-year for Demo, matching the date format in its API reference. CoinGecko may revise previous snapshots for two days. [Demo history API](https://docs.coingecko.com/demo/reference/coins-id-history) · [Pro history API](https://docs.coingecko.com/reference/coins-id-history)

The checkpoint records the next pending UTC date and the frozen end. A record is collected only after the complete response is validated. A terminal restore makes no provider call. An unfinished date can be re-read from CoinGecko on restore, and the rolling chart depends on the provider's actual request time.

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  CoinGeckoCoins {
    coin_id = "bitcoin"
    resource = "market_chart"
    vs_currency = "usd"
    days = "30"
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
