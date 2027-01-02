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

import ChangeLog from '../changelog/connector-http-exchangeratesapi.md';

# ExchangeRatesApi

## Description

Reads bounded exchange-rate quote objects from the fixed marketplace gateway `https://api.apilayer.com/exchangerates_data/`. The [marketplace API](https://marketplace.apilayer.com/exchangerates_data-api?live_demo=show) uses the `apikey` header. Supply the marketplace subscription key as `access_key`; it is never placed in a URL. The operator's [gateway migration guide](https://blog.apilayer.com/move-your-fixer-or-currencylayer-code-to-exchange-rate-api/) distinguishes this gateway from company-domain gateways: those keys and authentication methods are not interchangeable. This connector does not switch origins or translate credentials.

## Historical and latest modes

`historical` is the default. `start_date` and optional `end_date` are **inclusive**, exact YYYY-MM-DD dates. Historical dates begin at 1999-01-01. Each eligible date sends one GET to `/exchangerates_data/YYYY-MM-DD`; the returned native date must equal the requested date. Leap days and equal bounds are supported. `ignore_weekends=true` skips Saturday/Sunday requests. A weekend-only window completes with no requests. Set false to request those dates explicitly.

Historical `end_date` must precede enumeration's UTC date. Omitting it freezes **UTC yesterday once**, rather than moving the upper bound during a scan or restore. Historical data availability and account history/base/symbol entitlements remain provider constraints: unavailable data fails with a sanitized error instead of being skipped. The previous day's data may not yet be available near midnight. The connector does not silently substitute an older quote.

`latest` makes at most one GET to `/exchangerates_data/latest`, with **no date query parameter**. The native quote date is filtered against the inclusive bounds; omitted end freezes UTC today. An out-of-window quote produces no row. Weekend filtering uses the quote date, so a weekday quote returned during a weekend is still eligible. A latest snapshot does not backfill history. Latest end must not exceed frozen UTC today. An implicit upper bound before start makes either mode an empty scan without HTTP; an explicit reversed window is invalid.

`base` is an optional uppercase three-letter native base parameter; omitted base keeps the provider default (normally EUR). Unsupported base plans fail; the connector does not rebase rates locally. Optional `symbols` accepts at most 200 distinct uppercase three-letter codes, sorted for the native query; empty means all native rates. Every requested symbol must be present, but a present null value is retained. Additional returned symbols remain in the full record.

## Output

| Column | Type | Meaning |
| --- | --- | --- |
| resource | STRING | Always exchange_rates |
| requested_date | STRING | Requested historical date; null for latest |
| date | STRING | Native quote date |
| base | STRING | Native base |
| record | STRING | Full native JSON quote including dynamic rates, optional timestamp and unknown fields |

One successful quote object emits one row, including an empty rates object. Rates retain exact JSON numbers, nulls, zeros and nested unknown fields without conversion to floating point or one row per currency. Invalid date/base/rates shapes, nonnumeric nonnull rate members, malformed codes, missing requested symbols and HTTP-200 business errors fail before publication. Optional success/timestamp fields may be absent or null; nonnull success must be true and timestamp must be a nonnegative integer. A supplied historical marker must match the mode.

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `access_key` | string | Yes | `-` |
| `start_date` | string | Yes | `-` |
| `end_date` | string | No | `Frozen UTC upper bound` |
| `mode` | string | No | `historical` |
| `base` | string | No | `Provider default` |
| `ignore_weekends` | boolean | No | `true` |
| `symbols` | list | No | `[]` |
| `max_days` | int | No | `20000` |
| `max_rates_per_response` | int | No | `1000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

`max_days` is a historical **calendar-span** budget including skipped weekends: 1..100000. It does not limit the latest snapshot's filter span. `max_rates_per_response` bounds map members (1..10000), including null values. `max_response_bytes` independently caps wire and decoded bytes (1024..67108864). All response validation completes before its single row is published.

Connect/request timeouts are 100..300000 ms. Whole-operation timeout includes attempts, waits and validation, must be at least request timeout and at most 600000 ms. Retry count is 0..8; retry-delay cap is 250..600000 ms. Eligible transient I/O and HTTP 408/429/500/502/503/504 GET failures may retry within both caps. Permanent status, redirects, business errors and invalid successful payloads are not blindly replayed. Oversized wait advice fails. UTF-8, JSON media, bounded nesting, duplicate keys, gzip decoding and independent encoded/decoded sizes are validated.

`tls_trust_certificate` optionally adds one source-local inline PEM or Base64 DER X.509 anchor (at most 16384 characters), while hostname verification remains enabled. Constructors, enumeration and reader initialization make no eager authenticated request. Cancellation closes the active socket.

The worker opens a direct socket to the configured HTTPS origin and does not discover standard JVM HTTP or SOCKS proxy settings.

## Recovery

One bounded split stores frozen UTC metadata, the next eligible date and terminal state. Publication and advancement share the checkpoint lock; a pending response resumes at the same date, and a committed date is not fetched again. Latest advances atomically to terminal even when filtered. Snapshots are independent copies, and serialized progress excludes API keys, trust material and quote payloads. Changed credentials, mode, requested currency/window or inconsistent progress are rejected before HTTP. Terminal restoration makes no request. This is checkpoint-based replay protection, not a transaction spanning the remote API and every downstream sink.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  ExchangeRatesApi {
    access_key = ${EXCHANGE_RATES_MARKETPLACE_API_KEY}
    start_date = "2024-02-01"
    end_date = "2024-02-29"
    mode = "historical"
    ignore_weekends = true
  }
}
sink { Console {} }
```

The account must be entitled to the requested dates/currencies. Real subscription interoperability, compilation and runtime E2E are validated in GitHub CI and the deployment environment; an independent TLS fixture does not prove a live subscription's entitlements.

<ChangeLog />
