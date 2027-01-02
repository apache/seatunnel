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

import ChangeLog from '../changelog/connector-http-ebayfinance.md';

# EbayFinance

## Description

Reads `transactions` and `payouts` from the seller's [Finances API](https://developer.ebay.com/develop/api/sell/finances_api). The source runs one bounded scan and preserves complete native JSON. Configure the seller user refresh token with the `sell.finances` consent scope; application-only tokens cannot replace this user consent.

The millisecond creation window is half-open `[start_date, end_date)`. Omitted `end_date` freezes at scan creation. Native inclusive filters use the preceding millisecond as the upper bound. The source divides longer reads into `window_days` slices, then traverses native offsets. Transactions use pages up to 1000 and payouts up to 200. Native 204 responses and explicit zero-total results are empty reads. Five-year provider retention and account permissions still apply; requests are not silently truncated to hide provider errors.

## Output

| Field | Type | Description |
| --- | --- | --- |
| resource | STRING | `transactions` or `payouts`. |
| id | STRING | Native transactionId, nullable when absent, or required payoutId. |
| transaction_type | STRING | Native transactionType when provided; null for payouts. Transaction IDs are scoped by their type. |
| record_time | STRING | Native transactionDate or payoutDate normalized to UTC. Missing or malformed dates fail the read. |
| record | STRING | Complete JSON, including nested/null fields and precise numeric values. |

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `client_id` | string | Yes | `-` |
| `client_secret` | string | Yes | `-` |
| `refresh_token` | string | Yes | `-` |
| `environment` | string | No | `production` |
| `marketplace_id` | string | No | `EBAY_US` |
| `start_date` | string | Yes | `-` |
| `end_date` | string | No | `-` |
| `resources` | list | No | `[transactions, payouts]` |
| `page_size` | int | No | `200` |
| `window_days` | int | No | `365` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |
| `signing_private_key` | string | No | `-` |
| `signing_key_jwe` | string | No | `-` |

`environment` selects `production` or `sandbox`, with separate fixed OAuth and finance origins. `marketplace_id` supplies the native marketplace header. `page_size` ranges from 1 to 1000, capped independently for payouts. `window_days` ranges from 1 to 365. `max_pages_per_resource` bounds all slices for a resource, from 1 to 100000. `max_response_bytes` independently caps wire and decoded bodies, from 1024 to 67108864 bytes.

Connect and attempt timeouts range from 100 to 300000 milliseconds. The operation timeout includes token acquisition, retries and body validation; it must be at least the attempt timeout and no more than 600000 milliseconds. Additional retries range from 0 to 8. Maximum retry delay ranges from 250 to 600000 milliseconds. Eligible data failures can retry; only explicit token throttling permits repeating a token POST. A rejected bearer permits at most one forced renewal. Redirects and changed-origin pagination fail.

The optional trust anchor is an inline single PEM or Base64 DER X.509 certificate, at most 16384 characters. Hostname verification remains enabled. Other readers keep their existing JVM trust configuration.

## Optional RSA signing

[Native digital signatures](https://developer.ebay.com/develop/guides/sell/digital-signatures-for-apis) are required for finance calls on behalf of EU/UK sellers. Supply both `signing_private_key` and `signing_key_jwe` from an operator-created native RSA keypair. The private key is inline PKCS#8 PEM or Base64 DER, with an RSA modulus from 2048 to 8192 bits; each option is at most 16384 characters. The connector signs each data GET using Java 11 RSA/SHA-256. It does not create provider keys or sign the OAuth request. Generate an RSA keypair for this source; Ed25519 is outside this Java 11 signing path. Keep all credential and private-key configuration in protected secret injection.

## Recovery

Checkpoints retain the frozen end, resource, slice start, offset, publication row and complete-page digest. A partial replay verifies every raw record and pagination field before emitting its suffix. Terminal or empty scans make no token or data request. Restore requires the same environment, application and refresh-token identity, marketplace, resource order, configured dates, page size and slice width. The application secret and valid native signing material can rotate. Lists are live rather than transaction snapshots, and separate jobs have no shared incremental watermark.

## Example

```hocon
env { job.mode = "BATCH" }
source {
  EbayFinance {
    environment = "sandbox"
    client_id = ${EBAY_CLIENT_ID}
    client_secret = ${EBAY_CLIENT_SECRET}
    refresh_token = ${EBAY_REFRESH_TOKEN}
    marketplace_id = "EBAY_US"
    start_date = "2026-11-01T00:00:00.000Z"
    end_date = "2026-11-15T00:00:00.000Z"
    resources = ["transactions", "payouts"]
  }
}
sink { Console {} }
```

For signed reads, also inject `signing_private_key` and `signing_key_jwe` from the same RSA keypair.

## Changelog

<ChangeLog />
