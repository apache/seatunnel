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
import ChangeLog from '../changelog/connector-http-ding-connect.md';

# DingConnect

`DingConnect` reads eight catalog resources from the Ding Connect API in bounded jobs. Configure source parallelism 1. Create an API key in the Ding Connect developer settings and provide it as `token`. The source transmits the key in the native `api_key` header over HTTPS. [Ding Connect authentication](https://www.dingconnect.com/Api/Description#authentication)

## Resources

| Resource | Native GET path | Record ID |
| --- | --- | --- |
| `countries` | `/api/V1/GetCountries` | `CountryIso` |
| `currencies` | `/api/V1/GetCurrencies` | `CurrencyIso` |
| `regions` | `/api/V1/GetRegions` | Compact JSON array of `CountryIso` and `RegionCode`. |
| `products` | `/api/V1/GetProducts` | `SkuCode` |
| `providers` | `/api/V1/GetProviders` | `ProviderCode` |
| `error_code_descriptions` | `/api/V1/GetErrorCodeDescriptions` | `Code` |
| `promotions` | `/api/V1/GetPromotions` | SHA-256 of the complete item with recursively sorted object keys. |
| `product_descriptions` | `/api/V1/GetProductDescriptions` | Compact JSON array of `LocalizationKey` and `LanguageCode`. |

Each resource returns one unpaged `Items` array. Items are emitted in provider order and keep their complete native JSON data. Each result must fit the configured decoded size and the limit of 50,000 items. A provider response with `ResultCode` 1 or 2 can supply rows. A warning (code 2) is logged with the resource name. [Ding Connect API methods](https://www.dingconnect.com/Api) · [Response contract](https://www.dingconnect.com/Api/Description#responses)

The promotions source compares each `EndUtc` against inclusive `start_date` and `end_date` values. This filter applies locally to records returned by Ding Connect. It cannot retrieve historical items absent from the catalog. Omit `end_date` to use the time the scan begins, or set an explicit future upper bound to include qualifying promotions whose expiration is in the future. The upper bound is retained when recovering a job. To read a later window in a new job, supply the next date range and handle overlap at the destination if needed.

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | Ding Connect API key. |
| `resources` | list of strings | no | All eight in table order | Ordered, nonempty subset of resource names. |
| `correlation_id` | string | no | | Optional `X-Correlation-Id` header value, up to 256 ASCII characters. |
| `start_date` | string | for promotions | | Inclusive lower bound for promotion expiration, in RFC 3339 format with seconds and a UTC or numeric offset. |
| `end_date` | string | no | Initial scan time | Inclusive upper bound for promotion expiration, in the same format as `start_date`. |
| `endpoint` | string | no | `https://api.dingconnect.com` | HTTPS origin without a path, query, fragment, or credentials. |
| `trust_certificate` | string | for custom origins | | Inline X.509 PEM certificate or chain for a custom origin. The default endpoint uses system trust. |
| `max_attempts` | integer | no | `4` | Attempts per resource, including the first, from 1 to 6. |
| `min_request_interval_ms` | integer | no | `100` | Minimum worker-local gap after an HTTP attempt, from 0 to 240000 ms. |
| `request_timeout_ms` | integer | no | `30000` | Deadline per resource including retries and response decoding, from 100 to 600000 ms. Must exceed `min_request_interval_ms`. |
| `max_response_bytes` | integer | no | `16777216` | Maximum decoded response size, from 1024 to 33554432 bytes. |

The client validates TLS hostnames and sends requests only to the configured origin. It retries transport failures before a response and documented HTTP 429/503 results within the same deadline. It honors valid `Retry-After` seconds or an HTTP date, with bounded backoff. An HTTP 429 without retry timing fails. HTTP 500 is a terminal provider error. Provider quotas are charged per method, so space out repeated jobs using the same account. [Response contract and method limits](https://www.dingconnect.com/Api/Description)

## Output and recovery

| Field | Type | Description |
| --- | --- | --- |
| `resource` | string | Resource name. |
| `record_id` | string | Catalog record ID from the table above. Records with the same ID are still emitted. |
| `end_utc` | string | Normalized UTC expiration for a promotion. Null for the other resources. |
| `payload` | string | Complete native JSON item, including original field names, nested values, nulls, and precise numbers. |

The checkpoint retains the current resource, promotion upper bound and the number of its rows already emitted. For a partially emitted result, the source verifies a fingerprint of the complete array before emitting the rest. Item order and values matter. JSON object key order does not. A finished-resource checkpoint resumes at the next resource, and a terminal checkpoint makes zero HTTP calls. If the current partially emitted result has changed, the job fails explicitly. Recover with the original API key and catalog settings. Start a fresh scan when changing the key or date range.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DingConnect {
    token = ${DING_CONNECT_TOKEN}
    resources = ["countries", "products", "promotions"]
    start_date = "2026-10-01T00:00:00Z"
    end_date = "2026-10-31T23:59:59Z"
    plugin_output = "ding_catalog"
  }
}
sink {
  Console {
    plugin_input = ["ding_catalog"]
  }
}
```

## Changelog

<ChangeLog />
