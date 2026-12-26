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

import ChangeLog from '../changelog/connector-http-curve.md';

# Curve

Use `Curve` to read the Curve Finance protocol's complete Plume Mainnet TVL object from DefiLlama in a SeaTunnel Zeta batch job. Install `connector-http-curve` with the SeaTunnel plugin installer. Each job uses one active reader and emits one aggregate.

## Output

| Column | Type | Value |
| --- | --- | --- |
| `protocol` | STRING | `curve-finance` |
| `chain` | STRING | `Plume Mainnet` |
| `record` | STRING | Complete object at `chainTvls["Plume Mainnet"]` |

The record includes the provider's TVL history, token balances, USD token values, and additional fields when present. Numeric precision, the provider's seconds timestamps, and null values are preserved. The source streams past other chains and validates the entire response before delivering the selected object.

## Endpoints

The default request is `GET https://api.llama.fi/protocol/curve-finance`. Providing `access_key` selects `GET https://pro-api.llama.fi/api/protocol/curve-finance` and sends the key in the `x-api-key` header only to the Pro endpoint. Keep the key in your deployment's secret store.

## Source options

All options are optional.

| Name | Type | Default | Description |
| --- | --- | --- | --- |
| `access_key` | String | — | Optional DefiLlama Pro key. Omitting the key uses the public endpoint. |
| `tls_trust_certificate` | String | system trust | Source-local PEM or base64 DER X.509 trust anchor. HTTPS hostname verification applies. |
| `connect_timeout_ms` | Integer | 10000 | TCP connection timeout. |
| `request_timeout_ms` | Integer | 30000 | Deadline for one streaming HTTPS attempt. |
| `operation_timeout_ms` | Integer | 180000 | Deadline across attempts and waits. |
| `max_retries` | Integer | 3 | Maximum additional read attempts. |
| `max_retry_delay_ms` | Integer | 120000 | Maximum acceptable throttle or retry delay. |
| `max_response_bytes` | Integer | 67108864 | Maximum wire bytes and maximum decoded bytes. The largest supported limit is 134217728. |
| `max_record_bytes` | Integer | 16777216 | Maximum UTF-8 size of the selected record. The largest supported value is 67108864, subject to the response limit. |

## Recovery

If a job takes a savepoint before the response is complete, the restored reader fetches the current aggregate. A completed checkpoint restores the terminal marker and finishes without another request. Endpoint and credential scope must match the original job. New requests may observe updates to the provider's history.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Curve {}
}
sink {
  Console {}
}
```

<ChangeLog />
