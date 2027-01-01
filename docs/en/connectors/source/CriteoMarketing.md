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

import ChangeLog from '../changelog/connector-http-criteo-marketing.md';

# Criteo Marketing

Use `CriteoMarketing` in a SeaTunnel Zeta batch job to read Marketing Solutions API version `2026-07`. Install `connector-http-criteo-marketing` with the SeaTunnel plugin installer. The connector uses a single active reader for each job.

## Resources and output

| Resource | Contents | ID |
| --- | --- | --- |
| `ad_spend_daily` | `AdvertiserCost` by UTC day, advertiser, campaign, and ad set | A compact JSON array with advertiser ID, campaign ID, ad set ID, and ISO day |
| `adsets` | The full ad set resource from the Marketing Solutions search | Provider ad set ID |

Both resources emit the STRING columns `resource`, `id`, `report_date`, and `record`. The report date is ISO `yyyy-MM-dd` for spend rows and null for ad sets. The record column contains the complete provider row as JSON. The source preserves numeric and textual cost values, nulls, and distinct rows for ad sets that share a campaign and day. Provider report totals are outside the row output.

## Authentication

Create a Criteo OAuth application with client credentials and obtain advertiser consent. Enable Analytics read access for spend and Campaign read access for ad sets. Supply the client ID as `access_key` and the client secret as `client_secret`. The connector acquires and renews a bearer token on the fixed HTTPS API host. Configure credentials through your deployment's secret mechanism.

## Source options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `access_key` | String | yes | — | OAuth client ID. |
| `client_secret` | String | yes | — | OAuth client secret. |
| `resources` | Array[String] | no | [ad_spend_daily, adsets] | A nonempty list of the two native resources in read order. |
| `start_date` | String | for reports | — | First report day in yyyy-MM-dd, inclusive. The API supports up to two years of history. |
| `end_date` | String | no | UTC day when the scan starts | Last report day in yyyy-MM-dd, inclusive. |
| `currency` | String | for reports | — | Uppercase ISO 4217 currency for spend. |
| `advertiser_ids` | Array[String] | no | [] | Optional decimal advertiser identifiers. Empty selects all consented advertisers. |
| `adset_ids` | Array[String] | no | [] | Optional decimal ad set identifiers. Empty leaves ad sets unrestricted. |
| `report_window_days` | Integer | no | 4 | Initial size of each UTC report window, from 1 to 4 days. |
| `max_rows_per_response` | Integer | no | 100000 | Source safety threshold. A report at the threshold is narrowed before publishing. An oversized ad set response fails. |
| `connect_timeout_ms` | Integer | no | 10000 | TCP connection deadline. |
| `request_timeout_ms` | Integer | no | 30000 | Deadline for one HTTPS attempt. |
| `operation_timeout_ms` | Integer | no | 180000 | Deadline across a data request, authentication, pacing, and retries. |
| `request_interval_ms` | Integer | no | 1500 | Minimum milliseconds between HTTPS attempts by this reader. |
| `max_retries` | Integer | no | 3 | Maximum additional attempts for retryable operations. |
| `max_retry_delay_ms` | Integer | no | 120000 | Maximum accepted retry delay. |
| `max_response_bytes` | Integer | no | 16777216 | Maximum compressed and decoded response bytes, up to 33554432. |
| `tls_trust_certificate` | String | no | system trust | Source-local PEM or base64 DER X.509 trust anchor. Hostname validation remains active. |

## Checkpoints and report windows

Both configured report dates are inclusive. The source freezes an omitted end date in UTC when the scan starts and requests consecutive, non-overlapping windows. It shortens a report window when the result reaches the configured row threshold, then advances after the accepted rows. A single day at the threshold requires a narrower advertiser or ad set filter. Ad set search has one bounded response and no continuation.

A savepoint stores the scan scope, current window, and next row. It reads the current response again and checks the saved row digest before continuing. A changed response fails the restore because the API can revise reports and does not provide a fixed snapshot. For subsequent runs, schedule a date overlap and use the report identity as the downstream upsert key to collect late reporting changes. A credential revision with the same client ID can restore the same scan.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  CriteoMarketing {
    access_key = "${criteo_client_id}"
    client_secret = "${criteo_client_secret}"
    resources = ["ad_spend_daily", "adsets"]
    start_date = "2026-01-01"
    end_date = "2026-01-07"
    currency = "USD"
  }
}
sink {
  Console {}
}
```

<ChangeLog />
