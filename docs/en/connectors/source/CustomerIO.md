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

import ChangeLog from '../changelog/connector-http-customerio.md';

# CustomerIO Source

Read Customer.io workspace resources with a bounded SeaTunnel job. Set one `resource` per source. Customer.io's App API requires a workspace-scoped bearer key with read permissions for the chosen resource.

## Options

| Option | Required | Default | Description |
| --- | --- | --- | --- |
| resource | Yes | | Resource from the table below. |
| token | Yes | | Customer.io App API bearer key. |
| region | No | US | `US` uses `api.customer.io` and `EU` uses `api-eu.customer.io`. |
| start_date | No | 1970-01-01T00:00:00Z | First second, inclusive, for resources with a timestamp in the table below. |
| end_date | No | Job start time | Last second, inclusive. Supply a whole-second ISO-8601 timestamp. The effective end never exceeds job start time. |
| previous_watermark | No | 0 | Previous job's epoch-second watermark. The lower bound becomes the greater of `start_date` and the watermark minus the resource lookback. |
| messages_lookback_days | No | 30 | Lookback for delivery metrics, from 1 to 180 days. |
| activities_lookback_days | No | 7 | Lookback for late activities, from 1 to 30 days. |
| esp_suppression_domains | No | [] | Up to 64 unique lowercase sending domains. An empty list uses the API's unfiltered domain scope. |
| page_size | No | Resource-specific | Maximum requested rows where the API accepts a limit. Omit for other resources. |
| max_pages | No | 10000 | Maximum distinct read requests across pages, inventory, groups and time windows, from 1 to 1,000,000. |
| connect_timeout_ms | No | 10000 | TCP connect timeout, from 1 to 120,000 ms. |
| read_timeout_ms | No | 30000 | Socket read timeout, from 1 to 120,000 ms. |
| request_deadline_ms | No | 120000 | Total time for a request and its retries, from 1 to 600,000 ms. |
| max_attempts | No | 4 | App API attempts including the first, from 1 to 10. |
| max_response_bytes | No | 8388608 | Maximum for both the wire and decompressed response, from 1,024 to 33,554,432 bytes each. |
| tls_trust_certificate | No | JVM trust store | Absolute PEM or DER trust-anchor path on the worker. TLS hostname verification applies to both default and custom trust. |

| Resource | Timestamp field | Pagination or parent |
| --- | --- | --- |
| campaigns | updated | Full collection |
| campaigns_actions | updated | Campaign inventory; continuation pages up to 10 actions |
| newsletters | updated | Continuation; default and maximum page size 100 |
| broadcasts | updated | Full collection |
| broadcast_actions | updated | Broadcast inventory; follows a returned continuation if supplied |
| newsletter_variants | | Paginated newsletter inventory; one contents list per newsletter |
| transactional_messages | updated_at | Full collection |
| sender_identities | | Continuation; includes hidden senders, default and maximum page size 100 |
| segments | updated_at | Full collection |
| segment_usage | | Segment inventory; one usage object per segment |
| subscription_topics | | Full collection |
| object_types | | Full collection |
| workspaces | | Full collection |
| reporting_webhooks | | Full collection |
| snippets | updated_at | Full collection |
| collections | | Full collection |
| messages | created | Continuation; default and maximum page size 1,000; successive 30-day delivery windows |
| activities | timestamp | Continuation; default and maximum page size 100 |
| people | | Search pages up to 1,000 identifiers, then retrieve attributes in groups of up to 100 |
| segment_memberships | | Segment inventory; continuation, default and maximum page size 30,000 |
| esp_suppressions | | Each of the four suppression types and every requested domain; offset, default and maximum page size 1,000 |

The other dated resources use a one-hour lookback. Only rows with a supplied timestamp are compared with the bounds. Provide a new `previous_watermark` when scheduling each subsequent job. Provider retention limits how far back historical activities and message deliveries are available. Metrics may arrive after the delivery timestamp, so a lookback can produce rows seen in an earlier job. Parent discovery uses the complete inventory, including parents outside a child's date range.

## Output and recovery

The output has four columns. `entity_id` is the native identifier, `parent_id` is the immediate inventory identifier or the suppression type and optional domain, and `timestamp` contains epoch seconds for dated resources. `data` contains the original JSON record, with user information, query, and fragment removed from reporting webhook endpoint URLs. Other nested fields and null values keep their native JSON shape. Rows with an identical event, delivery or membership payload retain their original multiplicity.

SeaTunnel uses one reader to follow each resource's order. Checkpoints freeze the end date and retain the raw position, continuation, and digests of the active child and inventory pages. A restored partial page is refetched and verified before emitting the remaining rows. A changed position, expired continuation, or exhausted request budget fails the job. Customer.io can mutate other pages during a crawl. A declared read range does not create a provider-wide snapshot.

Restore requires the same App API key. The checkpoint stores a digest of the credential and read settings. Changing the key fails recovery before the first request, even when rotating keys in the same workspace. After rotation, or when upgrading from a draft checkpoint without credential binding, start a new job. Choose a safe start date or watermark for that workspace and account for any replayed rows.

```hocon
source {
  CustomerIO {
    token = "${customer_app_key}"
    region = "US"
    resource = "messages"
    start_date = "2024-11-01T00:00:00Z"
    end_date = "2024-11-30T23:59:59Z"
    page_size = 500
  }
}
```

[Customer.io App API](https://docs.customer.io/integrations/api/app/)

## Changelog

<ChangeLog />
