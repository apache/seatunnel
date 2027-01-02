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

# CustomerIO Sink

Use Customer.io Track v2 to upsert a person or send a person event. The sink sends batches over HTTPS to the configured workspace region.

## Options

| Option | Required | Default | Description |
| --- | --- | --- | --- |
| operation | Yes | | `person_identify` or `person_event`. |
| username | Yes | | Track API Site ID used for Basic authentication. |
| password | Yes | | Track API key used for Basic authentication. |
| region | No | US | `US` uses `track.customer.io` and `EU` uses `track-eu.customer.io`. |
| batch_size | No | 100 | Maximum rows in each batch, from 1 to 500. The encoded byte limits may reduce the effective size. |
| connect_timeout_ms | No | 10000 | TCP connect timeout, from 1 to 120,000 ms. |
| read_timeout_ms | No | 30000 | Socket read timeout, from 1 to 120,000 ms. |
| request_deadline_ms | No | 120000 | Deadline for a batch request, from 1 to 600,000 ms. |
| max_response_bytes | No | 8388608 | Maximum wire and decompressed partial-response size, from 1,024 to 33,554,432 bytes each. |
| tls_trust_certificate | No | JVM trust store | Absolute worker-local PEM or DER trust-anchor path. TLS always verifies the selected hostname. |

Both modes require a nonblank STRING column named `person_email`, which the workspace must allow as an identifier. `person_identify` accepts inserts and update-after rows, and maps the remaining columns to profile attributes. `person_event` accepts inserts. It also requires a nonblank STRING `event_name` up to 100 UTF-8 bytes. Optional `event_id` is an uppercase ULID and optional `timestamp` is an integral epoch-second column. The other columns become event attributes and retain their JSON types. Null event ID and timestamp values are omitted, so the provider can assign defaults. Unsupported change kinds fail the write.

The writer rejects entries over 32,000 UTF-8 bytes and splits batches before the full envelope reaches 500,000 bytes. It flushes on size, engine flush signals and checkpoints including normal end of input. An HTTP 200 acknowledges the batch. For HTTP 207, existing Zeta sink error handling can route the indexed rejected rows and mark the remaining rows accepted. A job without that configuration fails on a rejection. Invalid partial responses, ambiguous outcomes, and other statuses fail the batch without a connector-level replay. Cancellation discards unsent rows and stops waiting for an active request.

A Track request takes effect before SeaTunnel completes the checkpoint. A restored job can replay input rows from its preceding checkpoint. Events with the same stable uppercase ULID qualify for Customer.io's documented 30-day deduplication window. For event feeds that can replay, assign and persist a separate ULID per original event. Profile attribute upserts do not make the workspace's downstream automation effects transactional.

```hocon
sink {
  CustomerIO {
    plugin_input = "orders"
    operation = "person_event"
    username = "${customer_track_site}"
    password = "${customer_track_key}"
    region = "US"
    batch_size = 100
  }
}
```

[Customer.io Track API](https://docs.customer.io/integrations/api/track/)

## Changelog

<ChangeLog />
