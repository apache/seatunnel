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

import ChangeLog from '../changelog/connector-http-server.md';

# HttpServer

The `HttpServer` source listens for HTTP/1.1 POST and PUT requests on a streaming worker. Run it with source parallelism 1 and send requests to that worker's configured address, port, and exact path. One job owns the port. HTTPS uses a worker-local PKCS12 key store. Plain HTTP can bind only to a loopback address.

## Options

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `bind_address` | string | 127.0.0.1 | Worker IP literal. Non-loopback binds require TLS and a token. |
| `port` | int | - | Required. Listening port from 1 to 65,535. |
| `path` | string | / | Exact HTTP request path, without a query. |
| `format` | string | json | One of `json`, `ndjson`, `text`, or `binary`. |
| `ack_mode` | string | checkpoint | `checkpoint` waits for a source checkpoint. `admission` acknowledges volatile admission. |
| `token` | string | - | Optional bearer token. Required for non-loopback binds. |
| `tls_keystore_path` | string | - | Absolute path to a PKCS12 key store with a certificate and private key on the source worker. |
| `password` | string | - | Password for the key store and private key. Configure together with the key store path. |
| `max_request_bytes` | int | 1048576 | Independent wire and decoded body limits, from 1 to 8,388,608 bytes. |
| `max_pending_requests` | int | 64 | Maximum accepted identities awaiting source publication or acknowledgment, from 1 to 256. |
| `max_buffer_bytes` | int | 16777216 | Queued payload weight limit, from 1,024 to 67,108,864 bytes. |
| `max_concurrent_requests` | int | 8 | Maximum simultaneous HTTP handlers, from 1 to 32. |
| `read_timeout_ms` | int | 10000 | Upload deadline including TLS handshake, from 1 to 120,000 ms. |
| `ack_timeout_ms` | int | 60000 | Maximum checkpoint wait for each connection, from 1 to 300,000 ms. |
| `max_recent_receipts` | int | 1024 | Number of recent receipts retained for duplicate detection, from `max_pending_requests` to 4,096. |

The combined configuration budget is `4 × max_request_bytes × max_concurrent_requests + max_buffer_bytes`, capped at 256 MiB. The buffered weight accounts for record size and per-record metadata. Each request is limited to 1,024 decoded records. HTTP content encoding may be identity or gzip.

## Records

Each valid request produces zero or more records. JSON accepts one object or an array of objects. NDJSON accepts one object per nonblank line. Text splits on line endings and retains blank lines. Binary returns the exact decoded body as one record, including a zero-length body. Text and JSON require UTF-8. Invalid request data is rejected before any rows are queued.

| Column | Type | Contents |
| --- | --- | --- |
| `request_id` | STRING | The validated `X-Request-Id` or a generated UUID. |
| `record_index` | INT | Zero-based index within the request's decoded records. |
| `method` | STRING | POST or PUT. |
| `path` | STRING | The configured request path. |
| `content_type` | STRING | Media type without parameters, or null. |
| `data` | STRING | Decoded text or complete JSON object. Null for binary. |
| `bytes` | BYTES | Content-decoded body for binary. Null for text and JSON. |

## Acknowledgement and recovery

Send a stable `X-Request-Id` of up to 128 letters, digits, dots, underscores, colons, or hyphens. An HTTP 202 echoes that identity and includes `X-SeaTunnel-Ack: checkpoint` or `X-SeaTunnel-Ack: admission`.

With the default `checkpoint` mode, enable periodic streaming checkpoints. The source replies after every row of that request has been emitted and a checkpoint that covers all those rows completes. Verify downstream commits separately. If no covering checkpoint completes in time, the handler can return 504 and the request can still finish later. In `admission` mode, 202 confirms in-memory acceptance. A worker failure can lose that request before publication.

Retries with the same identity and decoded request during the receipt window reuse the acknowledgement. A different request using that identity gets 409. Once a receipt is evicted by count, the identity can be accepted as new. Recovery restores recent fully emitted receipts from the selected savepoint. Connections and pending bodies are transient. A partially published unacknowledged request can be sent again. Use `request_id` with `record_index` to deduplicate its prefix if required. Keep a durable producer copy until the producer's application-level confirmation is sufficient. When an accepted request's queue is full the server returns 503. If every connection handler is in use, new connections can be closed before an HTTP response.

This connector handles ingestion and source acknowledgements. A synchronous business response built from downstream records requires a service with that response contract.

## Example

~~~hocon
env {
  job.mode = "STREAMING"
  parallelism = 1
  checkpoint.interval = 5000
}
source {
  HttpServer {
    port = 8080
    path = "/ingest"
    format = "json"
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
