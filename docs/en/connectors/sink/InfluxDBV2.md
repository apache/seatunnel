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

import ChangeLog from '../changelog/connector-http-influxdb-v2.md';

# InfluxDB 2.x

Use `InfluxDBV2` in a SeaTunnel Zeta job to write insert rows to a native InfluxDB 2.x bucket. Install `connector-http-influxdb-v2` with the SeaTunnel plugin installer.

## Sink options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `url` | String | yes | — | HTTP or HTTPS origin with no path prefix, embedded credentials, query, or fragment. |
| `token` | String | yes | — | Native InfluxDB API token. |
| `organization` | String | one | — | Native organization name. |
| `organization_id` | String | one | — | Native 16-digit hexadecimal organization ID. |
| `bucket` | String | yes | — | Destination bucket name. |
| `measurement` | String | one | — | Fixed measurement name. |
| `measurement_field` | String | one | — | String input column or nested path containing the measurement name. |
| `time_field` | String | no | processing time | Input column or nested path supplying the point timestamp. |
| `precision` | String | no | ns | Timestamp precision, one of `ns`, `us`, `ms`, and `s`. |
| `tag_fields` | Array[String] | no | [] | Input columns or nested paths to write as tags. |
| `value_fields` | Array[String] | yes | — | Nonempty list of input columns or nested paths to write as fields. |
| `create_bucket` | Boolean | no | false | Look up the exact bucket and create it if absent. |
| `retention_seconds` | Long | no | 0 | Retention for a new bucket. Zero keeps data indefinitely. A nonzero value requires `create_bucket` and ranges from 3600 to 9223372036. |
| `batch_rows` | Integer | no | 1000 | Maximum points in one write request, from 1 to 100000. |
| `batch_bytes` | Integer | no | 1048576 | Maximum uncompressed UTF-8 request bytes, from 64 to 16777216. |
| `connect_timeout_ms` | Integer | no | 10000 | TCP connection timeout, from 100 to 300000. |
| `request_timeout_ms` | Integer | no | 30000 | Deadline for a single HTTP attempt, from 100 to 300000. |
| `operation_timeout_ms` | Integer | no | 120000 | Deadline for the full flush, including provisioning and retries. At least `request_timeout_ms` and at most 600000. |
| `max_retries` | Integer | no | 3 | Additional attempts for recognized retryable responses, from 0 to 8. |
| `max_retry_delay_ms` | Integer | no | 60000 | Maximum accepted retry delay, from 250 to 600000. |
| `tls_trust_certificate` | String | no | — | Optional sink-local PEM or base64 DER X.509 trust anchor. HTTPS retains hostname verification. |

Choose exactly one of `organization` and `organization_id`, and exactly one of `measurement` and `measurement_field`.

## Authentication and buckets

Supply the token through the deployment's secret mechanism. Use HTTPS when traffic leaves a trusted network. The token needs write access to the destination bucket. With `create_bucket = true`, it also needs permission to look up and create buckets. Resolving an organization name for creation requires organization read access. For InfluxDB Cloud (TSM), the token determines the destination organization. Configure the corresponding organization's ID and use the appropriate regional endpoint.

Bucket creation is opt-in and occurs before the first nonempty flush. The sink checks for the exact bucket in the requested organization and leaves the retention of existing buckets intact. After an ambiguous creation response, it proceeds only if another read confirms that exact bucket.

## Point mapping

A selection is an exact top-level input column name or a JSON Pointer that begins with `/` and traverses nested row columns. Use `~0` for `~` and `~1` for `/` within a path segment. The last column name is the InfluxDB tag or field key. Select distinct output keys across both lists.

Tags are strings derived from scalar inputs, with null and empty tag values omitted. InfluxDB fields support strings, booleans, signed integers, and finite floating-point values. Decimal inputs use InfluxDB's binary64 float representation. Cast an exact decimal to a string upstream if its decimal digits must be preserved. Null fields are omitted, and each point needs at least one non-null field. Measurements cannot begin with `#` or `_`. Field and tag keys beginning with `_`, plus the reserved `time` key, are invalid. Line breaks and other control characters are rejected.

`time_field` accepts `DATE`, `TIMESTAMP`, `TIMESTAMP_TZ`, and integral epoch inputs. A date starts at midnight UTC, local timestamps are UTC, and timestamps with offsets are converted to UTC. Integers are already in the configured `precision`. Typed times are floored to that precision. If `time_field` is omitted, the writer assigns the point a processing timestamp before batching. Use a stable input timestamp if the job can replay rows. The sink rejects CDC update/delete rows and in-job schema changes.

## Delivery and recovery

Each writer flushes at the configured point or byte limit, on an engine flush signal, and before a checkpoint is acknowledged. An HTTP 204 confirms synchronous completion on InfluxDB OSS. On InfluxDB Cloud it confirms queue acceptance, and data may become queryable later.

The sink retries HTTP 429 and native HTTP 503 with a valid `Retry-After` header within the configured budget. Retries retain identical point bytes and timestamps. HTTP 400 and 422 may indicate a partial write. These responses, unknown outcomes after sending, and other permanent errors fail the writer. In these cases, inspect the destination before replaying. Closing or aborting the writer discards unsubmitted points.

Checkpoint recovery can replay upstream rows. InfluxDB identifies points by measurement, tag set, and timestamp. When replay uses the same identity, InfluxDB merges the field sets and the later value wins for a conflicting field. Processing timestamps can produce additional points on replay. The sink does not provide transactional or exactly-once writes.

## Example

The input contains `metric_name`, `observed_at`, `site`, nested row `device.model`, `reading`, `healthy`, and `display_name`. The example uses the input timestamp in milliseconds and derives the measurement from each row.

```hocon
sink = [
  InfluxDBV2 {
    url = "https://influxdb.example.com:8086"
    token = ${INFLUXDB_TOKEN}
    organization = "operations"
    bucket = "telemetry"
    measurement_field = "metric_name"
    time_field = "observed_at"
    precision = "ms"
    tag_fields = ["site", "/device/model"]
    value_fields = ["reading", "healthy", "display_name"]
  }
]
```

[InfluxDB write API](https://docs.influxdata.com/influxdb/v2/api/write/) · [InfluxDB line protocol](https://docs.influxdata.com/influxdb/v2/reference/syntax/line-protocol/)

<ChangeLog />
