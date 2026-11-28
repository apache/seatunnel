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

import ChangeLog from '../changelog/connector-http-tableau-crm.md';

# Tableau CRM Sink

Loads datasets into Salesforce CRM Analytics with the External Data API. One SeaTunnel Zeta writer
stages an upload and its contiguous CSV parts. The checkpoint completion callback requests
processing and waits for the provider's `Completed` status.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| instance_url | string | Yes | | HTTPS Salesforce My Domain origin, such as `https://example.my.salesforce.com`. |
| dataset_alias | string | Yes | | CRM Analytics dataset API alias, up to 80 characters. |
| dataset_container | string | No | | App developer name or Salesforce app ID. |
| operation | enum | No | APPEND | `APPEND`, `DELETE`, `OVERWRITE`, or `UPSERT`. |
| metadata_json | string | Conditional | | Native metadata JSON. Required for append, delete and upsert. |
| expected_rows | long | Conditional | | Exact positive count of the complete input dataset for overwrite. |
| append_timestamp_to_alias | boolean | No | false | Add the upload's epoch millisecond timestamp to the dataset alias for overwrite. The base alias can be at most 65 characters. |
| dataflow_id | string | No | | Existing configured CRM Analytics dataflow to start after an initial successful upload. |
| api_version | string | No | 66.0 | Pinned Salesforce REST API version. |
| auth_mode | enum | No | ACCESS_TOKEN | `ACCESS_TOKEN` or `JWT_BEARER`. |
| token | string | Conditional | | OAuth access token supplied through secret injection in access token mode. |
| login_url | string | No | https://login.salesforce.com | HTTPS login origin and audience in JWT mode. Use the applicable Salesforce sandbox login origin for a sandbox. |
| client_id | string | Conditional | | External client application consumer key in JWT mode. |
| username | string | Conditional | | Salesforce user authorized for the external client application in JWT mode. |
| private_key_file | string | Conditional | | Worker-local unencrypted PKCS#8 RSA PEM signing key in JWT mode. |
| trust_certificate | string | No | | Worker-local X.509 CA PEM certificate or bundle. JVM trust applies by default. |
| part_bytes | int | No | 8388608 | Maximum compressed bytes per part, from 1024 to 9999999. |
| max_upload_bytes | int | No | 33554432 | Maximum uncompressed upload bytes. The supported range is 1024–134217728. |
| request_timeout_ms | int | No | 30000 | Per-request deadline including read retries, from 100 to 300000 milliseconds. |
| process_timeout_ms | int | No | 120000 | Separate deadline for staging and for asynchronous processing, from 1000 to 900000 milliseconds. |
| poll_interval_ms | int | No | 1000 | Milliseconds between status reads, from 100 to 60000. It must be less than the processing deadline. |
| read_attempts | int | No | 3 | Attempts per read, including the first. The supported range is 1–5. |

Use an OAuth token or a JWT application authorized for the chosen org. JWT exchange checks the
returned tenant origin. Keep client credentials and key files private. TLS validates the destination
hostname, and the client disables redirects. Salesforce lists the legacy SOAP login retirement
schedule in its authentication documentation. [Salesforce authentication migration](https://help.salesforce.com/s/articleView?id=005387171&type=1)

## Dataset operations

| Operation | Input contract |
| --- | --- |
| APPEND | Insert rows with metadata matching the dataset. Omit the unique ID property. |
| DELETE | Key rows with one nonempty Text column declared as the unique ID. Accepts INSERT and DELETE row kinds. |
| UPSERT | Rows with one nonempty Text unique ID and schema-matched metadata. Accepts INSERT and UPDATE_AFTER. |
| OVERWRITE | Insert rows for one complete declared dataset. Use a BATCH job with parallelism 1 and omit `checkpoint.interval`. |

Use parallelism 1 for all operations. Append, delete and upsert close an upload at a checkpoint
or at batch completion. Each processed upload counts against the provider's per-dataset limit.

Overwrite requires exactly `expected_rows` rows. A manual savepoint before that count fails
before any upload can stage. A savepoint at the count is eligible to publish the declared snapshot.
An extra row is rejected. If it arrives after a savepoint at the declared count, Salesforce may
already have processed the declared snapshot. Supply a stable bounded input with a known count and
exclusive access to the destination dataset while it is loading.

## CSV and metadata

The connector writes UTF-8 comma-separated CSV with CRLF records and doubles embedded quotes.
A null uses an empty field and an empty string uses a quoted empty field. Native metadata governs
how Salesforce interprets both. When metadata is supplied, it must describe one object and list
its fields in input schema order. Omit `numberOfLinesToIgnore` or set it to 0 for headerless CSV.
Set it to 1 to include a header. Overwrite without metadata writes a header and lets Salesforce
interpret values as Text.

Text preserves scalar values and enforces the declared precision. Numeric columns require a
default, precision and scale. The writer rejects values that require rounding or exceed provider
precision. Date columns use the metadata's date format. Binary values in Text columns use Base64.
Flatten complex fields before writing. A single gzip stream is produced before splitting and is
limited to 1024 contiguous parts. [Salesforce metadata and CSV format](https://developer.salesforce.com/docs/analytics/bi-dev-guide-ext-data/guide/bi-ext-data-schema-reference.html)

## Processing and recovery

Each upload receipt identifies its job, tenant, target, input position and exact CSV fingerprint.
After staging, the writer saves its header and part IDs as engine state, without source row bytes.
Before setting `Action=Process`, the committer checks the scoped header, part IDs and numbering.
A provider failure, abort or completed-with-warnings status fails the job.

A terminal batch barrier may leave no persisted checkpoint. For the same job ID and row range, the
sink uses a bounded upload filename lookup to recognize an already submitted or completed upload
with the same fingerprint. An ambiguous lookup, changed input or unprocessed staging record without
a saved receipt stops the job for reconciliation. A new job ID starts an independent load. Salesforce
filenames have no uniqueness constraint. A delayed response can leave a staging record for
inspection. Inspect incomplete uploads before starting independent work on the same target.
Use a stable upstream order across restarts.

The optional dataflow uses the fixed supplied ID and starts only after an initial completed upload.
Its definition is managed in Salesforce. A dataflow request with an uncertain reply needs operator
reconciliation. Recovery can resolve an upload without starting the dataflow again.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
sink {
  TableauCRM {
    source_table_name = "complete_snapshot"
    instance_url = "https://example.my.salesforce.com"
    token = "${salesforce_access_token}"
    dataset_alias = "Quarterly_Inventory"
    operation = "OVERWRITE"
    expected_rows = 25000
  }
}
```

See the [Salesforce External Data API](https://developer.salesforce.com/docs/analytics/bi-dev-guide-ext-data/guide/bi-ext-data-overview.html)
and [upload limits](https://developer.salesforce.com/docs/analytics/bi-dev-guide-ext-data/guide/bi-ext-data-limits.html).

## Changelog

<ChangeLog />
