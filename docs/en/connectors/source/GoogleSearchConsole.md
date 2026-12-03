import ChangeLog from '../changelog/connector-google-search-console.md';

# GoogleSearchConsole

<!--
 Licensed to the Apache Software Foundation (ASF) under one or more
 contributor license agreements. See the NOTICE file distributed with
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

## Description

Read Google Search Console search-analytics reports through the Search Console API v3
`searchAnalytics.query` REST method. This source reads aggregated reporting rows, **not raw
events, CDC, or an immutable snapshot**.

## Supported Connector Version

Google Search Console, original Search Console API v3. The connector artifact bundles its Google
authentication and HTTP dependencies; no separate driver installation is required.

## Supported Engines

SeaTunnel Zeta, Flink and Spark.

## Key Features

- Batch only, source parallelism must be 1.
- One property and one inclusive absolute date range, in Pacific Time as the API requires.
- Explicit dimensions and matching SeaTunnel schema with fixed metric columns.
- Day-windowed queries: one request per `window_days` slice when grouped by date.
- Bounded page requests, response sizes, deadlines and transient-error retries.

## Consistency and Recovery

When grouped by date, the API sorts rows ascending by date; otherwise it sorts rows by clicks
descending. The connector checks this ordering across the pages of a report and rejects a page
whose order regresses, because the report may have changed between requests. The next `startRow`
advances by the number of rows actually returned. A short or empty page terminates its window,
and the source never truncates at `max_report_rows`.

These checks do not prove completeness or snapshot consistency. Search Console can revise
historical data between requests without changing its count or ordering, and
`data_state = "all"` additionally includes fresh data that is still subject to revision. Prefer
a settled historical range with `data_state = "final"` and reconcile results with the property
when consistency matters.

A single report is read while the common single-split reader holds the checkpoint lock. There
are no page checkpoints or resumable offsets. Recovery replays the whole report from `startRow`
zero with the same absolute dates. The connector does not restart internally on a changing
report. Engine/job restart limits remain the operator's responsibility. Previously emitted rows
can be replayed, and a late page failure can leave partial output in a nontransactional sink.
Use a staging/replacement workflow or a sink suited to your recovery requirements; do not treat
failed-job output as complete.

## Authentication

Grant the service-account email read access to the verified Search Console property. Supply a
trusted service-account JSON file on every worker at the configured path. Only service-account
key files are supported in V1: there is no Application Default Credentials, raw token, user
refresh-token or workload federation mode.

The connector uses Google Auth Library with the `webmasters.readonly` scope. It refreshes
before expiry and once on HTTP 401 per page. Token exchange uses the fixed
`https://oauth2.googleapis.com/token` endpoint and is bounded by the HTTP/report deadline.
Malformed keys, nonstandard token URIs and refresh failures fail without including keys, tokens,
HTTP bodies or underlying authentication exceptions in connector diagnostics. Keep key files
restricted to the worker account. Do not put key contents in the job configuration.

`emulator_url` is an explicit **unauthenticated test-fixture origin**, not an official Search
Console emulator. It is mutually exclusive with the key file and supports only a non-Google HTTP
origin, without userinfo, query, fragment or path. Never use this mode for production Search
Console access. Production requests use the fixed HTTPS Google endpoint. Redirects, cookies and
implicit HTTP retries are disabled.

## Source Options

| Name | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| site | string | yes | - | URL-prefix property (https://host/path) or Domain property (sc-domain:example.com). URL-encoded into the request path. |
| start_date | string | yes | - | Inclusive absolute start date, `yyyy-MM-dd` in Pacific Time as the API requires. |
| end_date | string | yes | - | Inclusive absolute end date, not before start_date and at most 3660 days after it. |
| dimensions | array | no | [] | Ordered unique dimensions from date, query, page, device, country and searchAppearance; at most 6. |
| search_type | string | no | web | Search result type: web, image, video, news, discover or googleNews. |
| data_state | string | no | final | final returns only finalized data; all also includes fresh data whose later revisions may change values. |
| window_days | int | no | 1 | Days per query window when the date dimension is grouped; 1 follows Google's one-query-per-day guidance; 1 to 366. Above 1 requires the date dimension. |
| schema | config | yes | - | Exactly all dimensions followed by clicks, impressions, ctr, position, in order. |
| service_account_key_file | string | conditional | - | Trusted service-account file on workers; at most 1 MiB. Exactly one authentication option is required. |
| emulator_url | string | conditional | - | Unauthenticated local/isolated HTTP fixture origin, mutually exclusive with key file. |
| row_limit | int | no | 1000 | Rows requested per page; the API valid range is 1 to 25000. |
| max_report_rows | int | no | 1000000 | Fail if rows across the whole report exceed this bound; range 1 to 10000000. Never truncates. |
| max_response_bytes | int | no | 4194304 | Maximum response bytes per page; 1024 to 16777216. Oversize responses are not retried. |
| request_timeout_ms | int | no | 30000 | Total HTTP request deadline including response body; 100 to 120000 ms. |
| report_timeout_ms | int | no | 600000 | Whole report deadline checked between rows/requests; 100 to 3600000 ms. |
| max_retries | int | no | 3 | Additional attempts per report page for 429, 500, 502, 503, 504 or transport failure; 0 to 5. |
| max_retry_wait_ms | int | no | 30000 | Maximum retry wait; 1000 to 120000 ms. Longer Retry-After fails the job instead of retrying early. |

The schema must use STRING for every dimension and DOUBLE for every metric column; incompatible
types fail during factory construction. Retries use bounded exponential backoff with jitter and
honor `Retry-After` seconds or HTTP dates. Invalid JSON, duplicate JSON fields, a trailing token
after the first value, a non-object response, an `error` field, a page returning more rows than
`row_limit`, more than one row without dimensions, a row width that does not match the configured
dimensions, missing metrics, an invalid `responseAggregationType`, nonfinite or negative metric
values, or `ctr` outside 0..1 fail the page and are not retried.

Memory is bounded per page, not for the whole report. JSON parsing and typed rows require more
memory than the byte limit itself. Tune both row_limit and the byte limit for the worker heap.
Close/cancellation aborts active HTTP requests and wakes retry waits. Apache HttpClient resolves
hostnames synchronously before socket connection; JVM/platform DNS lookup can block outside
connect/socket timeouts, and aborting a request does not guarantee interruption of that lookup.
Request/report deadlines and cancellation are therefore not hard wall-clock bounds while DNS
resolution is blocked; this also applies to OAuth token requests.

## Data Types

All dimensions use STRING, including date-like dimension values; the source does not reinterpret
them as dates. The metric columns clicks, impressions, ctr and position always use DOUBLE: the
API's integer click and impression counts are emitted as DOUBLE. Nonfinite or negative values,
and `ctr` outside 0..1, fail. DOUBLE has floating-point precision; counts and positions are not
exact-decimal values.

The request body is fixed: startDate, endDate, dimensions, type, dataState, rowLimit and
startRow. V1 applies no dimension filters and no per-hour granularity; the API v3 exposes
neither for `searchAnalytics.query`. No network call is made to discover or mutate the schema
during factory construction.

## Example

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}
source {
  GoogleSearchConsole {
    site = "https://www.example.com/"
    service_account_key_file = "/run/secrets/gsc-service-account.json"
    start_date = "2024-01-01"
    end_date = "2024-01-31"
    dimensions = ["date", "query"]
    window_days = 1
    schema {
      fields {
        date = string
        query = string
        clicks = double
        impressions = double
        ctr = double
        position = double
      }
    }
  }
}
sink {
  Console {}
}
```

For an isolated mock test, replace `service_account_key_file` with `emulator_url = "http://fixture:1080"`.
Never configure both.

## Verification

The connector includes deterministic unit tests for request construction, window arithmetic,
site URL encoding, response parsing and option validation, plus a packaging test and a
mock-server engine E2E test covering windowed pagination, a rate-limited retry and short-page
termination. Authentication is tested with generated RSA credentials and a mock OAuth token
exchange; these tests do not verify a live Search Console property. Before a production handoff,
verify property access, quota behavior and data freshness using authorized real-property
credentials. No such credentials are bundled with the connector.

## References

- [searchAnalytics.query REST API](https://developers.google.com/webmaster-tools/search-console-api-original/v3/reference/searchanalytics/query)
- [Search Console API v3](https://developers.google.com/webmaster-tools/search-console-api-original/v3/)

## Changelog

<ChangeLog />
