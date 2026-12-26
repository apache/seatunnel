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
import ChangeLog from '../changelog/connector-http-easypost.md';

# EasyPost

`EasyPost` reads nine EasyPost v2 list resources in a bounded SeaTunnel Zeta job with source parallelism 1. The API key supplied in `token` is the HTTPS Basic username with an empty password. This source only uses GET. [EasyPost authentication](https://docs.easypost.com/docs/authentication)

## Resources

Select each needed resource explicitly. A test key only sees test data and cannot list production-only resources. End Shippers requires access to the End Shipper API.

| Resource | GET after `/v2` | Response and paging | Local time column |
|---|---|---|---|
| `batches` | `/batches` | `batches`, `before_id` | `updated_at` |
| `addresses` | `/addresses` | `addresses`, `before_id` | — |
| `trackers` | `/trackers` | `trackers`, `before_id` | `updated_at` |
| `metadata_carriers` | `/metadata/carriers` | `carriers`, single listing | — |
| `end_shippers` | `/end_shippers` | `end_shippers`, `after_id` | — |
| `webhooks` | `/webhooks` | `webhooks`, single listing | `created_at` |
| `users_children` | `/users/children` | `children`, `after_id`, production key | `created_at` |
| `carrier_accounts` | `/carrier_accounts` | Root array, production key | `updated_at` when available |
| `api_keys` | `/api_keys` | Root owner hierarchy, production key | — |

Paged resources continue from the last raw record until the provider returns `has_more=false`. Empty continuing pages, overlaps with the preceding page and repeated recent cursors fail. Bounds filter the provider's returned records locally, including both endpoints, using the date field in the table. A carrier account without an update time is returned with a null `record_time`. Selecting an unfiltered resource alongside a timestamped resource still returns all available unfiltered records. Provider listing defaults, inventory visibility and retention apply. For example, the provider documents a one-month default creation-time filter for Batches and Trackers. A local `updated_at` filter cannot expand the provider's creation-time scope. [Pagination](https://docs.easypost.com/docs/pagination), [Batches](https://docs.easypost.com/docs/batches), [Trackers](https://docs.easypost.com/docs/trackers), [End Shippers](https://docs.easypost.com/docs/endshippers), [Child Users](https://docs.easypost.com/docs/users/child-users)

Each row has four string fields. `resource` is the selected name, `record_id` is the provider ID or the name for `metadata_carriers`, `record_time` is the selected timestamp normalized to UTC or null, and `payload` is a JSON string. Native JSON retains exact numeric values.

### Administrative fields

By default the source projects the following fields:

| Resource | Fields retained by default |
|---|---|
| `webhooks` | `id`, `object`, `mode`, `created_at`, `disabled_at`, and `url_origin`. The origin contains only scheme, host and optional port. |
| `users_children` | `id`, `object`, `parent_id`, `name`, `phone_number`, `verified`, and `created_at` |
| `carrier_accounts` | `id`, `object`, `type`, `description`, `reference`, `readable`, `billing_type`, `clone`, `created_at`, and `updated_at` |
| `api_keys` | One row per owner with `id`, `parent_id`, and `keys`. Each key contains `id`, `object`, `mode`, `active`, and `created_at`. The root owner's `parent_id` is null. |

`include_sensitive_fields = true` exports the full JSON of each selected administrative resource. The `api_keys` resource then emits one row keyed by the root owner's ID containing the complete native owner tree. This mode can export **live API keys, carrier passwords and webhook authentication data in plaintext**. Use a protected sink with access and retention settings appropriate for credentials. The source never requests webhook URLs. [Webhooks](https://docs.easypost.com/docs/webhooks), [Carrier Accounts](https://docs.easypost.com/docs/carrier-accounts), [API Keys](https://docs.easypost.com/docs/api-keys)

## Options

| Name | Type | Required | Default | Description |
|---|---|---|---|---|
| `token` | string | yes | — | EasyPost API key |
| `resources` | list of strings | yes | — | Ordered nonempty selection from the resource table, without duplicates |
| `include_sensitive_fields` | boolean | no | `false` | Export full administrative records when at least one administrative resource is selected |
| `start_date` | string | for timestamped resources | — | Inclusive lower bound in RFC 3339 with an explicit offset and up to 9 fractional digits |
| `end_date` | string | no | scan start time | Inclusive upper bound, frozen in the split on creation |
| `endpoint` | string | no | `https://api.easypost.com` | HTTPS origin without a base path, query, fragment or credentials |
| `trust_certificate` | string | for custom origins | — | Inline X.509 PEM of up to 64 KiB for a custom origin. The official origin uses system trust. |
| `page_size` | int | no | `10` | Requested size on paginated endpoints, from 1 to 100 |
| `max_requests` | int | no | `10000` | Maximum logical list requests across all resources, from 1 to 100000 |
| `max_attempts` | int | no | `4` | Attempts per logical list request including the first, from 1 to 6 |
| `min_request_interval_ms` | int | no | `200` | Minimum worker-local spacing between attempts, from 0 to 240000 ms |
| `request_timeout_ms` | int | no | `30000` | Logical request deadline including pacing, retry and decode, from 100 to 600000 ms. Must exceed the spacing. |
| `max_response_bytes` | int | no | `16777216` | Maximum decoded response bytes, from 1024 to 33554432 |

Date options require a timestamped resource and an explicit offset. Selected read endpoints must return UTF-8 JSON. Gzip is accepted within the decoded cap. A single unpaged listing permits up to 50,000 rows, and key inventory permits up to 50,000 keys and 16 levels below the root owner. HTTP 429 and selected transient errors retry under the request deadline, respecting a valid `Retry-After`. Worker-local pacing cannot coordinate a key shared across jobs or clients. [Rate limiting](https://docs.easypost.com/guides/rate-limiting-guide)

## Checkpoint recovery

An assigned split persists the selected resource position, native cursor, frozen date bound and, for a partial page, the committed row offset and response fingerprint. After restart the reader verifies the effective page before publishing its remainder. It does not persist the API key or response contents. A finished split resumes without another request. Resource order, dates, credential scope, endpoint and administrative export mode must match on restore. EasyPost listings can change while a job runs. Local timestamp filtering and checkpoint recovery do not provide a provider snapshot, a cross-job watermark, or a guarantee that historical updates outside provider scope are available.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  EasyPost {
    token = ${?EASYPOST_API_KEY}
    resources = ["batches", "trackers", "metadata_carriers"]
    start_date = "2026-01-01T00:00:00Z"
    end_date = "2026-01-02T00:00:00Z"
  }
}
sink {
  Console {}
}
```

## Changelog

<ChangeLog />
