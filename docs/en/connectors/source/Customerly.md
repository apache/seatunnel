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
import ChangeLog from '../changelog/connector-http-customerly.md';

# Customerly

The Customerly source reads leads and users in a bounded job with source parallelism 1. It uses Customerly REST API v2. Use a Customerly project access token that can list and read contacts. The source sends it in the HTTPS `Authorization: Bearer` header. [Customerly authentication](https://customerly.readme.io/reference/intro-to-the-customerly-api)

## Resources

| Resource | Discovery | Detail |
| --- | --- | --- |
| `leads` | `GET /v2/contacts?role=lead` | `GET /v2/contacts/{contact_id}` |
| `users` | `GET /v2/contacts?role=user` | `GET /v2/contacts/{contact_id}` |

The source follows the provider's numeric continuation offset until the response contains `"cursor": null`. It uses ascending internal ID order and verifies the role and ID before emitting each detailed profile. This includes an extra request per contact. A denied or missing profile fails the scan because the source cannot confirm its contents or eligibility. Customerly announced retirement of v1 on December 31, 2026. [List contacts](https://customerly.readme.io/reference/get_officialcustomerly_apipublic_v2_contacts_contacts_listcontacts) · [Get a contact](https://customerly.readme.io/reference/get_officialcustomerly_apipublic_v2_contacts_contacts_getcontact) · [v1 retirement](https://www.customerly.io/changelog/rest-api-v1-retirement-december-2026/)

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | Customerly project access token. |
| `resources` | list of strings | no | `["leads", "users"]` | Ordered, nonempty subset of resources. |
| `start_datetime` | string | no | | Inclusive `last_update` threshold in the native `yyyy-MM-dd HH:mm:ss` format. |
| `page_size` | integer | no | `50` | Number of contacts requested per list request. Range 1–100. |
| `max_requests` | integer | no | `100000` | Logical list and detail request limit across the scan. Range 1–1000000. |
| `max_attempts` | integer | no | `4` | Maximum attempts per HTTP read including the first. Range 1–6. |
| `min_request_interval_ms` | integer | no | `100` | Minimum delay after each HTTP attempt. Range 0–240000. |
| `request_timeout_ms` | integer | no | `30000` | Deadline for each list or detail response including pacing, retries and decoding. Range 100–300000 and greater than `min_request_interval_ms`. |
| `max_response_bytes` | integer | no | `8388608` | Maximum decoded bytes per response. Range 1024–33554432. |
| `endpoint` | string | no | `https://api.customerly.io` | HTTPS origin. Supply only the scheme, host and optional port. |
| `trust_certificate` | string | conditional | | Worker-local X.509 PEM file required for a custom `endpoint`. The default origin uses JVM trust. |

## Output

| Field | Type | Description |
| --- | --- | --- |
| `resource` | string | `leads` or `users`. |
| `contact_id` | string | Internal Customerly integer ID rendered as decimal text to preserve precision. |
| `last_update` | nullable string | Customerly's contact modification timestamp from the detail response. |
| `payload` | string | Complete returned detail as JSON, including custom attributes, tags, nested values and explicit nulls. |

With `start_datetime`, the source still traverses both the selected contact lists and their detail responses. It emits details at or after the threshold and includes profiles whose modification date is null or absent to avoid silently excluding contacts with unknown dates. Comparison uses the native date and time without a timezone conversion. Schedule successive jobs with an explicit threshold and account for repeated records on the inclusive boundary.

Checkpoints save the role, provider offset and committed detail ordinal. Resume inside a list page re-reads that page and checks a fingerprint before it requests the remaining details. Retries and fingerprint verification are excluded from the logical request budget. Customerly's offsets traverse a live collection. Concurrent deletion, insertion or role changes can move contacts across pages. For a stable export, schedule the scan when contact membership is stable. A detected changed or overlapping page fails the job.

The client keeps TLS hostname validation, disables redirects, and limits decoded JSON size and nesting. It retries transient reads within the original deadline and honors `Retry-After`. Successful profiles produce insert rows.

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Customerly {
    token = ${CUSTOMERLY_TOKEN}
    resources = ["leads", "users"]
    start_datetime = "2026-01-01 00:00:00"
    plugin_output = "customerly_contacts"
  }
}
sink {
  Console {
    plugin_input = "customerly_contacts"
  }
}
```

## Changelog

<ChangeLog />
