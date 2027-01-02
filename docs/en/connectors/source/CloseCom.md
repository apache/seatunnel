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

import ChangeLog from '../changelog/connector-http-closecom.md';

# Close.com

The `CloseCom` source reads CRM records and metadata from `https://api.close.com/api/v1/`. Use one selected resource per bounded batch and set parallelism to 1. The API key requires read access to the requested resource. Send As returns associations visible to the authenticated user under the API's default allowing-user filter.

## Resources

| Resource value | Pagination and default / maximum page size |
| --- | --- |
| `users`, `lead_custom_fields`, `contact_custom_fields`, `opportunity_custom_fields`, `activity_custom_fields` | Offset, 1,000 / 1,000 |
| `contacts` | Offset, 100 / 1,000 |
| `lead_statuses`, `opportunity_statuses`, `integration_links`, `pipelines`, `send_as`, `custom_activities`, `roles` | Unpaged |
| `email_templates` | Offset, 100 / 5,000 |
| `email_sequences` | Offset, 1,000 / 1,000 |
| `dialer` | Offset, 100 / 100 |
| `email_bulk_actions`, `sequence_subscription_bulk_actions`, `delete_bulk_actions`, `edit_bulk_actions` | Offset, 100 / 1,000 |
| `smart_views` | Offset, 100 / 600, lead Smart Views |
| `leads` | Offset, 200 / 200, bounded by `date_updated` locally |
| `opportunities` | Offset, 250 / 250, filter by `date_updated` |
| `events` | Cursor, 50 / 50, filter by `date_updated` |
| `created_activities`, `note_activities`, `email_thread_activities`, `email_activities`, `sms_activities`, `call_activities`, `meeting_activities`, `lead_status_change_activities`, `opportunity_status_change_activities`, `task_completed_activities` | Offset, 100 / 100, filter by `date_created` |
| `lead_tasks`, `incoming_email_tasks`, `email_followup_tasks`, `missed_call_tasks`, `answered_detached_call_tasks`, `voicemail_tasks`, `opportunity_due_tasks`, `incoming_sms_tasks` | Offset, 1,000 / 1,000, filter by `date_created` |
| `google_connected_accounts`, `custom_email_connected_accounts`, `zoom_connected_accounts` | Unpaged, filter by account type locally |

The event log retains up to 30 days and may consolidate recent updates. Close.com can restrict event detail fields by permissions and age. Contact offsets are capped at 15,000, Smart Views at 600, email templates and bulk actions at 10,000, and sequences at 100,000. Leads, opportunities and activities have an advertised 250,000 offset maximum, which some organizations reduce to 35,000. When more matching results require an offset beyond the available limit, the source fails explicitly. Use a smaller supported date window where the API accepts it. [Close.com pagination](https://developer.close.com/api/overview/pagination)

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `api_key` | string | yes | - | Close.com API key used as the HTTP Basic username. |
| `resource` | string | yes | - | One resource from the table above. |
| `start_date` | string | no | - | Initial UTC date or ISO 8601 timestamp with an offset. Enables time filtering. |
| `end_date` | string | no | first read time | Inclusive upper bound for a time-filtered batch, in the same format. |
| `incremental_start` | string | no | - | A previous cursor timestamp. Requires `start_date`. |
| `lookback_seconds` | int | no | 1 | Overlap before `incremental_start`, from 0 to 86,400 seconds. |
| `page_size` | int | no | resource-specific | Override the documented page size. Range 1 to the resource maximum. Unpaged reads ignore a valid value from 1 to 5,000. |
| `max_pages` | int | no | 10000 | Maximum accepted pages per batch, from 1 to 100,000. Exceeding the budget fails the job. |
| `connect_timeout_ms` | int | no | 10000 | TCP connect timeout in milliseconds, from 1 to 120,000. |
| `read_timeout_ms` | int | no | 30000 | Socket read timeout in milliseconds, from 1 to 300,000. |
| `request_deadline_ms` | int | no | 60000 | Total budget for one GET and its retries in milliseconds, from 1 to 300,000. |
| `max_attempts` | int | no | 4 | Maximum attempts for a retryable GET, from 1 to 10. |
| `max_response_bytes` | int | no | 8388608 | Independent compressed and decompressed response limit, from 1,024 to 33,554,432 bytes. |
| `tls_trust_certificate` | string | no | JVM trust | Absolute path on the engine worker to a PEM or DER trust certificate. Hostname verification always applies. |

## Row schema

The source emits `entity_id`, `cursor_timestamp`, and `data` as strings. `cursor_timestamp` is normalized to UTC for resources with date support and is SQL null for other resources. `data` contains the complete JSON object returned for the record, including JSON nulls, precise numbers and nested fields. Downstream access controls should account for the personal and CRM data available to the configured API key.

## Date windows and recovery

Omit all date options to read the available collection without a date filter. With `start_date`, the lower bound is the same date or the later of that date and `incremental_start` minus `lookback_seconds`. The upper bound is inclusive and fixed when the reader starts. Leads include the lower bound and scan unfiltered offset pages. Opportunities, events, activities and tasks exclude the lower bound. On event cursor continuations, the provider requires the date query to be omitted. The connector still applies the frozen window to each returned event. Use overlapping event windows to accommodate late visibility and event consolidation. [Close.com event list](https://developer.close.com/api/resources/events/list)

The checkpoint stores paging progress and a digest of any partially published page. Restore re-fetches that page, compares its digest and skips its saved raw row positions. Changes to the saved page or read scope fail restore. Offset pagination over a changing account can still shift later records between pages. A later batch uses an explicitly supplied `incremental_start` and may return overlapping records.

## Example

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  CloseCom {
    api_key = ${CLOSE_API_KEY}
    resource = "opportunities"
    start_date = "2026-01-01"
    end_date = "2026-01-31T23:59:59Z"
    page_size = 100
  }
}
sink {
  Console {}
}
~~~

## Changelog

<ChangeLog />
