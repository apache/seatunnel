import ChangeLog from '../changelog/connector-slack.md';

# Slack

> Slack workspace discovery source (`conversations.list` and `users.list`).

## Description

Reads channel metadata via `GET /api/conversations.list` (`resource = "conversations"`) or workspace user metadata via `GET /api/users.list` (`resource = "users"`).
The existing Slack sink is unchanged.

## Key Features

- [x] Batch
- [ ] Streaming
- [ ] Exactly-once

Only `BATCH` mode and `parallelism = 1` are supported.
The engine-injected failure policy must be `FAIL_FAST`.

## Prerequisites

Create a Slack App and install it to your workspace to obtain a Bot OAuth token (`xoxb-...`) with the required read scopes:
- For `resource = "conversations"`: `channels:read` (and `groups:read`, `im:read`, `mpim:read` depending on configured `types`).
- For `resource = "users"`: `users:read` (and `users:read.email` if `email` is needed; otherwise `email` is `null`).

TLS certificate verification remains enabled. HTTP is supported only for test fixtures with `mock_mode = true` and `token = "mock-token"`.

## Reading and Recovery Contract

- Pagination uses Slack's `limit` (`page_size`, 1–1000) and `response_metadata.next_cursor`. An empty or absent `next_cursor` completes the read; an empty page with a non-empty `next_cursor` continues to the next page.
- Repeated non-empty cursors, `ok: false` API errors (`missing_scope`, `invalid_auth`, etc.), oversized responses, and exceeding `max_pages` fail fast instead of silently truncating results.
- HTTP `429`, `500`, `502`, `503`, `504` and transport errors are retried up to `max_retries`. `Retry-After` (seconds or HTTP-date, up to 60 seconds) is respected.
- Recovery replays the full snapshot from page 0 (`at-least-once`). Slack workspace listings may change during a scan (no snapshot-consistency guarantee). Configure downstream deduplication on `id` if writing to a non-transactional sink.

## Output Schema

The schema is fixed; custom `schema` is not supported.

### `resource = "conversations"`

| Field | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| id | STRING | no | Channel ID |
| name | STRING | yes | Channel name (nullable for DMs/MPIMs) |
| is_channel | BOOLEAN | yes | Public channel flag |
| is_group | BOOLEAN | yes | Legacy private group flag |
| is_im | BOOLEAN | yes | Direct message flag |
| is_mpim | BOOLEAN | yes | Multi-party DM flag |
| is_private | BOOLEAN | yes | Private conversation flag |
| is_archived | BOOLEAN | yes | Archived flag |
| created | BIGINT | yes | Creation Unix epoch seconds |
| updated | BIGINT | yes | Last update Unix epoch ms |
| creator | STRING | yes | Creator user ID |
| num_members | INT | yes | Member count |
| topic | STRING | yes | `topic.value` |
| purpose | STRING | yes | `purpose.value` |
| raw_json | STRING | no | Full channel object serialized as JSON (only when `include_raw_json = true`) |

### `resource = "users"`

| Field | Type | Nullable | Meaning |
| --- | --- | --- | --- |
| id | STRING | no | User ID |
| team_id | STRING | yes | Workspace/team ID |
| name | STRING | yes | Username/handle |
| real_name | STRING | yes | Real name |
| display_name | STRING | yes | `profile.display_name` |
| email | STRING | yes | `profile.email` (requires `users:read.email`) |
| is_admin | BOOLEAN | yes | Workspace admin flag |
| is_owner | BOOLEAN | yes | Workspace owner flag |
| is_bot | BOOLEAN | yes | Bot user flag |
| deleted | BOOLEAN | yes | Deactivated user flag |
| tz | STRING | yes | Timezone identifier |
| updated | BIGINT | yes | Last update Unix epoch seconds |
| raw_json | STRING | no | Full user object serialized as JSON (only when `include_raw_json = true`) |

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| token | STRING | yes | - | Slack Bot OAuth Bearer token (`xoxb-...`) |
| resource | STRING | no | conversations | Discovery resource: `conversations` or `users` |
| types | STRING | no | public_channel | Comma-separated channel types for `conversations.list`: `public_channel`, `private_channel`, `mpim`, `im` |
| exclude_archived | BOOLEAN | no | false | Exclude archived channels when reading `conversations` |
| api_base_url | STRING | no | https://slack.com/api | HTTPS Slack Web API base URL |
| page_size | INT | no | 200 | Items requested per page, 1–1000 |
| max_pages | INT | no | 10000 | Maximum pages before failing, 1–100000 |
| max_retries | INT | no | 3 | Additional retry attempts for 429/5xx/transport errors, 0–5 |
| retry_delay_ms | INT | no | 1000 | Minimum retry delay in ms, 1–60000 |
| request_timeout_ms | INT | no | 30000 | Per-attempt HTTP timeout in ms, 1–120000 |
| max_response_bytes | INT | no | 8388608 | Maximum response size in bytes, 1024–16777216 |
| include_raw_json | BOOLEAN | no | false | Append `raw_json` column (opt-in to limit personal data exposure) |
| mock_mode | BOOLEAN | no | false | Allow HTTP fixtures only with `token = "mock-token"` |

## Example

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  Slack {
    token = "xoxb-your-bot-token"
    resource = "conversations"
    types = "public_channel,private_channel"
    exclude_archived = true
    page_size = 200
  }
}

sink {
  Console {}
}
```

## Changelog

<ChangeLog />
