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

## Conversation history

Set `channel_ids` to read message history. Omit discovery options such as `resource` and `types`. The defaults below apply only to history reads.

Read bounded conversation history with Slack's `conversations.history` Web API.

### Support

- Batch source; set source parallelism to **1**.
- Explicit conversation IDs, opaque cursor pagination and checkpoint restore.
- No Events API streaming, channel discovery, thread-reply traversal (`conversations.replies`), files, users or other Slack data streams. History entries returned by this API are emitted as supplied. Workspace retention, token access and Slack API limits determine which messages are available.

Install the existing `connector-slack` plugin. The Source uses the default-masked `token` credential option. Existing Slack Sink configurations retain their `oauth_token` option.
A bot needs membership in each conversation and the applicable `channels:history`, `groups:history`, `im:history` or `mpim:history` scope. User token access follows Slack's access rules. Private history requires appropriate membership. This connector does not expand token permissions.

### Source options

| Option | Type | Required | Default | Meaning |
| --- | --- | --- | --- | --- |
| token | string | yes | — | Token sent only in the Authorization header; use your secret provider. |
| channel_ids | list of strings | yes | — | 1–10000 distinct alphanumeric conversation IDs. |
| api_root | string | no | https://slack.com/api/ | Trusted API root ending in `/`; no credentials, query or fragment. HTTP is for fixtures only. All redirects fail. |
| page_size | int | no | 15 | 1–999 requested messages; Slack can cap the effective page size. |
| oldest | string | no | — | Exclusive lower Unix timestamp, e.g. `"1700000000.000001"`. |
| latest | string | no | source creation time | Exclusive upper Unix timestamp, frozen once and preserved in checkpoints. |
| request_timeout_ms | int | no | 30000 | Whole HTTP attempt deadline, 1–300000 ms. |
| max_retries | int | no | 3 | 0–10 additional attempts for transport errors, HTTP 429 and 5xx. |
| retry_backoff_ms | int | no | 1000 | Fixed delay, 1–max_retry_delay_ms. |
| max_retry_delay_ms | int | no | 120000 | 1–300000 ms. A larger or malformed Retry-After fails instead of retrying early. |
| max_response_bytes | int | no | 4194304 | 1–67108864 uncompressed bytes per page; exceeding the limit fails. |
| max_pages_per_channel | int | no | 10000 | 1–100000 pages per conversation, including empty pages; exceeding the limit fails instead of truncating. |

Timestamps must be nonnegative decimal strings of at most 40 characters; `oldest` must be less than `latest`. Values are never converted to floating point. Do not configure a custom schema: the source supplies the fixed schema below. Both boundaries are exclusive (`inclusive=false`).

### Output schema

All eight columns are `STRING`, in this order:

| Column | Meaning |
| --- | --- |
| channel_id | Configured conversation ID (non-null). |
| ts | Original Slack timestamp string (non-null), retaining all decimal digits. |
| thread_ts | Thread timestamp, or null when absent. |
| user | User ID, or null when absent. |
| text | Text preserving Unicode, or null when absent. |
| type | Message/event type, or null when absent. |
| subtype | Message subtype, or null when absent. |
| raw_json | Complete message object as JSON (non-null); whitespace is not preserved. |

### Pagination, failure and recovery

Short and empty pages continue when `response_metadata.next_cursor` is nonempty. An empty cursor ends the conversation. `has_more=true` without a usable cursor, malformed responses and repeated cursors fail before emitting that page. Response memory, page count, cursor length (4096 characters) and retry duration are bounded. Slack HTTP-200 `ok:false`, permanent HTTP errors and redirects fail; they are never interpreted as empty history. Error messages expose only allow-listed Slack error codes and numeric channel position, never response bodies or tokens.

State version 2 records conversation position, cursor, frozen upper boundary and the accepted count plus a SHA-256 digest of the exact eight output columns on a partial page. Complete response and prefix validation run outside checkpoint locks. Each poll accepts at most one prepared row before yielding; the final row advances the cursor/conversation and resets the prefix atomically. HTTP reads and retry waits use one owned worker with at most one pending request. A single blocked collector call still follows engine checkpoint/cancellation behavior. Restore refetches the current page and verifies its entire accepted prefix before skipping it; a changed, reordered or missing prefix fails before new output. Earlier development checkpoint formats are unsupported. Rows accepted after the last completed checkpoint can replay, according to downstream recovery semantics. Use `(channel_id, ts)` as a downstream idempotence key; this is not an exactly-once sink delivery guarantee. A frozen upper boundary does not make mutable Slack history a transactional snapshot: unaccepted rows, retention/deletions and expired cursors can change or prevent recovery. Do not change conversation order or window settings when restoring the same job.

The CI API-contract E2E uses a deterministic HTTP fixture and real engine jobs; it does not certify a live workspace or token. For deployed Slack, validate your scopes, membership, retention and method limits separately. See the official [history API](https://docs.slack.dev/reference/methods/conversations.history/) and [rate limits](https://docs.slack.dev/apis/web-api/rate-limits/).

### Example

```hocon
env { parallelism = 1, job.mode = "BATCH" }
source {
  Slack {
    token = ${SLACK_OAUTH_TOKEN}
    channel_ids = ["C0123456789", "C9876543210"]
    oldest = "1700000000.000001"
    latest = "1700086400.000001"
    page_size = 15
  }
}
sink { Console {} }
```

## Changelog

<ChangeLog />
