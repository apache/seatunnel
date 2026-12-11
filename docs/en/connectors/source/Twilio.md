import ChangeLog from '../changelog/connector-twilio.md';

# Twilio

> Twilio source connector

## Description

Reads one list resource of a Twilio account through the classic Twilio REST API
(`2010-04-01`): `messages` or `calls`. One bounded batch read over an inclusive time window per
run; there is no schema inference - each resource emits a fixed column layout. Version 1 reads
list resources only: sending, recordings, usage records, media download, `To`/`From`/`Status`
filters, subaccount reads, API keys and OAuth are not supported.

The connector targets `https://api.twilio.com` by default; `base_url` exists for regional
deployments and for tests.

## Key Features

- [x] Batch
- [ ] Stream
- [ ] Exactly-once
- [ ] Column projection
- [ ] Parallelism

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| account_sid | String | Yes | - | Twilio Account SID, 34 characters starting with `AC` followed by 32 hex digits. Used as the HTTP Basic user name. |
| auth_token | String | Yes | - | Twilio auth token, the HTTP Basic password. Treat it as secret material; see [Credential safety](#credential-safety). |
| resource | String | Yes | - | Which list resource to read: `messages` or `calls`. One resource per source instance; declare a second Twilio source block to read both in one job. |
| start_date | String | Yes | - | Inclusive lower bound, ISO 8601 in UTC: `yyyy-MM-dd` or `yyyy-MM-ddTHH:mm:ssZ` (an explicit offset such as `+08:00` is accepted; a time **without** an offset is rejected). |
| end_date | String | No | reader's start time | Inclusive upper bound, same format. When omitted, the reader's initialization time in UTC is used, computed once, so the window is fixed for the whole run. |
| page_size | Int | No | `1000` | `PageSize` list parameter, 1 to 1000 (the API maximum; the API default is 50). |
| max_records | Int | No | unlimited | Fail, never truncate, once more records than this bound were read across all pages. |
| request_timeout_ms | Int | No | `10000` | One deadline for the whole request exchange - connect, headers and body - 100 to 120000 ms; a drip-feed body fails at the deadline even when each single read stays under the socket timeout. |
| retry_attempts | Int | No | `3` | Additional attempts per request for 429, 5xx or transport failure, 0 to 10. `Retry-After` is honored and capped at 60 s; the wait is interruptible. |
| base_url | String | No | `https://api.twilio.com` | HTTPS API origin without a path, query, fragment or userinfo; override for regional deployments. |
| allow_insecure_url | Boolean | No | `false` | Test-only switch to permit a non-https `base_url` (a mock origin); off by default so the account credentials are never sent in plaintext. |

### Time window semantics

The window is mapped per resource: `start_date`/`end_date` become `DateSent>=` / `DateSent<=`
for `messages` and `StartTime>=` / `StartTime<=` for `calls`. Both bounds are inclusive. There is
no `DateCreated` filter in the API, so the window filters on the sent time of a message and the
start time of a call:

- `messages` are filtered on `DateSent`. A message that has no `date_sent` yet (still `queued`,
  `sending` or `accepted`) does not match any window; end the window before "now" to keep a
  bounded backlog, and re-run the job later to pick up late-sent messages.
- `calls` are filtered on `StartTime`. A call that has not been dialed yet has an empty start
  time and does not match.
- Consecutive runs should advance the next `start_date` past the previous `end_date` if overlap
  is unwanted; both bounds are inclusive, so identical values include the same records twice.

Timestamps are emitted as delivered by the API, in RFC 2822 / GMT text (for example
`Fri, 24 May 2019 17:44:50 +0000`), without parsing or timezone conversion: cast in a `Sql`
transform if engine timestamps are needed.

### Pagination and restart

Pages are followed through the server-provided `next_page_uri`, which the connector treats as
transport data: it must be a relative URI of the same account's same list (an absolute URL, a
foreign account or resource, or a fragment is rejected before any request), and a repeated cursor
fails the read instead of looping. A `429` or `5xx` page is retried honoring `Retry-After`
(capped at 60 s); any other 4xx fails immediately; retry exhaustion fails the window with the
page index, attempt count and last status - a window is never silently skipped or truncated.

The read is bounded, single split and persists no source state: a restarted run re-reads the
whole window from the first page (at-least-once; rows already emitted before a failure can be
re-emitted - deduplicate or upsert on `sid`, which is unique per resource). Message lists are
sorted newest first, but the connector relies on no ordering for correctness.

## Output columns

`resource = "messages"` (fixed, 20 columns):

| Column | Type | Notes |
| --- | --- | --- |
| sid | STRING | Unique message id; downstream dedup key |
| account_sid | STRING | |
| messaging_service_sid | STRING | |
| date_created | STRING | RFC 2822 / GMT text |
| date_sent | STRING | Null while the message is not sent yet |
| date_updated | STRING | RFC 2822 / GMT text |
| from | STRING | Sender; PII |
| to | STRING | Recipient; PII |
| body | STRING | Message text; PII |
| num_segments | INT | Parsed from the API's string |
| num_media | INT | Parsed from the API's string |
| direction | STRING | |
| status | STRING | |
| error_code | INT | Null when no error |
| error_message | STRING | |
| price | STRING | Decimal text, not parsed |
| price_unit | STRING | |
| api_version | STRING | |
| subresource_uris | STRING | Raw JSON text |
| uri | STRING | |

`resource = "calls"` (fixed, 26 columns): `sid`, `account_sid`, `parent_call_sid`,
`phone_number_sid`, `date_created`, `date_updated`, `start_time`, `end_time`, `duration` (INT,
null for `busy` / `failed` / `no-answer` / ongoing), `from`, `to` (PII), `from_formatted`,
`to_formatted`, `direction`, `status`, `answered_by`, `forwarded_from`, `caller_name`,
`trunk_sid`, `stir_verstat`, `queue_time` (INT, milliseconds), `price`, `price_unit`,
`api_version`, `subresource_uris`, `uri`. The API answers `subresource_uris` as a JSON map; the
row keeps it verbatim as JSON text. The same RFC 2822 / GMT text rule applies to
`date_created`, `date_updated`, `start_time` and `end_time`; the start/end window itself is sent
with the resource's server-side comparison parameter (`DateSent` for messages, `StartTime` for
calls) against the same RFC 2822 GMT, second-granular timestamps. `from` and `to` are SQL keywords
in some dialects - quote them downstream.

## Task Example

The example reads the token from the environment, so the real credential never lands in the job
file:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Twilio {
    account_sid = "AC00000000000000000000000000000000"
    auth_token = "${env:TWILIO_AUTH_TOKEN}"
    resource = "messages"
    start_date = "2024-01-01T00:00:00Z"
    end_date = "2024-02-01T00:00:00Z"
    page_size = 1000
  }
}

sink {
  Console {}
}
```

## Credential safety

- Prefer runtime substitution from the environment (`${env:TWILIO_AUTH_TOKEN}`) over hardcoded tokens in shared job files. `${...}` is the supported variable form; a quoted non-resolving placeholder would be sent verbatim as the Basic password.
- The built-in config-shading sensitive keywords (`auth`, `token`, ...) already match this option's name, so shaded-config masking covers `auth_token` without extra setup.
- The connector sends the credentials only in the `Authorization: Basic` header. They never appear in request URLs, and provider response text is never copied into job diagnostics.

## Changelog

<ChangeLog />
