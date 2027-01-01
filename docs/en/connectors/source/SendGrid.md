import ChangeLog from '../changelog/connector-sendgrid.md';

# SendGrid

> SendGrid source connector

## Description

Reads one suppression list of a Twilio SendGrid account through the v3 API:
`blocks`, `bounces` or `spam_reports`. One bounded batch read over an inclusive time window per
run; there is no schema inference - each resource emits a fixed column layout. Version 1 reads
suppression lists only: `invalid_asms`, global and group `unsubscribes`, the Email Activity feed,
the `on-behalf-of` header and the `email` filter parameter are not supported.

The connector targets `https://api.sendgrid.com` by default and the `base_url` must be a strict
https origin; set it to `https://api.eu.sendgrid.com` for EU regional subusers. A plaintext
endpoint is only reachable through the test-scoped `allow_insecure_url` switch.

## Key Features

- [x] Batch
- [ ] Stream
- [ ] Exactly-once
- [ ] Column projection
- [ ] Parallelism

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| api_key | String | Yes | - | SendGrid API key, sent as the HTTP `Authorization: Bearer` token (never in the URL). Treat it as secret material; see [Credential safety](#credential-safety). |
| resource | String | Yes | - | Which suppression list to read: `blocks`, `bounces` or `spam_reports`. One resource per source instance; declare a second SendGrid source block to read several lists in one job. |
| start_date | String | Yes | - | Inclusive lower bound, ISO 8601 in UTC: `yyyy-MM-dd` or `yyyy-MM-ddTHH:mm:ssZ` (an explicit offset such as `+08:00` is accepted; a time **without** an offset is rejected). |
| end_date | String | No | reader's start time | Inclusive upper bound, same format. When omitted, the reader's initialization time in UTC is used, computed once, so the window is fixed for the whole run. |
| page_size | Int | No | `500` | `limit` list parameter, clamped to 1..500 (the API maximum for these endpoints). A page shorter than `page_size` ends the read. |
| max_records | Int | No | unlimited | Fail, never truncate, once more records than this bound were read across all pages. |
| request_timeout_ms | Int | No | `10000` | One deadline for the whole request exchange - connect, headers and body - 100 to 120000 ms; a drip-feed body fails at the deadline even when each single read stays under the socket timeout. |
| retry_attempts | Int | No | `3` | Additional attempts per request for 429, 5xx or transport failure, 0 to 10. `Retry-After` is honored and capped at 60 s; the wait is interruptible. |
| base_url | String | No | `https://api.sendgrid.com` | HTTPS API origin without a path, query, fragment or userinfo; override with `https://api.eu.sendgrid.com` for EU regional subusers. |
| allow_insecure_url | Boolean | No | `false` | Test-only switch to permit a non-https `base_url` (a mock origin); off by default so the api_key is never sent in plaintext. |

### Time window semantics

`start_date` and `end_date` map to the server-side `start_time` / `end_time` query parameters,
which the v3 API documents as unix timestamps in seconds filtering each record's `created`
timestamp, inclusive on both bounds. Filtering therefore happens server-side and the connector
does not re-filter rows. Consecutive runs should advance the next `start_date` past the previous
`end_date` if overlap is unwanted; both bounds are inclusive, so identical values include the same
records twice.

The `created` column is emitted as the raw unix-seconds value the API returned, as a BIGINT,
without any timezone reinterpretation.

### Pagination and restart

These endpoints paginate with `limit` plus `offset` and answer with a top-level JSON array - there
is no cursor and no documented ordering. The reader walks `offset += page_size` until a page
returns fewer rows than `page_size`, which ends the read. Because this is offset pagination over a
mutable list, rows inserted or removed mid-walk can shift a page boundary and cause a skip or a
duplicate; suppression lists change slowly, duplicates are covered by the at-least-once semantics
below. Re-running a narrower window is the best-effort recovery for a skip: because the list can
change between runs, a row removed in the meantime is no longer readable at any offset. Omitting
`end_date` fixes the window end only once (`start` of the read); re-runs then each get a new
implicit end, so fixed reproducible windows require an explicit `end_date`. The connector never
relies on ordering for correctness.

A `429` or `5xx` page is retried honoring `Retry-After` (capped at 60 s) up to `retry_attempts`
per request; a request that is still incomplete when the `request_timeout_ms` deadline passes
fails there and then, wherever in connect, headers or body it happens to be. Failure messages
report the HTTP status plus a bounded provider error summary (the error count and, when present,
the first field name reduced to at most 32 characters of `[A-Za-z0-9_.-]`, with anything longer
or outside that alphabet folded into a fixed `unexpected-field` marker) — provider response text
is never copied into job diagnostics; any other 4xx fails immediately; retry exhaustion fails the
window with the page index, attempt count and last status - a window is never silently skipped
or truncated.

The read is bounded, single split and persists no source state: a restarted run re-reads the whole
window from offset 0 (at-least-once; rows already emitted before a failure can be re-emitted -
deduplicate or upsert on `email` plus `created`, since one address can appear in a list only once).

## Output columns

`resource = "blocks"` and `resource = "bounces"` (fixed, 4 columns):

| Column | Type | Notes |
| --- | --- | --- |
| created | BIGINT | Unix-time seconds, as reported by the API |
| email | STRING | The suppressed address; PII; downstream dedup key with `created` |
| reason | STRING | SMTP-level explanation |
| status | STRING | Enhanced SMTP status |

`resource = "spam_reports"` (fixed, 3 columns): `created` (BIGINT), `email` (STRING, PII),
`ip` (STRING, the sending IP the complaint was recorded for).

## Task Example

The example reads the key from the environment, so the real credential never lands in the job file:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  SendGrid {
    api_key = "${env:SENDGRID_API_KEY}"
    resource = "bounces"
    start_date = "2024-01-01T00:00:00Z"
    end_date = "2024-02-01T00:00:00Z"
    page_size = 500
  }
}

sink {
  Console {}
}
```

## Credential safety

- `api_key` is **not** part of SeaTunnel's built-in config-shading sensitive keywords (password, username, auth, token, access_key, secret_key). If you rely on config shading to protect your job files, add `api_key` to your shade configuration's sensitive keyword list explicitly.
- Prefer runtime substitution from the environment (`${env:SENDGRID_API_KEY}`) over hardcoded keys in shared job files.
- The connector sends the key only in the `Authorization: Bearer` header. It never appears in request URLs, and provider response text is never copied into job diagnostics.

## Changelog

<ChangeLog />
