import ChangeLog from '../changelog/connector-youtube.md';

# YouTube

> YouTube Data source connector

## Description

Reads public list data of YouTube through the YouTube Data API v3 using a plain Google API key
(no OAuth): a channel's `activities` inside an inclusive time window, or one playlist's current
`playlist_items`. One bounded batch read per run; there is no schema inference - each resource
emits a fixed column layout. Version 1 covers these two public list reads only: `search.list`
(100 quota units per call, nondeterministic result sets), `videos.list` / `channels.list`
(ID-batch reads), OAuth (`mine=true`, private playlists), `onBehalfOfContentOwner`, comment
threads and the Analytics/Reporting APIs are not supported.

The connector targets `https://youtube.googleapis.com` by default; `base_url` exists for tests.

## Key Features

- [x] Batch
- [ ] Stream
- [ ] Exactly-once
- [ ] Column projection
- [ ] Parallelism

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| api_key | String | Yes | - | Google API key, sent as the `X-Goog-Api-Key` request header. Channel-filtered activities and public/unlisted playlist items do not require OAuth. Treat it as secret material; see [Credential safety](#credential-safety). |
| resource | String | Yes | - | Which list to read: `activities` or `playlist_items`. One resource per source instance. |
| channel_id | String | for `activities` | - | The channel whose activity events are read. **Rejected** for `playlist_items`. |
| playlist_id | String | for `playlist_items` | - | The playlist whose items are enumerated. Public or unlisted only. **Rejected** for `activities`. |
| start_date | String | for `activities` | - | Inclusive lower bound, ISO 8601 in UTC: `yyyy-MM-dd` or `yyyy-MM-ddTHH:mm:ssZ`. Mapped to `publishedAfter`. **Rejected** for `playlist_items` (that endpoint has no server-side time filter). |
| end_date | String | No | reader's start time | Inclusive upper bound in the same format, mapped to `publishedBefore`. When omitted, the reader's initialization time in UTC is used, computed once per run. **Rejected** for `playlist_items`. |
| page_size | Int | No | `50` | `maxResults`, clamped to 1..50 (the API maximum). Both endpoints cost 1 quota unit per call. |
| max_records | Int | No | unlimited | Fail, never truncate, once more records than this bound were read across all pages. |
| request_timeout_ms | Int | No | `10000` | One deadline for the whole request exchange - connect, headers and body - 100 to 120000 ms; a drip-feed body fails at the deadline even when each single read stays under the socket timeout. |
| retry_attempts | Int | No | `3` | Additional attempts per request for 429, 5xx or transport failure, 0 to 10. `Retry-After` is honored and capped at 60 s; the wait is interruptible. |
| base_url | String | No | `https://youtube.googleapis.com` | HTTPS API origin without a path, query, fragment or userinfo. |
| allow_insecure_url | Boolean | No | `false` | Test-only switch to permit a non-https `base_url` (a mock origin); off by default so the api_key is never sent in plaintext. |

### Window semantics (activities only)

`start_date` / `end_date` map 1:1 to the documented `publishedAfter` / `publishedBefore` query
parameters, which filter each activity's `snippet.publishedAt` server-side. Both bounds are
inclusive, so consecutive runs should advance the next `start_date` past the previous `end_date`
when overlap is unwanted. `playlist_items` has no server-side time filter, so both date options
are rejected for it: the read enumerates the playlist's current content.

Timestamps are emitted as delivered by the API, in ISO 8601 text (for example
`2024-01-01T00:00:00Z`), without parsing or timezone conversion: cast in a `Sql` transform if
engine timestamps are needed.

### Pagination and restart

Both endpoints paginate with `maxResults` plus the server-issued `pageToken`; a response whose
`nextPageToken` is absent ends the listing. The token is transport data: the reader only echoes
back a token the same run received, never constructs one, and a repeated token fails the read
instead of looping. A `429` or `5xx` page is retried honoring `Retry-After` (capped at 60 s); a
`403` - what YouTube answers quota and permission errors with - fails immediately, and a request
still incomplete when the `request_timeout_ms` deadline passes fails there and then, wherever in
connect, headers or body it happens to be. Failure messages report the HTTP status plus a bounded
identifier derived from `error.code` / `error.status` - the status at most 32 characters of
`[A-Za-z0-9_.-]`, anything longer or outside that alphabet is folded into a fixed
`unexpected-field` marker - so the API's `error.message` never reaches job diagnostics. The read is bounded, single split and
persists no source state: a restarted run re-reads the whole listing from the first page
(at-least-once; deduplicate on each resource's stable `id`).

## Output columns

`resource = "activities"` (fixed, 12 columns):

| Column | Type | Notes |
| --- | --- | --- |
| id | STRING | Unique activity id; downstream dedup key |
| published_at | STRING | ISO 8601 text, as delivered |
| channel_id | STRING | |
| channel_title | STRING | |
| type | STRING | `upload`, `subscription` or `playlistItem` |
| title | STRING | |
| description | STRING | |
| upload_video_id | STRING | Only for `type = upload`, else null |
| playlist_item_playlist_id | STRING | Only for `type = playlistItem`, else null |
| playlist_item_playlist_item_id | STRING | Only for `type = playlistItem`, else null |
| playlist_item_video_id | STRING | Only for `type = playlistItem`, else null |
| subscription_resource_channel_id | STRING | Only for `type = subscription`, else null |

The `contentDetails` polymorphism is flattened into these nullable columns: exactly the branch
matching `type` is filled.

`resource = "playlist_items"` (fixed, 13 columns): `id`, `playlist_id`, `position` (INT,
zero-based), `published_at` (added-to-playlist time, ISO 8601 text), `video_id`, `title`,
`description`, `channel_id`, `channel_title`, `video_owner_channel_id` (null for private or
deleted videos), `video_owner_channel_title` (null likewise), `video_published_at` (null
likewise), `privacy_status`. For inaccessible videos the API returns the placeholder titles
`"Private video"` / `"Deleted video"` and omits the owner/publish fields.

## Task Example

The example reads the key from the environment, so the real credential never lands in the job file:

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  YouTube {
    api_key = "${env:YOUTUBE_API_KEY}"
    resource = "activities"
    channel_id = "UCxxxxxxxxxxxxxxxxxxxxxx"
    start_date = "2024-01-01T00:00:00Z"
    end_date = "2024-02-01T00:00:00Z"
    page_size = 50
  }
}

sink {
  Console {}
}
```

## Credential safety

- `api_key` is **not** part of SeaTunnel's built-in config-shading sensitive keywords (password, username, auth, token, access_key, secret_key). If you rely on config shading to protect your job files, add `api_key` to your shade configuration's sensitive keyword list explicitly.
- Prefer runtime substitution from the environment (`${env:YOUTUBE_API_KEY}`) over hardcoded keys in shared job files.
- The connector sends the key only in the `X-Goog-Api-Key` header. It never appears in request URLs, and provider response text is never copied into job diagnostics.

## Changelog

<ChangeLog />
