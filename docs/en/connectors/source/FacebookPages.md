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

import ChangeLog from '../changelog/connector-http-facebookpages.md';

# FacebookPages

## Description

Reads eight Page content/insight families from fixed `https://graph.facebook.com` using native versioned GET requests. This is separate from advertising account reports. The default version is v26.0; choose a supported vN.0 explicitly when changing versions. See the [Page reference](https://developers.facebook.com/docs/graph-api/reference/page/) and [Graph pagination guide](https://developers.facebook.com/docs/graph-api/results/).

| Resource | Native request | Context |
| --- | --- | --- |
| page | /{page} | Singleton Page |
| post | /{page}/feed | Native Page feed, including visible visitor/tagged posts |
| post_insights | /{post}/insights | Hidden feed-ID discovery |
| page_insights | /{page}/insights | Optional at-most-90-day windows |
| video_insights | /{video}/video_insights | Hidden /{page}/videos discovery |
| reel_insights | /{reel}/video_insights | Hidden /{page}/video_reels discovery |
| comment | /{post}/comments | Hidden feed discovery; filter=stream includes visible replies |
| rating | /{page}/ratings | Native recommendations/reviews; no fabricated key |

Resources must be nonempty and distinct. Three hidden ID-only discovery lists are independent, bounded and never emitted; post_insights/comment share feed discovery. Duplicate parent IDs expand once, while duplicate output records remain data. Independent direct insight endpoints avoid losing additional pages inside a field-expanded insights response. Every selected resource must have permission; missing permissions fail instead of being silently skipped.

## Authentication and permissions

`token_type=page` directly uses the configured Page access token. `user` lazily requests /{page}?fields=access_token and caches the returned Page token only in the reader's memory. No eager authenticated connection check is made. Restoration with a User token exchanges again; generated Page tokens are excluded from checkpoint state. [Meta's access-token guide](https://developers.facebook.com/documentation/facebook-login/guides/access-tokens) describes the distinction; Meta's [official Graph-based Postman collection](https://www.postman.com/meta/messenger-platform-api/collection/iyp204x/messenger-platform-api) documents Bearer-header authentication. This source sends tokens in Authorization headers and never copies returned access_token URL parameters.

App review, Page tasks and token scopes are account requirements. Page/comment reads may need pages_read_engagement/pages_read_user_content and appropriate MODERATE tasks; insights require read_insights and applicable Page/video permissions. Restricted/private data is returned only when Meta permits it. A comment without its required native id fails with a sanitized identity error; an empty native data array is valid. Applications requiring appsecret_proof must meet their native account integration requirements; this source does not generate app-secret proofs or perform OAuth login/refresh-token flows.

## Fields, metrics and dates

Page fields default to id/name; post fields default to id/message/created_time/updated_time. Select other supported simple native field names in page_fields/post_fields; id is always included. These conservative defaults do not request every Page field or prove permission to read all fields. Full returned objects, precise JSON numbers, nulls, unknown fields and original timestamp/metric units are preserved without rewriting timestamps or flattening metric values into daily rows.

Each insights metric list is configurable and nonempty. Names must be valid for the chosen Graph version, token and content. Deprecated or unsupported metrics fail the entire request; the source does not silently drop them. page_insights_period optionally forwards a native aggregation period. Each metric/period/window record is retained, including repeated metric identities across different windows.

`start_date` affects **Page Insights only**. Without it, Meta's native default window is requested, which is not a full history backfill. With it, the source traverses contiguous request windows no longer than 90 days, using native since/until Unix timestamps. Optional end_date freezes the explicit upper; when omitted, enumeration freezes UTC now once. Restore retains the original upper. Fields window_start/window_end identify the requested window, not a local filter over each metric's value points. Retention, complete current-day counting and period boundaries remain Meta's native rules. See the [Insights reference](https://developers.facebook.com/docs/graph-api/reference/insights/).

Posts default to the complete native feed regardless of start_date. Explicit post_start_date opts post output into native since/until filtering, with the same optional/frozen upper. This is based on creation time; edits to older posts may require a full refresh. Hidden post discovery for comments/insights remains unfiltered. Date options use strict UTC seconds YYYY-MM-DDTHH:mm:ssZ. An explicit end must exceed every supplied start and requires at least one start. No persistent cross-job incremental watermark or two-day automatic lookback is maintained by this bounded connector.

## Pagination and recovery

Native list/cursor paging.next controls continuation even on empty or short pages. Insights time-style links describe adjacent date windows: they are not followed as additional nodes inside the current window. Explicit Page Insights traversal advances its own at-most-90-day windows; default/lifetime reads keep the native requested window. Cursor-based Insights pages are still traversed. Feed time-based navigation is reconstructed within any configured bounds. Terminal cursors without next are ignored. The source validates HTTPS host/version/path, extracts supported after or since/until navigation and reconstructs the fixed query; it does not follow the returned URL or forward its credentials. Fixed fields/metrics/period/limit cannot change, explicit window navigation cannot expand its bounds, duplicate keys/unsupported controls fail, and repeated navigation hashes detect cycles. Page size is a requested native limit; the independent raw response cap remains enforced. Expired or invalidated native cursors fail restoration rather than silently restarting and duplicating output. Unsupported endpoint-specific pagination variants need interoperability validation.

Complete pages are validated and fingerprinted before publication. The reader releases the checkpoint lock between accepted rows. Parent discoveries commit only at page completion. Independent checkpoint copies include frozen scope, parent IDs, navigation controls/hashes and exact resource/parent/window/page/row position, excluding credentials, raw response URLs, certificates and records. Partial replay accepts object-key reordering but rejects changed prefix/suffix/array order/length before emitting the suffix. Committed transitions do not repeat; terminal restore makes no request. These are checkpoint guarantees, not a transaction across remote Graph data and every sink.

## Output

| Column | Type | Meaning |
| --- | --- | --- |
| resource | STRING | Output family |
| page_id | STRING | Configured Page ID/username |
| parent_id | STRING | Native post/video/reel parent for child reads; otherwise null |
| record_id | STRING | Native text id; null for recommendations/reviews |
| window_start | STRING | Explicit Page Insights window start; otherwise null |
| window_end | STRING | Explicit Page Insights window upper; otherwise null |
| record | STRING | Complete extracted native JSON object |

## Options

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `access_token` | string | Yes | `-` |
| `page_id` | string | Yes | `-` |
| `token_type` | string | No | `page` |
| `api_version` | string | No | `v26.0` |
| `start_date` | string | No | `-` |
| `end_date` | string | No | `-` |
| `post_start_date` | string | No | `-` |
| `page_insights_period` | string | No | `-` |
| `page_fields` | list | No | `id, name` |
| `post_fields` | list | No | `id, message, created_time, updated_time` |
| `page_insights_metrics` | list | No | `page_total_actions, page_post_engagements, page_fan_adds_by_paid_non_paid_unique, page_media_view, page_total_media_view_unique` |
| `post_insights_metrics` | list | No | `post_media_view, post_total_media_view_unique, post_clicks, post_clicks_by_type, post_reactions_by_type_total` |
| `video_insights_metrics` | list | No | `total_video_views, total_video_complete_views, total_video_avg_time_watched, total_video_view_total_time, total_video_reactions_by_type_total` |
| `reel_insights_metrics` | list | No | `blue_reels_play_count, fb_reels_total_plays, fb_reels_replay_count, post_video_avg_time_watched, post_video_view_time, post_video_likes_by_reaction_type, post_video_social_actions` |
| `page_size` | int | No | `100` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_parents` | int | No | `10000` |
| `max_windows` | int | No | `10000` |
| `max_rows_per_response` | int | No | `20000` |
| `resources` | list | No | `All eight output families` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

Page/parent IDs used as path segments allow 1..512 ASCII letters/digits/underscore/dot/hyphen, excluding dot-only path segments. Token values are nonempty printable ASCII, at most 4096 characters. Fields/metric lists contain at most 200 distinct simple names and 8192 joined characters. page_size is 1..100; page/parent/window/raw-node budgets are 1..100000. A required continuation beyond a limit fails before the current page's output rather than truncating.

Wire and decoded bytes are independently limited to 1024..67108864. Connect/request timeouts are 100..300000 ms. Operation timeout includes attempts, waits and validation, is at least request timeout and at most 600000 ms; system resolver behavior remains an external networking constraint. Retry count is 0..8 and maximum accepted wait 250..600000 ms. Eligible HTTP failures, native transient errors and public throttle codes may retry within both budgets. X-Business-Use-Case-Usage regain estimates are **minutes**; the largest estimate is converted without shortening an over-budget wait. Permanent authentication/permission/metric errors fail without blind replay or provider-body logging. See [Meta rate limits](https://developers.facebook.com/docs/graph-api/overview/rate-limiting/).

Optional tls_trust_certificate provides one source-local inline PEM or Base64 DER X.509 trust anchor, at most 16384 characters, retaining hostname verification. UTF-8, JSON media/duplicate keys/nesting, gzip and encoded/decoded size are validated. Cancellation closes the active socket.

## Example

Keep `shade.options = ["access_token"]` in the job environment to mask the access token in parsed configuration logs.

```hocon
env {
  job.mode = "BATCH"
  shade.options = ["access_token"]
}
source {
  FacebookPages {
    access_token = ${FACEBOOK_PAGE_TOKEN}
    page_id = "your-page-id-or-username"
    token_type = "page"
    api_version = "v26.0"
    resources = ["page", "post", "comment", "page_insights"]
    page_fields = ["id", "name", "about"]
    post_fields = ["id", "message", "created_time", "updated_time"]
    page_insights_metrics = ["page_media_view"]
    page_insights_period = "day"
    start_date = "2026-08-01T00:00:00Z"
    end_date = "2026-11-01T00:00:00Z"
  }
}
sink { Console {} }
```

Compilation and runtime E2E are validated only in GitHub CI. Independent TLS fixtures do not establish real-account app review/scopes, metric availability, retention, token interoperability or consistency of mutable live collections.

<ChangeLog />
