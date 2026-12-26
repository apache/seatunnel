import ChangeLog from '../changelog/connector-google-drive.md';

# GoogleDrive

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

## Description

Read-only batch source that scans one Google Drive folder in My Drive and all of its descendants.
It emits one row per visible file. In metadata mode it produces a file inventory without downloading
content; with `include_content = true` it downloads each file or exports Google Docs, Sheets and
Slides as PDF. Folders are used only for traversal and never emitted.

The connector uses one split and one reader owns traversal, downloads and retries, so source
parallelism is effectively 1.

## Supported Engines

SeaTunnel Zeta, Flink and Spark.

## Key Features

- Batch only; bounded job.
- One root folder and its descendants, with visited-folder tracking to avoid cycles.
- My Drive with a service account only. Shared Drives, user OAuth and shortcuts are not supported;
  shortcuts are skipped.
- Metadata mode issues no download or export requests.
- Content mode buffers one file at a time and fails fast for oversized, unsupported or inaccessible
  files, so the job never silently publishes a partial document.
- Bounded listing pages, bounded response bodies and bounded retries with interruptible backoff.

## Output Schema

| Field | SeaTunnel type | Meaning |
| :--- | :--- | :--- |
| `file_id` | STRING | Drive file ID; stable key because names can repeat and files can move. Also declared as the table primary key. |
| `parent_id` | STRING | ID of the folder that contained the file during traversal. |
| `name` | STRING | Original file name. |
| `mime_type` | STRING | Original Drive MIME type. |
| `modified_time` | STRING | Drive timestamp in RFC 3339 format. |
| `size_bytes` | BIGINT | Size reported by Drive, nullable (for example Google Docs/Sheets/Slides have no blob size). |
| `content_mime_type` | STRING | MIME type of the returned bytes; null in metadata mode, original MIME type for downloads and `application/pdf` for exports. |
| `content` | BYTES | Complete downloaded or exported file; null in metadata mode. |

Folders and shortcuts do not produce rows. Google Docs (`application/vnd.google-apps.document`),
Sheets (`application/vnd.google-apps.spreadsheet`) and Slides
(`application/vnd.google-apps.presentation`) are exported as PDF. Other Google Workspace MIME types
cannot be downloaded and fail the read in content mode.

## Source Options

| Name | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `folder_id` | string | yes | - | My Drive folder ID shared with the service account. |
| `include_content` | boolean | no | `false` | When false, only metadata is emitted and no download requests are made. When true, complete file bytes are included. |
| `max_file_size_bytes` | int | no | `10000000` | Maximum bytes buffered per downloaded or exported file, 1 to 20000000. The reader checks the reported blob size before downloading and enforces the limit while reading. |
| `page_size` | int | no | `100` | Items requested per `files.list` page, 1 to 1000. |
| `api_endpoint` | string | no | `https://www.googleapis.com` | Drive API origin. Only override it for an isolated mock fixture. The access token is sent to the configured origin. |

## Authentication

The connector loads Application Default Credentials on the worker through
`GoogleCredentials.getApplicationDefault()`, requires them to resolve to a service account, and
requests the `https://www.googleapis.com/auth/drive.readonly` scope. Set
`GOOGLE_APPLICATION_CREDENTIALS` to a service-account JSON key file or provide the ADC well-known
file on every worker. Share the target My Drive folder with the service-account email.

For the production endpoint, the service-account `token_uri` must be Google's OAuth token endpoint.
With a mock `api_endpoint`, `token_uri` must share the same origin so real credentials cannot be sent
to a test host. Credentials, access tokens and underlying authentication exceptions are never
written to split state, logs or connector exceptions.

## Scan, Content and Limits

1. The reader validates that `folder_id` exists, is not trashed, is a folder and is not in a Shared
   Drive. `NotFound` and permission errors fail the job.
2. Each folder is listed with `files.list` using
   `'<folder_id>' in parents and trashed = false`. `nextPageToken` is followed even for empty pages;
   a folder finishes when the token is absent.
3. Subfolders are queued breadth-first and tracked by visited ID. Shortcuts are skipped.
4. A response with `incompleteSearch = true`, a repeated page token within a folder, an invalid page
   token or more than 10,000 listing pages across the whole scan fails the job.
5. With `include_content = false`, `content_mime_type` and `content` are always null.
6. With `include_content = true`, `capabilities.canDownload` must be true. Ordinary files are
   downloaded with `files.get?alt=media`; Docs/Sheets/Slides are exported with `files.export` as
   PDF. Known `size_bytes` above `max_file_size_bytes` fails before any download request. Every
   stream is counted while reading, exports are also bounded by Drive's 10 MB export limit, and
   partial bytes are discarded before a retry. Oversized, unsupported or inaccessible files fail
   the read.

Each file must fit in a single BYTES field. The 20,000,000-byte ceiling leaves room for
serialization and queued rows. Use a smaller limit on workers with little free heap. For
responses with a known length the reader fills the final array directly. For responses without
a length, the reader keeps up to 64 KiB in memory and stages any remaining bytes in a file
under `java.io.tmpdir` until it knows the exact size. The file is deleted on close, including
on failures. Use a private, writable temporary directory with space for one response per reader.

## Retries and Recovery

The same listing page or file is retried up to three times for transport failures/timeouts, HTTP
429, rate-limit 403 responses (`rateLimitExceeded`, `userRateLimitExceeded`,
`sharingRateLimitExceeded`, `dailyLimitExceeded`, `quotaExceeded` and equivalent error details) and
5xx responses. Backoff is exponential with jitter and interruptible. A valid `Retry-After` is honored
up to 60 seconds; a larger or invalid value fails the job. Permission errors, rejected page tokens
and exhausted retries fail the job.

A failed scan restarts from the root. v1 stores no scan checkpoint, so previously emitted rows may
replay and a sink should upsert by `file_id`. A scan observes files as it reads them and emits no
deletion events. For an exact replacement inventory, publish to a staged table only after a
successful run.

Incremental synchronization using Drive change tokens is planned for a follow-up; v1 is a bounded
batch scan only.

## Examples

### Metadata inventory

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  GoogleDrive {
    folder_id = "1AbCdEfGhIjKlMnOpQrStUvWxYz"
    include_content = false
  }
}

sink {
  Console {}
}
```

### Download PDFs and export Google Docs as PDF

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  GoogleDrive {
    folder_id = "1AbCdEfGhIjKlMnOpQrStUvWxYz"
    include_content = true
    max_file_size_bytes = 10000000
    page_size = 100
  }
}

sink {
  Console {}
}
```

For an isolated mock fixture, also set `api_endpoint = "http://fixture-host:8080"` and use mock
service-account credentials whose `token_uri` shares that origin. Never use mock credentials or a
mock endpoint in production.

## Changelog

<ChangeLog />
