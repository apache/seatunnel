import ChangeLog from '../changelog/connector-http-clevertap.md';

# CleverTap

> CleverTap source connector

## Description

Reads the raw records of one event from CleverTap through the [Get Events API](https://developer.clevertap.com/docs/get-events-api). The connector requests a cursor for one event and date range, then follows the cursor page by page until no `next_cursor` is returned. It runs as a bounded batch source, or in streaming mode it polls repeatedly and emits only new records.

For ongoing bulk exports, or for notification events (which this API does not return), use CleverTap's S3 / GCS / warehouse exports together with the matching SeaTunnel source.

## Key Features

- [x] [Batch](../../introduction/concepts/connector-v2-features.md)
- [x] [Stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [Exactly-Once](../../introduction/concepts/connector-v2-features.md)
- [x] [Column Projection](../../introduction/concepts/connector-v2-features.md)
- [ ] [Parallelism](../../introduction/concepts/connector-v2-features.md)
- [ ] [Support User-Defined Split](../../introduction/concepts/connector-v2-features.md)

## Source Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| account_id | String | Yes | - | CleverTap account ID, sent as `X-CleverTap-Account-Id`. |
| passcode | String | Yes | - | CleverTap account passcode, sent as `X-CleverTap-Passcode`. |
| event_name | String | Yes | - | Name of the single event to export, for example `App Launched`. |
| from_date | int | Yes | - | Start date, inclusive, as `YYYYMMDD`. |
| to_date | int | Batch: Yes | - | End date, inclusive, as `YYYYMMDD`. Must not be before `from_date`. Required in batch mode. In streaming mode it defaults to today in `timezone`. |
| schema | Config | Yes | - | Output schema. Fields are read from each returned record by name. |
| region | String | No | - | Data-center region key such as `in1`, `sg1`, `us1`, `aps3` or `mec1`. When unset the default endpoint `https://api.clevertap.com` is used. |
| base_url | String | No | - | Full API base URL. Overrides `region`, for example for a proxy. |
| batch_size | int | No | 500 | Records per page, from 1 to 5000. |
| poll_interval_millis | int | No | 60000 | Streaming mode: time between two polls, in milliseconds. |
| timezone | String | No | UTC | Streaming mode: time zone used to work out today's date when `to_date` is not set. Use the time zone of your CleverTap account. |
| lookback_seconds | int | No | 0 | Streaming mode: also look at records up to this many seconds older than the newest one already read, to pick up late-arriving events. |
| headers | Map | No | - | Additional HTTP headers. The connector sets the CleverTap credential and JSON headers. |
| retry | int | No | 0 | Maximum number of HTTP request attempts after I/O failures. |
| retry_backoff_multiplier_ms | int | No | 100 | Retry backoff multiplier in milliseconds. |
| retry_backoff_max_ms | int | No | 10000 | Maximum retry backoff in milliseconds. |
| connect_timeout_ms | int | No | 12000 | HTTP connection timeout in milliseconds. |
| socket_timeout_ms | int | No | 60000 | HTTP socket timeout in milliseconds. |
| common-options | Config | No | - | Source plugin common parameters. See [Source Common Options](../common-options/source-common-options.md). |

## Record Fields

Each CleverTap record is passed to the schema as JSON, so the schema can name any of its fields, for example `ts` (a 14-digit `yyyyMMddHHmmss` number in the account time zone), `profile` (with `objectId`, `email`, `platform`, `profileData`, ...), `event_props` and `session_props`.

## Streaming Mode

Set `job.mode = "STREAMING"` to read continuously. The Get Events API only accepts whole days, so each poll reads every day from the newest record already emitted up to today, and the connector skips the records it has already sent. Only new records are emitted.

- Progress (the newest `ts` and a fingerprint of each record in the recent window) is stored in checkpoints, so a restart does not send records again.
- Records of the same second are told apart by their content. Two completely identical records in the same second are treated as one.
- Each poll still downloads the whole current day for the event, so the cost grows through the day. Choose a `poll_interval_millis` that fits your event volume; CleverTap allows at most 3 concurrent Get Events requests per account.
- Events can arrive late. Set `lookback_seconds` to pick up records slightly older than the newest one. Records older than that window that arrive late are not read.
- Every record needs a `ts` field, which the API returns. `ts` is in the account time zone, so set `timezone` to match it.

## Usage Notes

- One job exports one event. Create one source per event name.
- A cursor expires 4 hours after creation or after 1 hour without use. A failed job starts again from a new cursor.
- CleverTap allows at most 3 concurrent Get Events requests per account.
- While CleverTap is still preparing a page it answers "request still in progress". The connector waits 2 seconds and retries up to 30 times.
- Notification events (Notification Sent, Bounce, Control Group, Rendered, System Control Group) are not available through this API.
- Keep `account_id` and `passcode` outside shared configuration files by using SeaTunnel variable substitution or the secret mechanism of the deployment platform.

## Task Example (batch)

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  CleverTap {
    region = "in1"
    account_id = "${CLEVERTAP_ACCOUNT_ID}"
    passcode = "${CLEVERTAP_PASSCODE}"
    event_name = "App Launched"
    from_date = 20240101
    to_date = 20240131
    batch_size = 1000
    schema = {
      fields {
        ts = bigint
        profile = {
          objectId = string
          email = string
          platform = string
        }
        event_props = string
      }
    }
  }
}

sink {
  Console {
  }
}
```

## Task Example (streaming)

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}

source {
  CleverTap {
    region = "in1"
    account_id = "${CLEVERTAP_ACCOUNT_ID}"
    passcode = "${CLEVERTAP_PASSCODE}"
    event_name = "App Launched"
    from_date = 20240101
    timezone = "Asia/Kolkata"
    poll_interval_millis = 300000
    lookback_seconds = 600
    schema = {
      fields {
        ts = bigint
        profile = {
          objectId = string
          email = string
        }
        event_props = string
      }
    }
  }
}

sink {
  Console {
  }
}
```

<ChangeLog />
