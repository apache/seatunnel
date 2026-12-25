import ChangeLog from '../changelog/connector-salesforce.md';

# Salesforce

> Salesforce source connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key Features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [x] [stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [column projection](../../introduction/concepts/connector-v2-features.md)
- [ ] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table read](../../introduction/concepts/connector-v2-features.md)

## Description

Reads data from Salesforce objects using the Salesforce Bulk API 2.0. Supports
single-object and multi-object (tables_configs) batch ingestion.

Authentication uses the OAuth 2.0 Username-Password flow.

## Supported DataSource Info

| Datasource | Supported Versions |
|------------|-------------------|
| Salesforce | REST API v50.0+   |

## Source Options

| Name               | Type    | Required | Default | Description                                                                                   |
|--------------------|---------|----------|---------|-----------------------------------------------------------------------------------------------|
| client_id          | String  | Yes      | -       | Salesforce Connected App client ID (consumer key).                                            |
| client_secret      | String  | Yes      | -       | Salesforce Connected App client secret.                                                       |
| username           | String  | Yes      | -       | Salesforce username.                                                                          |
| password           | String  | Yes      | -       | Salesforce password.                                                                          |
| security_token     | String  | No       | ""      | Salesforce security token appended to the password. Leave empty if your org IP is trusted.   |
| instance_url       | String  | Yes      | -       | Salesforce instance URL, e.g. `https://yourorg.salesforce.com`.                               |
| api_version        | String  | No       | v59.0   | Salesforce REST API version.                                                                  |
| object_name        | String  | No*      | -       | Salesforce object for single-object mode, e.g. `Account`. Exclusive with `tables_configs`.   |
| tables_configs     | List    | No*      | -       | Multi-object configuration list. Each entry requires `table_path`. Exclusive with `object_name`. |
| filter             | String  | No       | -       | SOQL WHERE clause appended to the auto-built `SELECT FIELDS(ALL) FROM <object>` query.       |
| request_timeout_ms | Integer | No       | 60000   | HTTP request timeout in milliseconds.                                                         |
| poll_interval_ms   | Long    | No       | 5000    | Interval between Bulk API job status polls (ms).                                              |
| job_completion_timeout_ms | Long | No   | 3600000 | Maximum time (ms) to wait for a Bulk API job to reach a terminal state. Default 60 minutes. |

\* In batch mode, exactly one of `object_name` or `tables_configs` must be provided.

In batch mode, the connector issues `SELECT FIELDS(ALL) FROM <object> [WHERE <filter>]`
so the emitted rows stay positionally aligned with the schema produced from
`/describe`. Custom projection-style queries are intentionally out of scope for
this first version.

### tables_configs entry options

| Name        | Type   | Required | Description                                                       |
|-------------|--------|----------|-------------------------------------------------------------------|
| table_path  | String | Yes      | Format: `database.ObjectName`, e.g. `salesforce.Account`.        |
| filter      | String | No       | SOQL WHERE clause for this object.                                |

## Example

### Single-object

```hocon
source {
  Salesforce {
    client_id     = "your_client_id"
    client_secret = "your_client_secret"
    username      = "user@company.com"
    password      = "yourpassword"
    instance_url  = "https://yourorg.salesforce.com"

    object_name = "Account"
    filter      = "AnnualRevenue > 1000000"
  }
}
```

### Multi-object

```hocon
source {
  Salesforce {
    client_id     = "your_client_id"
    client_secret = "your_client_secret"
    username      = "user@company.com"
    password      = "yourpassword"
    instance_url  = "https://yourorg.salesforce.com"

    tables_configs = [
      {
        table_path = "salesforce.Account"
        filter     = "AnnualRevenue > 1000000"
      },
      {
        table_path = "salesforce.Contact"
        filter     = "IsDeleted = false"
      },
      {
        table_path = "salesforce.Opportunity"
      }
    ]
  }
}
```

## Change Data Capture (CDC)

Set `cdc = true` to subscribe to one Change Data Capture channel through Salesforce
Streaming API CometD/Bayeux long polling. The default remains Bulk API batch mode,
with unchanged batch configuration, schema and output. CDC does not take an initial
snapshot or periodically query objects.

Enable CDC for the required objects in Salesforce and grant the authenticated user
access to the channel and objects. Authentication reuses the Connected App and
username/password flow. Use HTTPS in production. The default API version is `v59.0`.

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| cdc | Boolean | false | Enable CDC event envelopes. |
| cdc_channel | String | - | Required in CDC mode: one `/data/AccountChangeEvent`, `/data/ChangeEvents`, or custom `/data/…__chn` channel. No wildcards. |
| cdc_replay_id | Long | -2 | Initial position: `-2` for all retained events, or a nonnegative ID to read after that event. Checkpoint state takes precedence. |
| cdc_max_retries | Integer | 5 | Consecutive transient reconnect retry budget, 0–100. Permanent subscription failures fail immediately. |
| cdc_retry_interval_ms | Long | 1000 | Minimum delay between long polls and retries, 1–60000 ms. Server advice can increase it up to 60000 ms. |
| request_timeout_ms | Integer | 60000 | Connection, response and connection-acquisition timeout. CDC requires at least 1000 ms. |

Use a streaming job with source parallelism 1. CDC does not accept `object_name`,
`tables_configs`, `filter`, or a user-defined `schema`. Batch options
`poll_interval_ms` and `job_completion_timeout_ms` do not control CDC. An aggregate
or custom channel can carry multiple objects, but the output is one event table.
CDC does not support column projection.

### Event format

Each event becomes one SeaTunnel **INSERT** row, even for Salesforce deletes.
Inspect `change_type` to determine the object operation. Events follow channel
delivery order; one event can describe multiple record IDs.

| Column | SeaTunnel type | Meaning |
|--------|----------------|---------|
| channel | STRING | Subscribed channel. |
| replay_id | BIGINT | Salesforce's opaque replay ID; the connector never increments it. |
| change_type | STRING | `CREATE`, `UPDATE`, `DELETE`, or `UNDELETE`. |
| entity_name | STRING | Salesforce object API name. |
| record_ids | STRING | JSON array of all affected record IDs. |
| change_header | STRING | Complete `ChangeEventHeader` JSON, including transaction/commit metadata and `changedFields` when supplied. |
| payload | STRING | Complete payload JSON, including `ChangeEventHeader`. |

JSON preserves field presence and value types, including large integers and decimal
precision. `{"Phone":null}` explicitly clears Phone; `{}` omits Phone. Missing fields
are not filled with null, and current object values are not queried to reconstruct
rows. CometD does not supply Pub/Sub's `nulledFields` or `diffFields`; large text
changes can contain a `{"diff":"…"}` object that consumers must interpret as a diff,
not a full value. See [event body fields](https://developer.salesforce.com/docs/platform/change-data-capture/guide/cdc-event-fields-body.html)
and [text differences](https://developer.salesforce.com/docs/platform/change-data-capture/guide/cdc-data-diff-event-fields.html).

### Checkpoint and recovery semantics

The reader collects each event and then advances its position under the checkpoint
lock. Network polling and retry waits do not hold that lock, so empty and slow
channels can checkpoint. Versioned state stores the channel, configured instance
URL and replay ID. Restore rejects a changed channel or URL. Batch checkpoints
cannot be migrated to CDC.

Recovery subscribes after the saved ID. Connection loss triggers reauthentication,
a new handshake and resubscription after the last emitted ID. Events emitted after
the last completed checkpoint can repeat after recovery: delivery is **at least
once**, not exactly once. Consumers must tolerate duplicates. The connector does
not reconstruct before-images, full object rows or cross-channel transactions.

CDC events are retained for 72 hours. Invalid/expired IDs fail explicitly; the
connector never silently switches to latest. `-1` (latest) is unsupported because a
reconnect before the first concrete ID could lose events. Until the first event,
`-2` remains a startup policy, not a durable timestamp: recovery only reads what
Salesforce still retains. GAP/overflow or malformed events fail without advancing
their position; reconcile missing changes before restarting. Responses larger than
16 MiB fail explicitly instead of being buffered without a bound or dropping events.
See [Salesforce retention and replay](https://developer.salesforce.com/docs/platform/change-data-capture/guide/cdc-subscribe-delivery.html).

### Streaming example

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}
source {
  Salesforce {
    client_id = "your_client_id"
    client_secret = "your_client_secret"
    username = "user@company.com"
    password = "yourpassword"
    security_token = "your_security_token"
    instance_url = "https://yourorg.salesforce.com"
    cdc = true
    cdc_channel = "/data/AccountChangeEvent"
    cdc_replay_id = -2
  }
}
sink {
  Console {}
}
```

Console is for inspection. Use an appropriate durable sink for audit or search-index
consumers. Changing `cdc_replay_id` cannot override restored state; an intentional
new starting position requires a new job without old state.


## Changelog

<ChangeLog />
