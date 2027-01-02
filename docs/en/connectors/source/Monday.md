import ChangeLog from '../changelog/connector-http-monday.md';

# Http-Monday

## Description

Read items from one active monday.com board in a single batch split. The source posts GraphQL requests to
`https://api.monday.com/v2` (API version `2026-10`) following the
[board item pagination guide](https://developer.monday.com/api-reference/docs/querying-board-items).
The first request uses `boards(ids: ...)` and `items_page` to validate the board ID and read the first page.
Each subsequent request passes the previous cursor to the top-level `next_items_page` with the same page size.
All rows use the board ID verified on the first page. An empty page with a cursor continues the scan.
Only a null cursor ends it.

The source does not expand subitems or support incremental reads.

## Key Features

- [x] Batch
- [ ] Stream
- [ ] Exactly-once
- [ ] Column projection
- [ ] Parallelism

Set `parallelism = 1` for the source and `job.mode = BATCH` for the job.

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| token | String | Yes | - | API token with read access to the board. Supply the raw token without a Bearer prefix. |
| board_id | String | Yes | - | Positive numeric board ID. |
| page_size | Integer | No | 100 | Maximum items per request, from 1 to 500. |

## Output

Each item produces one row. All five columns are strings.

| Column | Value |
| --- | --- |
| board_id | Board ID |
| item_id | Item ID |
| name | Item name |
| updated_at | Last update as returned by the API, or null |
| column_values | JSON array of column IDs, text and raw values, preserving nulls. An empty array is `[]`. |

## Failure and restart

An empty board produces zero rows. The reader validates and converts the entire page before emitting
its first row. An inaccessible board, a repeated cursor or a GraphQL error fails the read. This includes
rate-limit errors returned with HTTP 200, even if the response contains partial data or a retry delay.

Cursors expire 60 minutes after the initial query. A scan can read up to 10,000 pages, including empty
pages. If page 10,000 still has a continuation cursor, the job fails before emitting that page.

For HTTP 429, 500, 502, 503 and 504, the reader retries the same page up to three times with exponential
backoff. For HTTP 429 it waits at least the longest usable `retry_in_seconds` in the response body.
Without a usable delay it uses backoff alone. A delay above 60 seconds fails the read. The reader
ignores the `Retry-After` header.

A restart reads from page one. For example, if the sink has stored items 1 and 2 from board 42 when
page two fails, the next run may deliver items 1 and 2 again before item 3. Configure the sink to
upsert on `(board_id, item_id)` so it updates `(42, 1)` and `(42, 2)` and inserts `(42, 3)`.
Changes during pagination may affect the results.

## Example

```hocon
env {
  parallelism = 1
  job.mode = BATCH
}

source {
  Monday {
    token = "<monday.com API token>"
    board_id = "1234567890"
    page_size = 100
    plugin_output = "board_items"
  }
}

sink {
  Console {
    plugin_input = "board_items"
  }
}
```

<ChangeLog />
