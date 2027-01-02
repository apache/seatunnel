import ChangeLog from '../changelog/connector-typesense.md';

# Typesense

> Typesense sink connector

## Support Those Engines

> SeaTunnel Zeta<br/>

## Description

Writes SeaTunnel rows to a Typesense collection. The connector can create the target collection
when needed, clear existing documents before writing, and generate document `id` values from one
or more primary key fields.

## Key Features

- [ ] [Exactly Once](../../introduction/concepts/connector-v2-features.md)
- [x] [CDC](../../introduction/concepts/connector-v2-features.md)
- [x] [Multiple Table Sink](../../introduction/concepts/connector-v2-features.md)
- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [x] [stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [timer flush](../../introduction/concepts/connector-v2-features.md)

## Options

| Name                     | Type   | Required | Default                      | Description                                                                                          |
|--------------------------|--------|----------|------------------------------|------------------------------------------------------------------------------------------------------|
| hosts                    | array  | Yes      | -                            | Typesense node addresses in `host:port` format. Multiple hosts are supported.                        |
| protocol                 | string | No       | http                         | Protocol used to connect to Typesense. Use `https` for Typesense Cloud or other TLS-enabled nodes.   |
| collection               | string | Yes      | -                            | Target collection name.                                                                              |
| schema_save_mode         | string | Yes      | CREATE_SCHEMA_WHEN_NOT_EXIST | How to handle the target collection schema before writing.                                           |
| data_save_mode           | string | Yes      | APPEND_DATA                  | How to handle existing documents before writing.                                                     |
| primary_keys             | array  | No       | -                            | Source fields used to build the Typesense document `id`.                                             |
| key_delimiter            | string | No       | `_`                          | Delimiter used when `primary_keys` contains more than one field.                                     |
| key_encoding             | enum   | No       | LEGACY                       | Optional collision-safe encoding for composite document IDs.                                         |
| api_key                  | string | Yes      | -                            | Typesense API key.                                                                                   |
| max_retry_count          | int    | No       | 3                            | Maximum retry count for one bulk request.                                                            |
| max_batch_size           | int    | No       | 10                           | Maximum number of documents sent in one bulk request.                                                |
| multi_table_sink_replica | int    | No       | 1                            | Number of sink replicas used by the common multi-table sink routing mechanism.                       |
| common-options           |        | No       | -                            | Common sink options.                                                                                 |

### hosts [array]

The access address for Typesense, formatted as `host:port`, e.g., `["typesense-01:8108"]`. When several nodes are configured, the sink keeps a single client per writer and does not balance writes across them.

### protocol [string]

The protocol used to connect to Typesense. The default value is `http`. Use `https` for Typesense Cloud.

### collection [string]

The name of the collection to write to, e.g., `"seatunnel"`. In multi-table jobs, every table routes to the same configured collection; configure one sink block per target collection if different tables need different destinations.

### primary_keys [array]

Primary key fields used to generate the document `id`. When more than one field is configured,
the connector joins their values with `key_delimiter`. Without `primary_keys`, Typesense assigns its own document IDs and the connector behaves as an append-only write.

### key_delimiter [string]

Sets the delimiter for composite keys (default is `_`).

### key_encoding [enum]

`LEGACY` (default) preserves existing IDs, but composite keys can collide when a value contains `key_delimiter`. `LENGTH_PREFIXED` encodes each formatted value as `<length>:<value>`: `["1_1", "2"]` becomes `3:1_11:2`, while `["1", "1_2"]` becomes `1:13:1_2`. It ignores `key_delimiter` and does not change single-key IDs.

Switching an existing composite-key collection changes document IDs. Migrate or recreate existing documents first; otherwise later writes can create duplicates instead of updating them.

### api_key [string]

The `api_key` for secure access to Typesense. Treat this value as a secret and prefer passing it via a job secret or environment variable when running on shared infrastructure.

### max_retry_count [int]

The maximum number of retry attempts for one batch request. Network errors, timeouts, and
identified Typesense document failures are retried up to `max_retry_count` times with a fixed
200 ms backoff.

The connector validates the line-delimited result for every document in a bulk import. An HTTP
200 response containing `success: false` is treated as a failed write. When Typesense identifies
the failed rows, retries contain those rows only. If results are missing, extra, or malformed,
the writer fails the batch and rejects further writes and commits. Closing the writer skips
that batch because Typesense may already have accepted some documents.

### max_batch_size [int]

The maximum number of documents sent in one batch. Typesense caps each request; keep this value below the Typesense server-side `per_page` limit.

### multi_table_sink_replica [int]

Common multi-table sink option. Configure it when a multi-table job needs more sink replicas for
the Typesense writer.

### common options

Common parameters for Sink plugins. Refer to [Common Sink Options](../common-options/sink-common-options.md) for more details.

### schema_save_mode

Choose how to handle the target-side schema before starting the synchronization task:
- `RECREATE_SCHEMA`: Creates the table if it doesn’t exist, and deletes and recreates it if it does.
- `CREATE_SCHEMA_WHEN_NOT_EXIST`: Creates the table if it doesn’t exist, skips creation if it does.
- `ERROR_WHEN_SCHEMA_NOT_EXIST`: Throws an error if the table doesn’t exist.

Typesense collection creation uses the upstream SeaTunnel schema. Configure `primary_keys` when the
generated document `id` must be stable across repeated writes.

### data_save_mode

Choose how to handle existing data on the target side before starting the synchronization task:
- `DROP_DATA`: Retains the database structure but deletes the data.
- `APPEND_DATA`: Retains both the database structure and the data.
- `ERROR_WHEN_DATA_EXISTS`: Throws an error if data exists.

:::tip

The connector interprets CDC row kinds: `INSERT` and `UPDATE_AFTER` rows are upserted into the target collection via Typesense's bulk import endpoint based on the generated document `id`, `UPDATE_BEFORE` rows are skipped, and `DELETE` rows delete the document with the generated `id`. Configure `primary_keys` so the document `id` is stable across CDC events.

Before sending a `DELETE`, the writer flushes any buffered upserts for that writer, so earlier updates cannot be applied after the delete. If the flush fails, the delete is not sent and the failure is propagated. Consecutive upserts continue to be batched according to `max_batch_size`.

:::

## Task Example

### Write Documents With Primary Keys

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 5
    plugin_output = "typesense_test_table"
    schema {
      fields {
        company_name = string
        num = long
        id = string
        num_employees = int
        flag = boolean
      }
    }
  }
}

sink {
  Typesense {
    plugin_input = "typesense_test_table"
    hosts = ["localhost:8108"]
    collection = "typesense_test_collection"
    api_key = "xyz"
    primary_keys = ["num_employees", "num"]
    key_delimiter = "="
    max_retry_count = 3
    max_batch_size = 10
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```

### Read From Typesense And Write To Another Collection

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Typesense {
    hosts = ["localhost:8108"]
    collection = "typesense_source_collection"
    api_key = "xyz"
    query = "q=*&filter_by=c_row.c_int:>10"
    plugin_output = "typesense_test_table"
    schema = {
      fields {
        company_name_list = array<string>
        company_name = string
        num_employees = long
        country = string
        id = string
        c_row = {
          c_int = int
          c_string = string
          c_array_int = array<int>
        }
      }
    }
  }
}

sink {
  Typesense {
    plugin_input = "typesense_test_table"
    hosts = ["localhost:8108"]
    collection = "typesense_sink_collection"
    api_key = "xyz"
    primary_keys = ["num_employees", "id"]
    key_delimiter = "="
    max_retry_count = 3
    max_batch_size = 10
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```

### Streaming Upsert With Checkpoint Flush

In streaming mode, the writer buffers up to `max_batch_size` rows or until the next checkpoint, then issues one bulk request. Pair `data_save_mode = DROP_DATA` with a stable `primary_keys` to make every checkpoint produce an idempotent upsert.

```hocon
env {
  parallelism = 2
  job.mode = "STREAMING"
  checkpoint.interval = 30000
}

source {
  FakeSource {
    row.num = 1000
    schema {
      fields {
        company_name = string
        num = long
        id = string
        num_employees = int
        flag = boolean
      }
    }
    plugin_output = "typesense_stream"
  }
}

sink {
  Typesense {
    plugin_input = "typesense_stream"
    hosts = ["localhost:8108"]
    collection = "typesense_stream_collection"
    api_key = "xyz"
    primary_keys = ["id"]
    max_batch_size = 100
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "DROP_DATA"
  }
}
```

## Changelog

<ChangeLog />
