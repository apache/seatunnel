# Metadata

> Metadata transform plugin

## Description

The Metadata transform plugin is used to extract metadata information from data rows and convert it into regular fields for subsequent processing and analysis.

**Core Features:**
- Extracts metadata (such as database name, table name, row type, etc.) as visible fields
- Supports custom output field names
- Does not modify original data fields, only adds metadata fields

**Typical Use Cases:**
- Recording data source (database name, table name) during CDC data synchronization
- Tracking data change types (INSERT, UPDATE, DELETE)
- Recording event time and delay information of data
- Identifying data sources when merging multiple tables

## Supported Metadata Fields

|    Metadata Key    | Output Type |          Description          | Data Source |
|:---------:|:--------:|:-----------------------------:|:----:|
| Database  |  string  |  Name of the database containing the data  | All connectors |
| Schema | string | Relational schema or owner name only. It is not database-qualified or table-qualified. | PostgreSQL-CDC, Opengauss-CDC, Oracle-CDC, SQLServer-CDC |
|   Table   |  string  |  Name of the table containing the data  | All connectors |
| Collection | string | MongoDB collection name only. | MongoDB-CDC |
| Namespace | string | Source-native combined namespace. For MongoDB-CDC this is `database.collection`. | MongoDB-CDC |
|  RowKind  |  string  |  Row change type, values: +I (insert), -U (update before), +U (update after), -D (delete)  | All connectors |
| EventTime |   long   |  Event timestamp of data change (milliseconds)  | CDC connectors; Kafka source (ConsumerRecord.timestamp) |
|   Delay   |   long   |  Data collection delay time (milliseconds), i.e., the difference between data extraction time and database change time  | CDC connectors |
| SourceTimestamp | long | Time (epoch ms) at which the change was committed in the source database (`source.ts_ms`). | CDC connectors |
| BinlogFile | string | Binlog filename (e.g. `mysql-bin-changelog.000123`). `null` for snapshot rows. | MySQL-CDC only |
| BinlogPos  | long   | Binlog byte offset. `null` for snapshot rows. | MySQL-CDC only |
| BinlogRow  | int    | Row index (0-based) within the binlog event. `null` for snapshot rows. | MySQL-CDC only |
| Gtid       | string | Global Transaction ID (`server_uuid:transaction_id`). `null` when GTID is disabled or for snapshot rows. | MySQL-CDC only |
| Partition | declared by the input table's `MetadataSchema`  |  Partition information of the data. The value is returned as-is from the connector's partition option; no comma joining is applied by the transform. This key is only available when the input table's `MetadataSchema` declares it  | Connectors that write partition metadata |

## Connector-Declared Metadata Fields

Connectors can expose source-specific metadata through `CatalogTable.MetadataSchema` without registering every key in the global metadata registry. The `Metadata` transform accepts a logical key at configuration time when **either**:

1. It is a globally supported metadata key (see the tables in this document), or
2. It is explicitly declared by the input table's `MetadataSchema`

Configuration acceptance is not the whole story, though. At runtime only `Database`, `Table` and `RowKind` are computed by the transform itself. Every other key is read from the row's metadata options, which exist only when the upstream declares the key in `CatalogTable.MetadataSchema` and writes values into `SeaTunnelRow.options`. Projecting any other globally registered key (for example `EventTime` or `Gtid`) against a table whose `MetadataSchema` does not declare it fails when the output schema is built. In practice CDC and Kafka sources declare these keys for their tables, which is why the examples in this document work with those connectors.

For connector-declared keys, the output physical column keeps the declared data type, nullability, length, default value, and comment. Runtime values are read from `SeaTunnelRow.options`.

This does **not** allow arbitrary row-option keys. A key present only in `SeaTunnelRow.options`, but absent from both the global registry and `MetadataSchema`, is rejected. Matching is case-sensitive. The transform does not read physical columns that happen to use the same name.

```hocon
transform {
  Metadata {
    plugin_input = "source_rows"
    plugin_output = "rows_with_source_metadata"
    metadata_fields {
      KafkaOffset = kafka_offset
    }
  }
}
```

The upstream source or transform must declare `KafkaOffset` in `CatalogTable.metadataSchema` and write the corresponding value into `SeaTunnelRow.options`. The `Metadata` transform does not invent connector-specific metadata by itself.

## Knowledge Sync Metadata Fields

Knowledge Sync pipelines can use the following logical metadata keys to carry document and chunk identity. These keys become physical fields only after they are explicitly projected by the `Metadata` transform.

The `Metadata` transform does not generate Knowledge Sync metadata by itself. The upstream source or transform must declare these fields in `CatalogTable.metadataSchema` and write the corresponding values into `SeaTunnelRow.options`.

| Metadata Key | Canonical Physical Field | Output Type | Description |
|:---:|:---:|:---:|:---|
| DocumentId | `document_id` | string | Non-null stable document identity for every document lifecycle event. |
| DocumentHash | `document_hash` | string | Stable document version or content hash. |
| SourceUri | `source_uri` | string | Credential-free stable source URI or path. |
| SourceVersion | `source_version` | string | Source-side version, etag, revision, or similar marker. |
| SourceModifiedAt | `source_modified_at` | long | Source modified time in epoch milliseconds. |
| MimeType | `mime_type` | string | Source MIME type. |
| Deleted | `deleted` | boolean | Non-null lifecycle marker: `false` for normal rows and `true` for document tombstones. |
| ChunkId | `chunk_id` | string | Stable chunk identity. Required for normal chunk rows and nullable for document tombstones. |
| ChunkHash | `chunk_hash` | string | Stable chunk content hash. Required for normal chunk rows and nullable for document tombstones. |
| ChunkIndex | `chunk_index` | int | Zero-based chunk index. Required for normal chunk rows and nullable for document tombstones. |

### Important Notes

1. **Metadata field names are case-sensitive**: Configuration must strictly follow the Key names in the tables above (e.g., `Database`, `Table`, `RowKind`) or the exact names declared in the input `MetadataSchema`.
2. **Time fields**: `Delay` and `SourceTimestamp` are only available for CDC connectors. `EventTime` is also provided by the Kafka source via `ConsumerRecord.timestamp` when available. These keys must be declared in the input table's `MetadataSchema`; CDC and Kafka sources do this for their tables.
3. **Kafka event time**: The Kafka source writes `ConsumerRecord.timestamp` (milliseconds) into `EventTime` when it is non-negative, so you can surface it with the `Metadata` transform.
4. **Binlog/GTID fields**: `BinlogFile`, `BinlogPos`, `BinlogRow`, and `Gtid` are MySQL-CDC specific. For `startup.mode = initial`, snapshot rows return `null` for all four fields.
5. **Knowledge Sync projection is explicit**: Knowledge Sync metadata fields are projected only when they are configured in `metadata_fields`, declared in the input table metadata schema, and present in row options. This transform reads logical row metadata; it does not read existing physical columns with the same names.
6. **Markdown RAG compatibility**: With `markdown_rag_metadata_enabled=true`, Markdown declares and emits logical `SourceUri`, `DocumentId`, `DocumentHash`, and `ChunkHash` in addition to its existing physical `source_uri`, `document_id`, `chunk_id`, `chunk_index`, and `content_hash` columns. The physical names, order, values, formulas, and routing behavior are unchanged.
7. **Source URI security**: Producers must remove URI user info, access tokens, signatures, and other transient authentication material before writing `SourceUri` into row options. The generic Markdown bridge removes the complete query and fragment from hierarchical remote URIs; a source whose identity depends on a query must provide a stable, non-sensitive path.
8. **Knowledge Sync nullability**: `DocumentId` identifies every document lifecycle event. When `Deleted` is declared, producers must write `false` for normal rows and `true` for document tombstones rather than `null`. Normal chunk rows require `ChunkId`, `ChunkHash`, and `ChunkIndex`; compact document tombstones may leave those chunk fields `null`.
9. **Projection collisions**: An output name cannot duplicate an existing physical field. Because enabled Markdown already contains physical `source_uri` and `document_id`, project the logical values to aliases such as `ks_source_uri` and `ks_document_id`.

### CDC Source Identifier Contract

CDC identifier metadata uses the following stable SeaTunnel field semantics:

Unavailable identifiers remain absent; they are not filled with placeholders or duplicated values.

| Metadata Key | Semantics |
|:-------------|:----------|
| Database | Logical database name only. It must not contain schema, table, collection, or namespace composition. |
| Schema | Relational schema or owner name only. It is absent when the backend has no schema concept. |
| Table | Physical table name only. It must not be database-qualified or schema-qualified. |
| Collection | Document collection name only. |
| Namespace | Source-native combined namespace string. For MongoDB-CDC, this is `database.collection`. |

Connector coverage for the first delivery:

| Connector | Identifier Metadata |
|:----------|:--------------------|
| MySQL-CDC / TiDB-CDC | `Database`, `Table` |
| PostgreSQL-CDC / Opengauss-CDC / Oracle-CDC / SQLServer-CDC | `Database` where available, `Schema`, `Table` |
| MongoDB-CDC | `Database`, `Collection`, `Namespace` |

### Markdown Source Bridge

The Markdown source is a Knowledge Sync metadata producer when `file_format_type=markdown` and `markdown_rag_metadata_enabled=true`.

| Logical Key | Markdown Value |
|:---:|:---|
| SourceUri | Local paths keep existing normalization. Hierarchical remote URIs keep lowercased scheme and host, explicit port, and path, while user info, query, and fragment are removed. |
| DocumentId | `doc_` plus lowercase SHA-256 of the UTF-8 logical `SourceUri`. |
| DocumentHash | Lowercase SHA-256 of the exact source bytes read before UTF-8 decoding and Markdown parsing. |
| ChunkHash | Lowercase SHA-256 of the immediate emitted row's UTF-8 `text`, treating null as an empty string. It equals physical `content_hash` at the Markdown source boundary. |

The logical identity is separate from the compatibility identity. For a signed or credential-bearing remote URL, logical `SourceUri` and `DocumentId` can differ from physical `source_uri` and `document_id`; the physical values and split-routing formula remain unchanged.

Use aliases for the two colliding identity fields:

```hocon
source {
  LocalFile {
    plugin_output = "markdown_rows"
    path = "/data/knowledge"
    file_format_type = "markdown"
    markdown_rag_metadata_enabled = true
  }
}

transform {
  Metadata {
    plugin_input = "markdown_rows"
    plugin_output = "markdown_rows_with_logical_metadata"
    metadata_fields = {
      SourceUri = "ks_source_uri"
      DocumentId = "ks_document_id"
      DocumentHash = "document_hash"
      ChunkHash = "chunk_hash"
    }
  }
}
```

`ChunkHash` is valid for the immediate Markdown row only. If a downstream transform changes `text` or expands one row into multiple chunks, recompute the final `ChunkHash`, `ChunkId`, and `ChunkIndex` before sending rows to a lifecycle sink. This bridge is producer integration only; it does not implement incremental comparison, writer affinity, stale-chunk deletion, or tombstones.

## Options

|      name       | type | required | default value | description       |
|:---------------:|------|:--------:|:-------------:|-------------------|
| metadata_fields | map  | conditional |       -       | Mapping from metadata keys to output field names: `Metadata Key = output field name`. Required without per-table rules; each per-table entry requires a non-empty map. |
| table_match_regex | string |    no    |     `.*`      | Regex of the table paths that the transform level rule applies to. |
| table_transform | array |    no    | `[]` | Per-table rules, see [Multi-Table Transform](transform-multi-table.md). |
| rule_match_mode | string |    no    | `FIRST_MATCH` | How multiple `table_transform` entries with the same `table_path` are evaluated. |

### metadata_fields [map]

Defines the mapping relationship between metadata fields and output fields. A non-empty map is required when `table_transform` is absent or empty, and in each per-table entry. With per-table rules, omit the transform-level map to leave unmatched tables unchanged.

**Configuration Format:**
```hocon
metadata_fields {
  <Metadata Key> = <output field name>
  <Metadata Key> = <output field name>
  ...
}
```

**Configuration Example:**
```hocon
metadata_fields {
  Database = source_db      # Map database name to source_db field
  Table = source_table      # Map table name to source_table field
  RowKind = op_type         # Map row type to op_type field
  EventTime = event_ts      # Map event time to event_ts field
  Delay = sync_delay        # Map delay time to sync_delay field
  Partition = partition_info # Map partition info to partition_info field
}
```

**Notes:**
- The left side must be a globally supported metadata Key (see the tables above) or a key declared in the input table `MetadataSchema`, and is strictly case-sensitive. Besides `Database`, `Table` and `RowKind`, the key must also be declared in the input table's `MetadataSchema`, otherwise the job fails when the output schema is built
- The right side is a custom output field name, which cannot duplicate existing field names
- You can select only the metadata fields you need, not all of them must be configured

### table_match_regex [string]

Regex of the table paths that the transform level rule applies to. The default `.*` matches every table.

### table_transform [array]

Per-table rules, see [Multi-Table Transform](transform-multi-table.md). Each entry must have a `table_path` and a non-empty `metadata_fields` map. Entries take precedence over the transform-level `metadata_fields` for tables whose exact `table_path` matches.

### rule_match_mode [string]

Controls repeated `table_path` entries. If omitted, the default is `FIRST_MATCH`, but duplicate paths are rejected. Explicit `FIRST_MATCH` keeps only the first matching entry; `ALL_MATCH` applies matching entries in configuration order, each receiving the previous entry's output.

### Knowledge Sync Projection Example

Project Knowledge Sync logical metadata keys into canonical physical columns. The upstream producer must already provide the metadata values through row options and declare them in the table metadata schema.

```hocon
transform {
  Metadata {
    plugin_input = "knowledge_chunks"
    plugin_output = "knowledge_chunks_with_meta"
    metadata_fields = {
      DocumentId = "document_id"
      DocumentHash = "document_hash"
      ChunkId = "chunk_id"
      ChunkHash = "chunk_hash"
      ChunkIndex = "chunk_index"
    }
  }
}
```

After this transform, downstream components can read `document_id`, `chunk_id`, and `chunk_hash` as regular physical fields in the input schema.

## Multi-Table Configuration

Metadata supports multi-table transform through the same common options described in [Multi-Table Transform](transform-multi-table.md).

In multi-table mode, `table_transform` entries take precedence over the transform-level rule. A table matched by a `table_transform` entry uses that entry's `metadata_fields`. Tables not matched by any entry fall back to the transform-level rule if `table_match_regex` matches and transform-level `metadata_fields` is configured. If no rule applies, the table is passed through unchanged.

If only `table_transform` entries are provided (no transform-level `metadata_fields`), the configuration is valid and all unmatched tables are passed through unchanged. Use this form to project metadata for only some tables.

Examples below use FakeSource with two tables and Console sink to demonstrate both default and per-table override configurations.

### Default Rule with Per-Table Override

This example applies a default `RowKind` mapping to all tables, but overrides it for `fake.table2` to use a different output field name.

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  FakeSource {
    tables_configs = [
      {
        row.num = 1
        schema = {
          table = "fake.table1"
          fields {
            id = int
          }
        }
      },
      {
        row.num = 1
        schema = {
          table = "fake.table2"
          fields {
            id = int
          }
        }
      }
    ]
    plugin_output = "fake"
  }
}

transform {
  Metadata {
    plugin_input = "fake"
    plugin_output = "metadata"
    metadata_fields = {
      RowKind = "default_op"
    }
    table_transform = [
      {
        table_path = "fake.table2"
        metadata_fields = {
          RowKind = "special_op"
        }
      }
    ]
  }
}

sink {
  Console {
    plugin_input = "metadata"
  }
}
```

Expected output columns: `fake.table1` -> `id`, `default_op`; `fake.table2` -> `id`, `special_op`. Both get `+I` as the RowKind value for FakeSource INSERT rows.

### Per-Table Rules Only

To project metadata for only one table, replace the `transform` section of the job above with the following. Without transform-level `metadata_fields`, unmatched tables pass through unchanged:

```hocon
transform {
  Metadata {
    plugin_input = "fake"
    plugin_output = "metadata"
    table_transform = [
      {
        table_path = "fake.table1"
        metadata_fields = {
          RowKind = "op"
        }
      }
    ]
  }
}
```

Expected output: `fake.table1` gets an additional `op` column; `fake.table2` remains unchanged with only `id`.

## Complete Examples

### Example 1: MySQL CDC Data Synchronization, Extracting All Metadata

Synchronizing data from MySQL database and extracting all available metadata information.

```yaml
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  MySQL-CDC {
    plugin_output = "mysql_cdc_source"
    server-id = 5652
    username = "root"
    password = "your_password"
    table-names = ["mydb.users"]
    url = "jdbc:mysql://localhost:3306/mydb"
  }
}

transform {
  Metadata {
    plugin_input = "mysql_cdc_source"
    plugin_output = "metadata_added"
    metadata_fields {
      Database = source_database    # Extract database name
      Table = source_table          # Extract table name
      RowKind = change_type         # Extract change type
      EventTime = event_timestamp   # Extract event time
      Delay = sync_delay_ms         # Extract sync delay
    }
  }
}

sink {
  Console {
    plugin_input = "metadata_added"
  }
}
```

**Input Data Example:**
```
Original data row (from mydb.users table):
id=1, name="John", age=25
RowKind: +I (INSERT)
```

**Output Data Example:**
```
Transformed data row:
id=1, name="John", age=25, source_database="mydb", source_table="users",
change_type="+I", event_timestamp=1699000000000, sync_delay_ms=100
```

---

### Example 2: Extracting Only Partial Metadata

Extracting only data source information (database name and table name) for multi-table merge scenarios.

```yaml
env {
  parallelism = 1
  job.mode = "STREAMING"
}

source {
  MySQL-CDC {
    plugin_output = "multi_table_source"
    server-id = 5652
    username = "root"
    password = "your_password"
    table-names = ["db1.orders", "db2.orders"]
    url = "jdbc:mysql://localhost:3306"
  }
}

transform {
  Metadata {
    plugin_input = "multi_table_source"
    plugin_output = "with_source_info"
    metadata_fields {
      Database = db_name
      Table = table_name
    }
  }
}

sink {
  Jdbc {
    plugin_input = "with_source_info"
    url = "jdbc:mysql://localhost:3306/target_db"
    table = "merged_orders"
    # Target table will contain db_name and table_name fields to identify data source
  }
}
```

### Example 3: CDC structured source identifiers

For relational CDC connectors that expose a schema or owner, project `Database`, `Schema`, and
`Table` separately instead of parsing a composed table identifier.

```hocon
transform {
  Metadata {
    plugin_input = "postgres_cdc"
    plugin_output = "postgres_with_source"
    metadata_fields {
      Database = source_database
      Schema = source_schema
      Table = source_table
    }
  }
}
```

For MongoDB-CDC, project collection-oriented identifiers. `Namespace` is the native
`database.collection` string.

```hocon
transform {
  Metadata {
    plugin_input = "mongodb_cdc"
    plugin_output = "mongodb_with_source"
    metadata_fields {
      Database = source_database
      Collection = source_collection
      Namespace = source_namespace
    }
  }
}
```

### Example 4: Kafka record time for partitioning

Expose Kafka `ConsumerRecord.timestamp` (injected into `EventTime`) as `kafka_ts`, convert it to a partition field, and write to Hive. This pattern is useful when replaying Kafka data and aligning partitions by the original record time.

```hocon
env {
  parallelism = 4
  job.mode = "STREAMING"
  checkpoint.interval = 60000
}

source {
  Kafka {
    plugin_output = "kafka_raw"
    schema = {
      fields {
        id = bigint
        customer_type = string
        data = string
      }
    }
    format = text
    field_delimiter = "|"
    topic = "push_report_event"
    bootstrap.servers = "kafka-broker-1:9092,kafka-broker-2:9092"
    consumer.group = "seatunnel_event_backfill"
    kafka.config = {
      max.poll.records = 100
      auto.offset.reset = "earliest"
      enable.auto.commit = "false"
    }
  }
}

transform {
  Metadata {
    plugin_input = "kafka_raw"
    plugin_output = "kafka_with_meta"
    metadata_fields = {
      EventTime = "kafka_ts"
    }
  }

  Sql {
    plugin_input = "kafka_with_meta"
    plugin_output = "source_table"
    query = "select id, customer_type, data, FROM_UNIXTIME(kafka_ts/1000, 'yyyy-MM-dd', 'Asia/Shanghai') as pt from kafka_with_meta where kafka_ts >= 0"
  }
}

sink {
  Hive {
    table_name = "example_db.ods_sys_event_report"
    metastore_uri = "thrift://metastore-1:9083,thrift://metastore-2:9083"
    hdfs_site_path = "/path/to/hdfs-site.xml"
    hive_site_path = "/path/to/hive-site.xml"
    krb5_path = "/path/to/krb5.conf"
    kerberos_principal = "hive/metastore-1@EXAMPLE.COM"
    kerberos_keytab_path = "/path/to/hive.keytab"
    overwrite = false
    plugin_input = "source_table"
    # compress_codec = "SNAPPY"
  }
}
```

Here `pt` is derived from the Kafka event time and can be used as a Hive partition column.

### Example 5: Combine Metadata and Sql to extract table suffixes and add a load date

When the upstream CDC source uses sharded tables such as monthly or daily tables, a common pattern
is to expose the `Table` metadata as a regular field first, then use `Sql` to derive the shard
suffix and a formatted load date.

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
}

source {
  MySQL-CDC {
    plugin_output = "orders_cdc"
    server-id = 5652
    username = "root"
    password = "your_password"
    table-names = ["app.orders_202401", "app.orders_202402"]
    url = "jdbc:mysql://localhost:3306/app"
  }
}

transform {
  Metadata {
    plugin_input = "orders_cdc"
    plugin_output = "orders_with_meta"
    metadata_fields {
      Table = source_table
      EventTime = event_ts
    }
  }

  Sql {
    plugin_input = "orders_with_meta"
    plugin_output = "orders_normalized"
    query = "select id, amount, source_table, REGEXP_SUBSTR(source_table, '[0-9]+$') as table_suffix, FROM_UNIXTIME(event_ts / 1000, 'yyyy-MM-dd HH:mm:ss', 'Asia/Shanghai') as event_time_str, FORMATDATETIME(CURRENT_TIMESTAMP, 'yyyyMMdd') as load_date from orders_with_meta"
  }
}

sink {
  Console {
    plugin_input = "orders_normalized"
  }
}
```

If the current record comes from `orders_202402`, then:

- `source_table = "orders_202402"`
- `table_suffix = "202402"`
- `event_time_str` comes from the CDC event time
- `load_date` is the formatted runtime date string
