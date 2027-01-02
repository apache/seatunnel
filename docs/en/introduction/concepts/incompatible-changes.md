# Incompatible Changes

This document records the incompatible updates between each version.
You need to check this document before you upgrade to related version.

## dev

### Tablestore source completion and recovery

`BATCH` now uses `BaseData` and waits for Tablestore to confirm the full read before finishing.
Recovery rescans unfinished tables. `STREAMING` replays changes from a checkpointed timestamp.
Allow for duplicates in both modes. The table's Stream retention period must cover the age of the
replay timestamp at recovery plus five minutes, or recovery can fail.

Finish batch jobs before upgrading. If an older checkpoint omitted active splits, start a fresh
full read and reconcile the results with the sink. A full read alone cannot recover historical
changes to rows that have since been updated or deleted. See [Tablestore recovery](../../connectors/source/Tablestore.md#recovery).

### Dirty-data collector configuration and extension SPI

These changes apply to the development dirty-data API introduced by #10502.

- The `log` collector rejects unknown keys, null values, unsupported `log_level` or `log_payload` values, and `fail_on_threshold = true` without a positive `threshold`. Remove unknown keys and null overrides, use `ERROR`, `WARN`, `INFO` or `DEBUG` for `log_level`, and `false`, `fields` or `full` for `log_payload`. Set `threshold = 1` to fail on the first collected record; a collector alone does not validate rows.
- `include_stack_trace` now defaults to `false`. Enable it explicitly when exception diagnostics are needed. With non-empty `mask_fields`, free-text diagnostics are redacted and only exception class names are logged, even when stack traces are enabled.
- A fatal threshold now throws `DirtyRecordThresholdExceededException` directly instead of a nested `RuntimeException`. Flink wraps it in `SuppressRestartsException` to stop restart loops; Spark retries still follow `spark.task.maxFailures`. Update custom exception handling accordingly.
- `DirtyRecordCollector.init(Config, CatalogTable)` and `checkThreshold()` are removed. Implement `init(Config)` and enforce custom thresholds inside collection methods. Use the `CatalogTable` passed to collection methods for row metadata.
- The six-argument `DefaultSinkWriterContext` constructor accepting environment config, sink config and a catalog table is removed. Resolve the collector during planning and pass it to the four-argument constructor `(subtask, parallelism, eventListener, collector)`. Keep the policy serializable and create worker resources lazily; each planning or worker instance owns its resources and must release them in `close()`.

### IoTDB and IoTDBv2: `zone_id` applies to timestamp conversion

- **Behavior change**: An explicit sink `zone_id` now controls conversion of SeaTunnel `TIMESTAMP` (`LocalDateTime`) values to epoch milliseconds as well as the IoTDB client session. Previously, conversion always used UTC even when a different client time zone was configured. This affects the timestamp key in both connectors and the table-model TIME and TIMESTAMP FIELD columns in IoTDBv2. Both sources now accept the optional `zone_id` to convert epoch milliseconds to `TIMESTAMP` using the same zone and configure the client session.
- **Impact**: Existing sinks with a non-UTC `zone_id` can write different epoch milliseconds for the same `LocalDateTime`. For example, `1970-01-01T08:00:00` with `zone_id = "Asia/Shanghai"` now writes `0` instead of `28800000`. If `zone_id` is omitted, conversion still uses UTC and the client keeps its existing default time zone. `BIGINT` source values, `BIGINT` and numeric `STRING` timestamp keys, and rows already stored in IoTDB are unchanged.
- **Daylight-saving safety**: Source conversion to `TIMESTAMP` now fails if the resulting local time has multiple valid offsets. Sink conversion fails for local times with multiple valid offsets (an overlap) or no valid offset (a gap), rather than choosing an offset or shifting the time silently. This affects both connectors and IoTDBv2 table-model TIME and TIMESTAMP FIELD columns. For example, `America/New_York` maps both `2024-11-03T05:30:00Z` and `2024-11-03T06:30:00Z` to `2024-11-03T01:30:00`; converting through `LocalDateTime` cannot preserve which instant was read. Existing jobs that encounter these values now fail with an error instead of potentially writing the wrong instant.
- **Migration Guide**: For unambiguous local timestamps, configure the same `zone_id` on the source and sink. To preserve every instant across daylight-saving transitions, keep tree-model time or table-model TIME keys as `BIGINT` epoch milliseconds throughout the job, or use `zone_id = "UTC"` on both sides. Use UTC on both sides to preserve table-model TIMESTAMP FIELD values and their target type; numeric timestamp-key support does not apply to these FIELD columns. To retain previous sink timestamp conversion results, set the sink `zone_id = "UTC"`; this also changes a previously non-UTC client session, so review session/query behavior. When switching to the intended local time zone, remove any timestamp adjustments previously used to compensate for UTC conversion, such as subtracting eight hours for `Asia/Shanghai`. This change does not rewrite existing rows; correct previously shifted data separately if needed.

### Paimon source: stable split identifiers

Paimon source now uses its generated split ID instead of the underlying Paimon split string
for reader assignment. This fixes missing and duplicate split assignments when Spark readers
independently enumerate the same fixed snapshot in different JVMs. Configuration options and
serialized split fields are unchanged, but split IDs and hashed reader ownership change.
Do not mix old and new connector artifacts within one job. Finish bounded jobs before upgrading;
validate checkpoint/savepoint recovery and rescaling separately before upgrading stateful jobs.
This change still requires independently enumerated plans to have a consistent split order.

### HTTP Source pagination with empty and multiline responses

- Successful empty responses, including HTTP 200 with no body and HTTP 204, now update pagination even when `enable_multi_lines = false`. Previously, an empty body skipped the pagination state update and could keep the request loop running. An empty response now ends `PageNumber` pagination with an unknown total (`pageing.total_page_size = 0`) and ends `Cursor` pagination because it has no next cursor. A positive `pageing.total_page_size` still makes `PageNumber` continue through empty intermediate pages to the configured final page.
- With `enable_multi_lines = true`, pagination now advances once per complete response. Unknown-total `PageNumber` pagination compares `pageing.batch_size` with the number of rows emitted from the whole response after field extraction, so a full page continues and a short or empty page stops. Cursor pagination uses the last nonblank line's cursor and stops when it is missing, empty or equal to the request cursor. Previously, updating progress per line could stop pagination prematurely. Non-multiline, non-empty responses retain the existing JSON-size calculation.
- For APIs that return empty intermediate pages, configure a known positive `pageing.total_page_size` in `PageNumber` mode. For unknown-total or cursor pagination, adjust the API to return a non-empty page while more data is available, including a usable next cursor for `Cursor` mode. For multiline responses, set `pageing.batch_size` to the expected number of emitted rows per full response, including rows expanded by field extraction, and ensure the final nonblank line carries the next cursor when using `Cursor` mode.

### IoTDBv2 sink applies the default batch size

When `batch_size` is omitted, each IoTDBv2 writer now flushes every 1,024 records in both the tree and table models.
If your job relies on flushing only before checkpoint commit and on close, set `batch_size = 0` explicitly.

### IoTDB sources reject invalid root-level time partitions

For single-table reads, the `IoTDB` and `IoTDBv2` sources now throw `IotdbConnectorException` when enumerating splits if `lower_bound > upper_bound` or `num_partitions <= 0`. Previously, reversed bounds or a negative partition count could produce no splits, and a zero count caused an `ArithmeticException`.

When `lower_bound` equals `upper_bound`, both sources now create one partition to read that timestamp. Previously, they produced no splits and returned no rows.

Before upgrading, set `num_partitions` to a positive integer and ensure `lower_bound <= upper_bound`.

### Recover rows skipped by old IoTDB time partitions

After upgrading, the `IoTDB` and `IoTDBv2` sources use the corrected time bounds when planning new splits. Resuming from an existing checkpoint or savepoint reuses the queries stored for previously planned splits, including their original bounds. To recover rows skipped by an old plan, start a fresh read of the affected time interval and reconcile the results with the data already in the sink.

### File connectors: ORC ZSTD output requires compatible readers

- **Affected component**: `connector-file-base` and file connectors using its ORC reader/writer.
- **Description**: Upgrade `orc-core:nohive` from 1.5.6 to 1.8.7, accept ZSTD in the shared ORC sink configuration rule, and map ZSTD to ORC `CompressionKind.ZSTD`. ZSTD-compressed ORC files can be read, and ORC output configured with `compress_codec = "zstd"` is actually ZSTD-compressed instead of mapping to NONE. Previously, file factories rejected ORC/ZSTD during validation, while paths bypassing that rule could silently write uncompressed output.
- **Impact**: Newly generated ZSTD files require readers supporting ORC ZSTD. Retaining ORC file version 0.12 does not provide codec support to older readers. Existing files are not rewritten, and the default compression remains NONE.
- **Migration Guide**: Verify or upgrade downstream readers before enabling ORC ZSTD. During a staged upgrade, explicitly retain a mutually supported codec such as SNAPPY or ZLIB. (#13084)

### HBase sink: DELETE rows remove mapped data

`DELETE` rows now remove all cell versions up to the mutation timestamp in the column families
mapped by this sink. Previously these rows were written as Put mutations of the old values.
Unmapped families remain intact. If the sink projects only row-key and version columns, it
rejects DELETE rows because no family is mapped. Include a payload column for the family you
intend to delete.
Jobs that need the previous append-only behavior must filter DELETE rows before the sink.
`UPDATE_BEFORE` rows are now ignored instead of written as Put mutations. Key-changing updates
require explicit old-key DELETE/new-key
INSERT events upstream. Use `version_column` to supply correctly ordered timestamps: an equal- or
older-timestamp Put cannot override a delete tombstone. Checkpoint flushes wait for region-server
acceptance when the HBase client periodic flush is disabled (the default). Keep it disabled when
relying on checkpoint flushes. `wal_write = false` still does not protect against a region-server
crash.
No configuration or checkpoint-format migration is required.

### MongoDB and MongoDB CDC sources reject invalid conversions from BSON `Double` to integers

Two conversions that previously produced incorrect integers now fail the source read in both batch and CDC jobs.

| BSON `Double` value | Target type | Previous result |
| --- | --- | --- |
| `NaN` | `INT` or `BIGINT` | `0` |
| `2^63` (`9223372036854775808`) | `BIGINT` | `9223372036854775807` |

Both sources truncate finite fractions toward zero. For `BIGINT`, the valid range is `[-2^63, 2^63)`.

Before upgrading, check fields mapped to `INT` or `BIGINT`. If the job requires integers, correct non-finite and out-of-range values in MongoDB. To preserve the original values, map the field to `DOUBLE` in the source schema, for example `schema.fields.quantity = "double"`. For multi-collection CDC jobs, update the corresponding schema in `tables_configs`.

### MongoDB sink: omitted buffer and retry options now use their documented defaults

- **Behavior change: a non-transactional MongoDB sink without `buffer-flush.*` or `retry.*` options writes in batches and retries failed writes**
  - **Affected jobs**: MongoDB sinks with `transaction = false` (the default) that do not set one or more of `buffer-flush.max-rows`, `buffer-flush.interval`, `retry.max` and `retry.interval`. Sinks with `transaction = true` are not affected: they keep the rows until the next checkpoint and write them in one transaction through the committer, which uses neither the buffer options nor `retry.*`.
  - **Description**: `MongodbSinkFactory` passed these options to the writer only when they were set explicitly. An omitted option was therefore `0` instead of its declared default, so every row was written with its own `bulkWrite` and a failed bulk write was not retried. The declared and documented defaults now apply: `buffer-flush.max-rows = 1000`, `buffer-flush.interval = 30000` ms, `retry.max = 3` and `retry.interval = 1000` ms.
  - **Impact**: Rows are written in batches of up to 1000 rows instead of row by row, which makes writes to remote servers much faster. The first row of each writer is still written immediately. The 30-second interval is checked only when a new row arrives, so it does not limit how long a partial batch can wait when no more rows come in. A partial batch is written at the next checkpoint, when the writer closes, and at the engine timer flush if `sink.flush.interval` is set in `env` (Zeta only; disabled by default). A failed bulk write is retried up to 3 times, waiting 1, 2 and 3 seconds, before the job fails. A retry sends the whole ordered batch again, so with `upsert-enable = false` a retry after a partly applied batch can fail with duplicate-key errors, as it already could when `retry.max` was set explicitly. Jobs that set these options explicitly are not affected.
  - **Migration Guide**: No change is needed to get the documented behavior. To keep the previous behavior, set `buffer-flush.max-rows = 1` and `retry.max = 0` explicitly. A smaller `buffer-flush.max-rows` above 1 only reduces how many rows are buffered; it does not limit how long a partial batch waits when no more rows arrive. If a streaming job needs buffered rows to become visible within a bounded time, rely on checkpoints or set `sink.flush.interval` in `env` (Zeta). To write every row immediately, set `buffer-flush.max-rows = 1`. (#13198)

### Flink schema evolution: checkpoint protocol and table routing

Flink CDC jobs with schema evolution enabled now keep sink schema progress and pending rows in
table-keyed state. The source protocol and operator topology also differ from the former local
coordinator and broadcast/union-state implementations. Checkpoints and savepoints from those
implementations are not supported upgrade inputs; there is no state migration adapter.
`--allowNonRestoredState` is not a safe migration strategy: retaining source offsets while dropping
schema progress or pending rows can lose data or interpret rows using the wrong schema.

Keep the previous job artifacts and a recoverable savepoint taken before upgrading for rollback.
Checkpoints written by the previous keyed-protocol version (including v0 split wrappers and the
legacy 7-state `SchemaOperator` layout) remain restorable when upgrading to this version. However,
new snapshots clear the seven legacy `SchemaOperator` list states and persist per-table protocol
state only in `schemaEvolutionProtocolState`, so checkpoints and savepoints written by this version
can only be restored by this version or newer; rolling back to an older SeaTunnel binary requires a
savepoint taken before the upgrade. Plan a controlled cutover using a new full snapshot into a
separate destination, validate schema and data, and then switch consumers. If reusing an existing
destination, reconcile its data and schema explicitly; do not simply discard the old state and
resume at the latest source offset.

Incremental source parallelism must be one, and Flink checkpointing must be enabled (Flink
streaming jobs with schema evolution enabled now fail fast at startup if checkpointing is
disabled). Sink parallelism remains available across tables, but each source table is assigned to
one Flink sink subtask. See
[Flink routing and recovery](../configuration/schema-evolution.md#flink-routing-and-recovery)
for connector requirements and the restrictions on shared physical destinations.

### Http sink: `array_mode = true` sends each row as a JSON object

- **Behavior change: the elements of the request body are JSON objects instead of strings**
  - **Description**: With `array_mode = true`, the Http sink added each serialized row to the request array as a string, so the body was `["{\"id\":1}","{\"id\":2}"]` instead of the documented JSON array of rows. It now sends `[{"id":1},{"id":2}]`. Every version since 2.3.11 sent the array of strings. `array_mode = false` is not affected.
  - **Impact**: An endpoint that rejected the old body with an error now accepts it. A receiver written for the old body, which decodes each element as a JSON string, now receives objects and has to be changed.
  - **Migration Guide**: No configuration change is needed. If a receiver decodes each array element from a string, change it to use the element directly.

### Cassandra: a NULL cell stays NULL

- **Affected jobs**: jobs that read NULL cells with the Cassandra source or write NULL values with
  the Cassandra sink.
- **Behavior change**: the source used to read a NULL `tinyint`, `smallint`, `int`, `bigint`,
  `float`, `double` or `boolean` as `0` or `false`, and a NULL `list`, `set` or `map` as empty. A
  NULL `decimal`, `varint`, `uuid`, `timeuuid`, `inet` or `blob` failed the job. The source now emits
  NULL for all of them. The sink now writes a NULL value as NULL, which replaces any value the target
  row already has in that column. It used to fail the job for most types and to write a NULL `inet` as
  `127.0.0.1`. A NULL in a primary key column now fails the job with the table and column name. For a
  `text`, `ascii`, `time` or `date` key this replaces a job that succeeded while losing rows. To do
  this, the sink reads the primary key of the target table from the driver schema metadata when it
  starts, and fails if it cannot read it.
- **Migration**: no configuration change is required. Transforms, sinks and queries that relied on
  `0`, `false` or an empty collection for a NULL cell must handle NULL, and a target column declared
  `NOT NULL` will now reject these rows. Filter out rows with a NULL key before the Cassandra sink.

### Cassandra sink: a row that cannot be written fails the job

- **Affected jobs**: jobs with the Cassandra sink, with either value of `async_write`.
- **Behavior change**: with `async_write = true`, the default, a write that Cassandra rejected or
  that timed out was only logged, and the job finished without the row. With `async_write = false`,
  the rows buffered for the next batch were sent only after the next checkpoint had completed, so a
  failure there made the job restore from that checkpoint and skip those rows. Now the sink writes
  the buffered rows and waits for the writes in flight at every checkpoint, after `batch_size` rows
  and when it closes, and a row that cannot be written fails the job with error `CASSANDRA-07`,
  the table name and the error of Cassandra.
- **Migration**: no configuration change is required. A job that finished while losing rows now
  fails; fix the rows or the table that Cassandra rejects, for example values above its mutation
  size limit. A restored job may write the rows since the last checkpoint again.

### RocketMQ sink: a message that cannot be sent fails the job

- **Affected jobs**: jobs with the RocketMQ sink and `producer.send.sync = false`, the default.
- **Behavior change**: a message that RocketMQ did not accept was only logged, and the job finished
  without it. Now the sink waits for the messages sent so far at every checkpoint and when it closes,
  and a failed message fails the job with error `ROCKETMQ-05`. At most 1000 messages per writer wait
  for an answer at the same time, so a fast source no longer runs into send timeouts.
  The answers `FLUSH_DISK_TIMEOUT`, `FLUSH_SLAVE_TIMEOUT` and `SLAVE_NOT_AVAILABLE`, which only brokers
  with synchronous flush or replication send, count as failed too.
- **Migration**: no configuration change is required. A job that finished while losing messages now
  fails; fix the cause that RocketMQ reports, for example a message above `max.message.size`. A
  restored job may send the messages since the last checkpoint again.

### Doris source: `case_sensitive = false` now lowercases a single-table `database`/`table`

- **Behavior change: a single-table Doris source configured with `case_sensitive = false` resolves the `database` and `table` names in lowercase**
  - **Description**: The `case_sensitive` option was introduced for the Doris source in 2.3.11, but the lowercase conversion was applied to an intermediate object that was then discarded, so the option never took effect and the configured spelling reached the query-plan requests unchanged. The conversion now applies to the table configuration the source actually uses. The option only affects a single table configured through `database` and `table`; `table_list` entries and the default (`true`) keep their behavior.
  - **Impact**: A job that sets `case_sensitive = false` with mixed-case names now resolves `TestDB.TestTable` to `testdb.testtable`. On a cluster whose name matching is case-sensitive this selects a different object, or the lookup fails. A saved checkpoint from an earlier version can also hold splits with the original mixed-case names: restored into a source that now keys its tables by the lowercase names, the reader fails with `the table 'TestDB.TestTable' cannot be found in table_list of job configuration` instead of reading the split.
  - **Migration Guide**: To keep the historical spelling, set `case_sensitive = true` or remove the option (the default is `true`). To keep using `case_sensitive = false`, restart the job from a new checkpoint after the upgrade instead of restoring an old one; saved splits are not rewritten, so an old mixed-case checkpoint cannot serve a job whose identifiers are now lowercase.

### Lance sink: BIGINT columns are created as int64

- **Behavior change: a `BIGINT` column in a dataset the Lance sink creates is Arrow `int64`**
  - **Description**: When the Lance sink created a dataset, it declared `BIGINT` columns as Arrow `int32` and wrote each value with `Number.intValue()`, so a value outside the signed 32-bit range was silently wrapped. For example, `3000000000` was stored as `-1294967296`, and the epoch millisecond `1739586083123` as `124328243`. The sink, and the catalog's `createTable`, now declare `BIGINT` as `int64` and store the value unchanged.
  - **Impact**: A dataset created by this version has an `int64` column where an earlier version created `int32`. A dataset that already exists keeps its column types, because the sink writes to the schema it finds, so its `int32` column still wraps large values.
  - **Migration Guide**: No configuration change is needed. If a consumer expects `int32` for these columns, update it to read `int64`. To store large values in a dataset created by an earlier version, recreate the dataset and write the rows again from the source.

### JDBC sink: `field_ide` converts case the same way under every locale

- **Behavior change: `field_ide` no longer follows the worker's default locale**
  - **Description**: The JDBC sink read `field_ide` and converted identifier case with the JVM default locale. Under a Turkish or Azerbaijani default locale, `i` and `I` convert to the dotted `İ` and the dotless `ı`: `UPPERCASE` turned `user_id` into `USER_İD`, `LOWERCASE` turned `USER_ID` into `user_ıd`, and a sink without `field_ide`, or with `ORIGINAL`, failed when its writer was created, with `No enum constant ...FieldIdeEnum.ORİGİNAL`. Both conversions now use `Locale.ROOT`.
  - **Impact**: Only workers whose default locale is Turkish or Azerbaijani. There, `UPPERCASE` and `LOWERCASE` now produce `USER_ID` and `user_id` where they produced `USER_İD` and `user_ıd`, and a sink without `field_ide`, or with `ORIGINAL`, now starts. Workers with any other default locale are unchanged.
  - **Migration Guide**: No configuration change is needed. On such a worker, if the sink created or wrote to tables or columns whose names contain `İ` or `ı` because of `field_ide`, rename them to the ASCII spelling before upgrading, or the sink will address different names.

### Databend: BINARY and VARBINARY columns are read and written as bytes

- **Behavior change: a Databend `BINARY` or `VARBINARY` column is `BYTES` in the job, and the sink writes a `BYTES` value as its bytes**
  - **Description**: `DatabendCatalog` mapped `BINARY` and `VARBINARY` columns to `TINYINT`, while the source passed on the hex text that databend-jdbc 0.3.7 returns for them, such as `00FF10`. The column is now `BYTES`, and the source decodes that text into the bytes. The sink bound a `BYTES` value with `setObject`, which the driver sends as the raw bytes and a `BINARY` column then parses as hex: the insert failed with `Illegal hex string` unless the bytes happened to be an even number of hex digits, and then they were stored as other bytes (the four bytes of the text `CAFE` became the two bytes `CA FE`). The sink now writes the hex text of the value.
  - **Impact**: A job that reads a Databend `BINARY` or `VARBINARY` column now emits `byte[]` values instead of hex strings in a `TINYINT` field. A sink table that SeaTunnel creates from such a source through `schema_save_mode` gets a bytes column, such as `VARBINARY` in Databend, instead of a `TINYINT` column. The sink writes an empty byte array as `NULL`, because the driver's batch insert loads an empty value as `NULL`. CDC mode is not changed. When the server setting `binary_output_format` is not `hex`, a job that reads such a column now stops with an error before reading any row. Outside CDC mode, a sink job that writes `BYTES` values with a `binary_format` other than `hex` in its `url` now stops when it starts.
  - **Migration Guide**: No configuration change is needed while the server setting `binary_output_format` is `hex`, the default. If the job stops because it is another value, add `session_settings=binary_output_format=hex` to the `url`. If a sink job stops because of `binary_format`, remove it from the `url` or set it to `hex`. If a downstream step expected the hex text, convert the bytes explicitly. A sink table that an earlier run already created with a `TINYINT` column keeps that type. Rows that an earlier version wrote from bytes that were hex digits hold other bytes; write them again from the source.

### Databend source: a DECIMAL column is read as DECIMAL instead of STRING

- **Behavior change: a Databend `DECIMAL(p, s)` column reaches the job as `DECIMAL(p, s)`**
  - **Description**: The Databend source takes every column type from `DatabendCatalog`. The catalog compared the type name the driver reports, such as `decimal(10, 2)`, with the bare name `DECIMAL`, so every decimal column fell back to `STRING` and its values were read as text. It now maps the column to `DECIMAL` with the column's own precision and scale. On a worker whose default locale is Turkish or Azerbaijani, `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `TIMESTAMP` and `BINARY` columns also fell back to `STRING`; they now get their mapped types there too.
  - **Impact**: A job that reads a Databend `DECIMAL` column now emits decimal values. A sink table that SeaTunnel creates through `schema_save_mode` gets a decimal column instead of a string column, and a transform or sink that expected a string now receives a decimal.
  - **Migration Guide**: No configuration change is needed. If a downstream step needs text, convert the column explicitly, for example `CAST(price AS STRING)` in the SQL transform. A sink table that an earlier run already created with a string column keeps that type.

### Databend Sink: the latest CDC event of a key is applied

- **Affected jobs**: Databend sinks in CDC mode (`conflict_key` set).
- **Behavior change**: an INSERT event for a key that already exists in the target table was ignored,
  so the row kept its old values. It now overwrites the row, the same as an update event. This
  includes a re-insert after a DELETE that `enable_delete = false` dropped, and a snapshot that runs
  again over an existing table. When events of one key from one writer reach the same merge, the latest
  now wins. Before, events within the same millisecond could leave an older value in the row, or
  remove a row that had been inserted again. The merge orders the events by `add_time`, which the
  writer takes from its clock in the local time zone of the JVM. When daylight saving time ends, the
  local times of one hour repeat, so in that hour an event can still lose to an older event of the
  same key in the same merge. This limit is not new; a JVM time zone without daylight saving time,
  such as UTC, does not have it. Events of one key from different writers are ordered only by the
  clocks of their workers.
- **Migration**: no configuration change is required. Jobs that relied on an INSERT leaving an
  existing row unchanged need to filter those events before the sink.

### JDBC source: a nullable key column is no longer chosen as the split key

- **Behavior change: the automatic split key selection skips nullable columns**
  - **Description**: Without `partition_column`, the JDBC source takes the split key from the primary key and then the unique indexes. Range and hash split conditions never match NULL (CockroachDB hash splits excepted), and a unique index can hold NULL values, so when a nullable key column was chosen and the table was split by it, the rows with NULL in it were read by no split and the job finished without an error. The automatic selection now skips nullable primary key and unique key columns, as the CDC sources do, and logs a WARN naming each skipped column.
  - **Impact**: A table that was split on a nullable primary key or unique key column is now split on the next NOT NULL key column, or read as one split if it has none, so all its rows are read, with less parallelism if it falls back to one split. Tables split on a NOT NULL primary key or unique key column, `query` sources without `partition_column`, and jobs that set `partition_column` are not affected. A job restored from a checkpoint keeps the splits it had already planned; the change applies to the tables it splits after the restore.
  - **Migration Guide**: No configuration change is needed. To read such a table in parallel again, declare the key column `NOT NULL`, or set `partition_column` to a column without NULL values. If a downstream table was loaded by an affected job, reload it to get the rows that were skipped.

### JDBC source: String hash chunks are capped at the explicit plugin parallelism

- **Behavior change: a hash chunk plan of a String split key is capped at the source `parallelism` by default**
  - **Affected component**: `seatunnel-connectors-v2/connector-jdbc` source, for a String split key whose dynamic split plan uses hash chunks.
  - **Description**: The dynamic splitter planned hash chunks from the approximate row count and `split.size` alone, so a large table with a String split key could plan dozens of chunks. A hash chunk predicate wraps the split column in a hash function, which no index can serve, so every chunk scans the whole table and the total scan cost grows linearly with the chunk count. The new `split.hash-shard-parallelism-cap` option defaults to `true` and caps the chunk count at the `parallelism` that the source plugin sets explicitly. The chunks keep residues `0..N-1` of the same modulus, so they remain a partition of the same rows and every reader still gets work.
  - **Impact**: A job that sets `parallelism` on the JDBC source and splits a String column by hash now plans at most `parallelism` chunks instead of the previous count, so each chunk reads more rows and the number of full-table scans is bounded by the reader count. Options, rows and the checkpoint split layout are unchanged. A source without plugin-level `parallelism` keeps the previous chunk count, because the effective reader count may then come from the `env` block, which the connector cannot observe.
  - **Migration Guide**: No configuration change is needed. Set `split.hash-shard-parallelism-cap = false` to keep the previous chunk count, or index a numeric column and use it as `partition_column` so the chunks are index-served instead of hash chunks. A job restored from a checkpoint keeps the splits that were already planned and only caps the tables it splits after the restore.

### JDBC Sink: fail safely after losing uncommitted work

- **Affected jobs**: non-XA JDBC sinks with checkpointing enabled and a manual-commit connection
  (`auto_commit = false`, or Oracle, which always uses manual commit).
- **Behavior change**: if flushed but uncommitted work is lost through connection replacement or
  transaction rollback, the sink refuses the commit so the job can recover from the last successful
  checkpoint. A failed flush is not retried while earlier flushed work is pending. In multi-table
  row-error handling, a rollback that discards another table's work also prevents further commits.
  A commit exception also prevents further commits by the failed writer and, when flushed work is
  pending, by all writers sharing its transaction. Commit exceptions remain system errors even with
  SQLState class `22` or `23`; retrying only the commit cannot replay a rolled-back transaction.
  Previously, these paths could complete a checkpoint with records missing.
- **Migration**: no configuration or checkpoint-format migration is required. Affected jobs may
  restart instead of retrying a batch locally or continuing after a row error. Auto-commit connections,
  jobs without checkpointing, and XA writers retain their existing behavior.

### JDBC Sink: row-level errors route only the failing rows of a batch

- **Affected jobs**: non-XA JDBC sinks with `sink_error_handler` (or the global `error_handler`) and a
  manual-commit connection (`auto_commit = false`, or Oracle, which always uses manual commit), when
  the JDBC driver supports savepoints or checkpointing is disabled.
- **Behavior change**: when a batch fails with a row-level error (SQLState class `22` or `23`), the
  sink rolls the batch back and writes its rows again one by one. Only the rows that fail on their own
  reach the error handler; the other rows of the batch are written to the target table. Previously
  every row of the failed batch was handed to the error handler and none of them was written. With
  checkpointing, a rollback to the latest savepoint now succeeds after two or more flushed batches;
  previously it could fail with "no such savepoint" (for example in SQLite and PostgreSQL), and the
  row error failed the job. In a multi-table sink, the tables that share a connection now also share
  this savepoint, so a row error is still handled after another table moved the savepoint or
  committed the transaction, and the rollback no longer discards a batch that another table flushed.
- **Migration**: no configuration change is required. Error tables and logs now hold only the failing
  rows, so a process that backfilled the valid rows of a failed batch from the error table no longer
  needs to. Auto-commit connections, drivers without savepoint support while checkpointing is enabled,
  single-row batches, and jobs without an error handler keep their existing behavior.

### GraphQL connector: a response with GraphQL errors fails the job

- **Behavior change: the GraphQL sink and the HTTP query mode of the GraphQL source fail when the server reports errors**
  - **Description**: GraphQL servers usually answer a rejected query or mutation with HTTP 200 and an `errors` array. The sink only checked the status code, and for a status other than 200 it only logged the response, so a rejected mutation was dropped and the job finished. The source read such a response as if it were data, so a rejected query produced no rows. Both now fail with the server's errors in the message, and the sink also fails on a status other than 200. Date and time fields are now sent as ISO 8601 strings; before, they were sent as nested JSON objects on Java 11 and the write failed on Java 17. When `variables` is not set, an empty object is now sent instead of the string `"{}"`, which servers reject; before, a sink without `variables` failed on every row.
  - **Impact**: A job whose requests the server rejects now fails instead of finishing with missing rows. This includes a source response with both `data` and a non-empty `errors` array, which was read as rows with `null` in the fields that failed: it now fails the job, and there is no option to keep the old behavior. In the streaming HTTP query mode, one poll answered with errors now fails the task, where before that poll produced no rows and polling went on. Subscription mode is unchanged.
  - **Migration Guide**: No configuration change is needed. If a job starts failing, the error message shows what the server rejected. Fix the query, the mutation, the variable types or the permissions on the server; for example, Hasura expects `float8` for a PostgreSQL `double precision` column, not `Float`.

### GraphQL sink preserves explicit nulls in mutation variables

The sink previously omitted variables and nested input fields whose value was `null`. It now sends them as JSON `null`. With `valueCover = true`, a configured variable still takes precedence over the row field.

For a mutation that declares `$name: String = "guest"`, a row with `name = null` now passes `null` to the resolver. Previously the server used `"guest"`. If the mutation declares a non-null variable such as `$name: String! = "guest"`, the server rejects an explicit `null` and the job fails.

To use the server default, keep the declaration in the mutation and omit `name` from both the sink input and the `variables` configuration. For example, if the input contains `id` and `name`, add `Filter { exclude_fields = ["name"] }` before the sink to use the default for every row.

### Lance sink: TIMESTAMP values keep their microseconds

- **Behavior change: a `TIMESTAMP` written by the Lance sink keeps the digits below the millisecond**
  - **Description**: The Lance sink declares a `TIMESTAMP` column with microsecond precision, as documented, but `BaseTypeWriter.convertToEpochMicro` converted `LocalDateTime` and `java.sql.Timestamp` values through milliseconds, so every stored value ended in `000` microseconds. Values are now converted from the instant directly.
  - **Impact**: For the same input, a newly written value can differ from one written by an earlier version in its last three microsecond digits. Rows already in a dataset are not rewritten, so one dataset can hold both. Millisecond columns, and values with no digits below the millisecond, are unchanged.
  - **Migration Guide**: No configuration change is needed. If a consumer compares or deduplicates new rows against rows written by an earlier version, compare at millisecond precision, or rewrite the older rows from the source.

### JDBC MySQL: DATETIME writes preserve local date/time fields

The MySQL JDBC sink now binds SeaTunnel `TIMESTAMP` (`LocalDateTime`) directly instead of converting it through `java.sql.Timestamp`. With different worker JVM and JDBC connection time zones, affected versions could shift `DATETIME` values or reject valid boundary values. Writes now preserve the local fields and the fractional seconds supported by the target column. The `DATETIME` source mapping and `TIMESTAMP_TZ` handling are unchanged.

Remove any manual offset used to compensate for this defect. Existing stored values are not changed automatically; verify them against the original source before correcting or reloading them. No new configuration is required.

### Doris and StarRocks sources: a null MAP or ROW column no longer reads as an empty map or fails the job

- **Behavior change: a null complex cell from an Arrow stream now reads as `null`**
  - **Description**: `ArrowToSeatunnelRowReader`, which the Doris and StarRocks sources read with, sends a MAP column to `MapConverter` and a ROW column to `StructConverter`. Neither checked the Arrow validity bit in the path that converts element types, so a null MAP cell was returned as an empty map and a null ROW cell ended the read with `NullPointerException: Cannot invoke "java.util.Map.entrySet()" because "valueMap" is null`. Both now return `null`, the same as `ListConverter`, `LargeListConverter` and `FixedSizeListConverter`, which have guarded this since the Arrow reader was added.
  - **Impact**: A nullable MAP column now yields `null` for a row that holds no map, where it previously yielded an empty map. A row that holds a genuinely empty map still yields an empty map, so absent and empty are no longer the same value. A nullable ROW column is now read instead of failing the whole split.
  - **Migration Guide**: Consumers that treated the previous empty map as "no value" need no change. A consumer that assumed every row carries a non-null map must handle `null` for that column.

### Zeta SQL: FORMATDATETIME uses a fixed English locale

- **Behavior change: the output of `FORMATDATETIME` no longer follows the worker's default locale**
  - **Description**: `FORMATDATETIME` built its formatter with `DateTimeFormatter.ofPattern(format)`, which captures the JVM default locale. Any pattern letter that renders text rather than digits (`MMM`, `MMMM`, `LLLL`, `EEE`, `EEEE`, `ccc`, `a`, `G`, `QQQ`, `QQQQ`) was therefore translated into the language of whichever worker ran the transform, so the same job wrote `23 Oct 2026` on one worker and `23 Eki 2026` on another. `DAYNAME` and `MONTHNAME` were never affected, because they pin English, so the two disagreed on the same row. It now uses the same `Locale.ENGLISH` formatter as `FROM_UNIXTIME`, which the entry "FROM_UNIXTIME and UNIX_TIMESTAMP text patterns use English locale" below describes.
  - **Impact on text**: On a worker whose default locale is English, text output is unchanged. On a worker with a non-English default locale, these names change from the local language to English, and are now stable across workers and environments.
  - **Impact on the localised week fields**: the formatter locale also selects the week rules, through `WeekFields.of(locale)`, so the week based year `Y`, the week of year `w`, the week of month `W` and the numeric day of week `e` and `c` now follow the English rules on every worker: the week starts on Sunday, and one day is enough to make the first week. These patterns produce digits, so a numeric result is not by itself evidence that a pattern was unaffected. An English language regional default is not interchangeable either, because `en-GB` starts the week on Monday and requires 4 days. The same week rules apply to `FROM_UNIXTIME`, which uses the same formatter. Measured for `2021-01-01`, a Friday:

    | pattern | was, `en-US` | was, `en-GB` | was, `de-DE` | was, `tr-TR` | was, `ja-JP` | now, every worker |
    | --- | --- | --- | --- | --- | --- | --- |
    | `YYYY` | `2021` | `2020` | `2020` | `2021` | `2021` | `2021` |
    | `ww` | `01` | `53` | `53` | `01` | `01` | `01` |
    | `W` | `1` | `0` | `0` | `1` | `1` | `1` |
    | `e` | `6` | `5` | `5` | `5` | `6` | `6` |

  - **Unaffected**: patterns built only from fields that are not locale dependent keep their previous output on every worker, including `y`, `M`, `d`, `H`, `m`, `s`, `S` and the day of year `D`, so an ordinary pattern such as `yyyy-MM-dd HH:mm:ss` is unchanged. Every pattern in `ZetaDateTimeFormat` is made only of such fields and is unchanged.
  - **Migration Guide**: No configuration change is needed. If a downstream consumer relied on localised month or weekday text from a non-English worker, translate it downstream, since that text was never reproducible across workers. If a job keyed rows on `Y`, `w`, `W`, `e` or `c` and has to keep the ISO week numbering it got from a Monday based worker, compute that week upstream of the transform and pass it in as its own column, because `FORMATDATETIME` and `FROM_UNIXTIME` no longer take the week rules from the worker.

### ORC sink: a decimal that does not fit the target column now fails instead of being written as NULL

- **Behavior change: an out-of-range `DECIMAL` fails the write rather than silently becoming `NULL`**
  - **Affected component**: `seatunnel-connectors-v2`, `connector-file-base`, `OrcWriteStrategy`
  - **Description**: The ORC sink converted a `BigDecimal` with
    `decimalColumnVector.set(row, HiveDecimal.create(value))`. Both halves of that return `null`
    rather than reporting an error: `HiveDecimal.create` returns `null` above ORC's maximum
    precision of 38, and `DecimalColumnVector.set` internally calls `enforcePrecisionScale`, which
    returns `null` when the value does not fit the precision and scale the column actually
    declares. Neither result was checked, so the row was written with the value replaced by
    `NULL`, with no exception, no warning and no log line. The conversion now reports a failure
    naming the value and the target column.
  - **Impact**: A job that silently dropped values now fails at the offending row. The reachable
    case is a value merely wider than its declared column, which arises from a narrow or inferred
    JDBC precision, a sampled schema, a schema-less source, or a SQL transform that multiplies
    decimals. In-range values are unaffected and are written exactly as before.
  - **Consistency with the Parquet sink**: the Parquet sink in the same module already refused the
    same overflow loudly, with `AvroTypeException: Cannot encode decimal with precision 39 as max
    precision 38`. The two sinks no longer disagree about whether losing a value is acceptable.
  - **Unchanged**: a declared precision above 38 was already rejected when the schema was built,
    so this entry is about VALUES rather than DECLARATIONS. No option, schema or file layout
    changes.
  - **Still rounded, not failed**: `enforcePrecisionScale` rounds fractional digits beyond the
    declared scale rather than rejecting them, so `1.239` written into a `decimal(10,2)` column is
    still stored as `1.24` (HALF_UP), exactly as before this change. Only an integer part that does
    not fit the declared precision, or a value above ORC's maximum precision of 38, now fails.
  - **Migration Guide**: Widen the declared precision or scale so the value fits, or round the
    value before it reaches the sink. To find affected rows before upgrading, compare the written
    ORC data against the source for unexpected `NULL` decimals.

### Doris sink: `TIMESTAMP_TZ` converts to the Doris session timezone

- **Behavior change: Doris sink stores `TIMESTAMP_TZ` as timezone-adjusted wall-clock `DATETIME`**
  - **Affected component**: `seatunnel-connectors-v2/connector-doris`
  - **Description**: `TIMESTAMP_TZ` values are converted to the effective Doris target timezone before being stored as `DATETIME`. Set `sink.datetime-timezone` to choose that target timezone explicitly; if it is unset, SeaTunnel uses the JVM default timezone. For example, with `sink.datetime-timezone = "Asia/Shanghai"`, `2024-01-01T03:00:00+09:00` is stored as `2024-01-01 02:00:00`.
  - **Impact**: Before this change, the Doris sink followed the v3.0.0 downgrade contract and dropped the timezone offset while keeping the wall-clock digits unchanged. Stored `DATETIME` values for the same `TIMESTAMP_TZ` input can differ when the JVM default zone differs from the Doris session zone, or when `sink.datetime-timezone` is set explicitly. When the option is unset and the table has `TIMESTAMP_TZ` columns, the writer logs a warning.
  - **Migration Guide**: Set `sink.datetime-timezone` to the Doris session zone. Verify existing stored data if the JVM default zone and Doris session zone differed. (#11524)

### Socket connector: connections now have a 10-second connect timeout by default

- **Behavior change: `connect_timeout_ms` defaults to 10000 instead of leaving the wait to the operating system**
  - **Description**: The Socket source and sink used to establish a TCP connection with no application-level timeout (`connect(address, 0)` for the source, `new Socket(host, port)` for the sink). A peer that was unreachable, stopped responding, or silently dropped the SYN blocked the connector thread until the OS TCP timeout expired. Both now default to a 10-second connect bound.
  - **Impact**: Jobs whose target took longer than 10 seconds to accept a connection now fail at startup or on reconnect where they previously succeeded after a longer OS-managed wait. This applies to existing configurations that do not set the option. The source's blocking read behaviour is unchanged: `read_timeout_ms` defaults to `0`, so an idle stream is not treated as a failure.
  - **Migration Guide**: Set `connect_timeout_ms = 0` on the source or sink to restore the previous OS-governed behaviour, or raise the value above 10000 for a legitimately slow peer. `read_timeout_ms` is source-only; it has no effect on the sink, which never reads from its socket.

### Zeta: runtime metric counters restart from zero after a pipeline failover restore

- **Behavior change: runtime counters no longer accumulate values from a failed pipeline attempt**
  - **Description**: When the Zeta engine restores a pipeline after a worker failover (or retries it after a failure), the new attempt's runtime counters (`SourceReceivedCount`, `SinkWriteCount`, queue metrics) now start from zero. Previously the replacement attempt continued from the failed attempt's values, because task locations are stable across retries and the new attempt's counters were seeded from the shared metrics store, so finished-job metrics could include work already done and canceled by earlier attempts.
  - **Impact**: For batch jobs this removes over-counted finished-job metrics. For streaming jobs resumed after a failover, reported totals now restart at the new attempt's values instead of continuing the pre-failure totals; external dashboards or alerts that aggregate these counters must not read the reset as data loss. The reset is best effort: a worker report already in flight during the restore can still carry a stale value for at most a millisecond-scale window.
  - **Migration Guide**: No action is required for correctness. If you need lifetime totals that survive failovers, accumulate them outside the running job, for example from the stored metrics of finished jobs in the job history.

### Zeta: slot allocation strategy state is scoped per job

- **Behavior change: the deprecated `getWorkerAssignedSlots()` / `setWorkerAssignedSlots()` accessors of `SlotRatioStrategy` and `SystemLoadStrategy` no longer expose the engine's live allocation counters**
  - **Description**: The engine used to keep a single shared slot-counter map per strategy and replace it every time a job started applying for resources, so one job's allocation round discarded the in-flight counters of every other job. Each strategy now keeps one counter map per job, keyed by job ID, and a reset drops only the counters of the supplied job. The deprecated accessors are still present for binary compatibility, but they describe the legacy unscoped bookkeeping only: the getter returns the exact map installed through the setter (the first direct `selectWorker(List)` call installs an empty map, before that the getter returns `null`), and the unscoped `selectWorker(List)` entry point still reads and updates that map. Engine allocations are recorded in the per-job maps, not in it. The setter keeps installing the caller's map reference rather than a copy, so updates through that reference keep driving the unscoped path.
  - **Impact**: Extensions or diagnostics that read `getWorkerAssignedSlots()` to observe the master's live slot placement no longer see it: the value contains only what the caller installed, or what direct `selectWorker(List)` calls recorded. It cannot replace or inspect a running job's state. A pipeline restore still resets the whole job's counters, including the provisional counters of the job's other pipelines; that whole-job contract is intentional and unchanged.
  - **Migration Guide**: No source or configuration change is required for existing jobs, and `SlotAllocationStrategy` implementations keep working because the job-aware methods are defaults. Code that needs job-aware placement must call `selectWorker(List, long jobId)` with the job ID and `resetJobState(long)` (or `ResourceManager.resetSlotAllocationState(long)`) to drop a job's counters. No per-job inspection API is supplied; do not use the deprecated accessors to observe engine placement. No wire-format or checkpoint-format migration is required.

### Kafka and Doris sinks commit through the aggregated committer

- **Behavior change: the transactions of a restored checkpoint are committed again, or the restore fails**
  - **Affected component**: Kafka sink (`semantics = EXACTLY_ONCE`) and Doris sink (`sink.enable-2pc = true`). Both sinks now return their committer from `createAggregatedCommitter()` instead of `createCommitter()`, with `KafkaAggregatedCommitInfo` and the new `DorisAggregatedCommitInfo` as aggregated commit info. The fourth type parameter of `DorisSink` changes from `DorisCommitInfo` to `DorisAggregatedCommitInfo`. On Flink and Spark the commit also runs through the aggregated committer now.
  - **Description**: These sinks committed a checkpoint's transactions from task memory. When that commit failed, or the task stopped before it ran, the restored job continued after the checkpoint and the transactions were never committed, so their rows were lost. Each checkpoint now stores the commit information, and a restore from it on the Zeta engine, automatic or with `-r`, commits those transactions again.
  - **Impact**: A transaction that the external system already committed counts as committed, so rows stay exactly once. An aborted, timed out (Kafka) or cancelled (Doris) transaction now fails the restore instead of continuing without its rows. A transaction that the system no longer knows (Kafka: transactional id expired; Doris: not found) also fails the restore, because the system can no longer tell whether it was committed or aborted, so restoring a checkpoint older than that fails. On Zeta, a checkpoint written before this change restores with nothing to commit again, and a job plan stored by 3.1.0 still loads.
  - **Flink**: On Flink 1.13 to 1.18 both sinks still commit in each sink subtask, with the same operators as in 3.1.0. A Kafka job restores directly from a savepoint taken with 3.1.0 on Flink 1.13 or 1.15 when the parallelism is unchanged. If the transactions of the savepoint are still pending, the restored job commits them.
  - **Migration Guide**: No configuration change. For Kafka, keep `transaction.timeout.ms` longer than a restore or an upgrade can take, so the transaction of the restored checkpoint is still open when it is committed again. If a restore fails because a transaction is no longer known, check the rows in Kafka or Doris and start the job without that checkpoint.

### JSON format: `ARRAY` and `MAP` columns reject values of the wrong container type

When a field is declared as `ARRAY`, a JSON value that is not an array (a string, a number, a boolean or an object) previously produced an empty array `[]`, or an array holding `null` for every member of the object, without any warning. When a field is declared as `MAP`, a JSON value that is not an object silently produced an empty map `{}`. Both happened with `ignore-parse-errors` disabled as well as enabled.

Such a value now causes a parse error that identifies the field and the expected container type; with `ignore-parse-errors = true` only that container value is set to `null`, and every other value of the row is kept. The same holds for a wrong container type nested inside an array or a map: only the offending nested value becomes `null` while its siblings and the enclosing container are retained, and empty arrays and objects of the declared container type, `null` and missing values, and the conversion of elements and keys are unchanged. To migrate, provide an actual JSON array for an `ARRAY` field and an actual JSON object for a `MAP` field, or set `ignore-parse-errors = true` so that malformed container values become `null` instead of failing the job.

The same strictness applies wherever the shared JSON-to-row conversion is used without ignoring parse errors: the `JsonPath` transform (column `dest_type`), the `Python` transform (declared output columns and their declared types) and the Assert sink's `equals_to` check for `ARRAY` and `MAP` values. These callers do not consult the JSON format's `ignore-parse-errors` option, so that switch does not apply to them: a value that does not match the declared `ARRAY` or `MAP` type still fails there, while the existing plugin-specific error-handling behavior of those transforms is unchanged.

### JDBC Dameng: NVARCHAR and NVARCHAR2 report their declared length

- **Schema change: the Dameng catalog reports `NVARCHAR(n)` and `NVARCHAR2(n)` with length n instead of the byte length**
  - **Description**: `NVARCHAR(n)` and `NVARCHAR2(n)` hold n characters, but the catalog took the length from `ALL_TAB_COLUMNS.DATA_LENGTH`, which counts bytes: 2n on a GB18030 database and 4n on a UTF-8 database, whatever `LENGTH_IN_CHAR` is set to. `NVARCHAR(10)` was therefore reported as `NVARCHAR(20)` or `NVARCHAR(40)`. The length now comes from `SYS.SYSCOLUMNS.LENGTH$`, the declared length.
  - **Impact**: The source type of these columns changes, for example from `NVARCHAR(20)` to `NVARCHAR(10)`, and the column length used for sink auto-create is halved (GB18030) or quartered (UTF-8), for example a MySQL sink gets `VARCHAR(40)` instead of `VARCHAR(80)` for `NVARCHAR(10)`. Each new column still holds every value of the source column, because the length is counted in characters. Tables that already exist downstream are not altered. `CHAR`, `VARCHAR`, `VARCHAR2` and `NCHAR` columns are not affected.
  - **Migration Guide**: No change is needed. Jobs that rely on the wider auto-created columns, for example to write longer values from another source into the same table, should create the sink table themselves.

### Iceberg sink: ordered publication and checkpoint replay

- **Description**: For upsert or CDC on format versions 2 and 3, a writer rotation from a schema change or `flush_row_size` can produce several ordered snapshots. Later equality deletes then apply to earlier writer generations. Ordinary and restore commits both check publication by file payload on the configured branch. For legacy snapshots without fingerprints, the sink checks file identities in matching snapshot manifests instead of treating a checkpoint number or group index as proof.
- **Impact**: Readers may observe a prefix of a split checkpoint. Append-only checkpoints still use one snapshot. Fresh commits can read legacy manifests when checkpoint numbers are reused. A partial file match or manifest-read error fails the commit with table, branch and checkpoint context.
- **Migration Guide**: Keep the required snapshots, manifests and pending data/delete files until the checkpoint is no longer recoverable. On a partial-match error, inspect the named branch and checkpoint against the pending files before retrying. Recover from a checkpoint with complete publication evidence or reconcile the target before restarting. Avoid removing a matching snapshot or manually replaying part of the payload to bypass the check. Zeta and Flink 1.20 can pass recovered committables to these checks, while Flink 1.13 and 1.15 discard them. See the Iceberg sink's replay guidance.

### File sink: XML applies `date_format`, `datetime_format` and `time_format`

- **Behavior change: the XML writer of the file sinks formats DATE, TIME and TIMESTAMP values with the configured formats**
  - **Description**: With `file_format_type = "xml"`, DATE, TIME and TIMESTAMP values were written with Java `toString()`, ignoring `date_format`, `datetime_format` and `time_format`. Timestamps came out as `2026-01-02T10:13:45.123`, and as `2026-01-02T10:13` when the seconds were zero, so a file could mix several layouts and could not be read back with a single `datetime_format`. They are now formatted with the configured options, like the CSV, Text and Excel writers.
  - **Impact**: With the defaults, timestamps are written as `yyyy-MM-dd HH:mm:ss` (a space instead of `T`, fractional seconds dropped) and times as `HH:mm:ss`. Readers that expect the previous ISO layout must be adjusted.
  - **Migration Guide**: To keep an ISO layout, set `datetime_format` on the sink, for example `YYYY_MM_DD_HH_MM_SS_ISO8601` (`yyyy-MM-dd'T'HH:mm:ss`) or `YYYY_MM_DD_HH_MM_SS_SSS_ISO8601` (`yyyy-MM-dd'T'HH:mm:ss.SSS`) to keep milliseconds, and read the files with the matching source `datetime_format`.

### CSV file sinks quote ARRAY, MAP and ROW columns

- **Affected component**: file sinks with `file_format_type = "csv"`.
- **Description**: An ARRAY, MAP or ROW value that contains the field delimiter, a quote or a line break is now quoted, and quotes inside it are doubled. Previously it was written as is, so the columns after it shifted when the file was read. Other values and `csv_string_quote_mode = "NONE"` are unchanged.
- **Migration**: No configuration change is needed. Tools that split lines on the delimiter without parsing quotes need a CSV parser for these columns. Files written before the upgrade are read as before; write the affected rows again to correct them.

### Conditional option rules use AND-before-OR precedence

SeaTunnel uses `Condition` to validate conditional option rules and to describe them in the Zeta REST API and metadata export CLI. The deprecated public `Expression` class, constructor, factories, getters and validator method from 3.1.0 remain available to existing plugin jars.

On upgrade, the runtime flattens a legacy expression into a chain of conditions and evaluates AND before OR. This applies to precompiled plugins too. For example, 3.1.0 evaluated `A.and(B).or(C)` as `A && (B || C)`. It now means `(A && B) || C`. With A and B false and C true, the required option is enforced. Group boundaries inside a chain of legacy expression nodes also disappear. If your rule depends on grouping, rewrite it explicitly, for example `A && (B || C)` as `(A && B) || (A && C)`.

New rules can pass a trigger to `conditional(trigger, requiredOptions...)` or `conditionalRule(trigger, nestedRule)`. Declare the referenced options first and read the trigger with `getCondition()`. Legacy `getExpression()` returns a detached view with one outer node per OR alternative. Each node holds its AND conditions. To change a rule, construct it with the new trigger.

```java
Condition<?> trigger = Condition.of(MODE, "snapshot").or(REPLAY, true);
OptionRule rule = OptionRule.builder()
        .optional(MODE, REPLAY)
        .conditional(trigger, START_TIME)
        .conditionalRule(trigger, OptionRule.builder().bundled(USERNAME, PASSWORD).build())
        .build();
```

Tools that consume validation messages or metadata should expect AND-before-OR grouping in the rendered text. In a conditional rule's exported trigger tree, follow `operator` and `next` on the expression nodes. Each node's `condition` describes one predicate.

`Condition.equals` and `hashCode` include each node's `ConditionExtension`. Factories that need equivalent rules to compare equal can reuse an extension instance or give it value-based `equals` and `hashCode` implementations.

### Native CLI help exit code

`seatunnel.sh -h` now exits with `0` instead of `234`.
Update scripts that recognize native help by exit code `234`. The Spark/Flink Java launcher
protocol still uses `234`; its wrapper scripts continue to translate help to exit `0`.

### CDC: nullable columns are no longer used as the snapshot split column

- **Behavior change: JDBC-based CDC sources (MySQL, PostgreSQL, Oracle, SQL Server, DB2) no longer split the snapshot on a nullable column**
  - **Description**: For a table without a primary key, the snapshot split column was taken from a unique key even when that column was nullable. Rows with NULL in it matched no snapshot chunk and were silently skipped. A nullable column is now skipped, whether it comes from a unique key, from `snapshotSplitColumn` or from a primary key configured in `table-names-config.primaryKeys`; if no non-nullable key column remains, the table is read as a single split. Nullability is read from the database metadata.
  - **Impact**: Such tables are now read completely, but with one snapshot split instead of several. With `exactly_once = true`, a table whose only key is a nullable unique key, or a nullable column configured in `table-names-config.primaryKeys`, now fails at startup with `Exactly once is enabled, but not found non-nullable primary key or unique key for table ...` instead of running and losing rows. This also applies to an existing job whose configured `primaryKeys` column is nullable in the database but holds no NULLs.
  - **Migration Guide**: Declare a NOT NULL unique column, or configure `table-names-config.primaryKeys` / `snapshotSplitColumn` with a non-nullable column, to keep parallel snapshot reading. For `exactly_once = true`, add a primary key or a non-nullable unique key to the table, or make the configured `primaryKeys` column NOT NULL in the database.

### PostgreSQL CDC pgoutput Schema

- **Behavior change**: For streaming jobs using `decoding.plugin.name = "pgoutput"`, columns not published by the PostgreSQL publication are excluded from the source schema. This includes generated columns before PostgreSQL 18, virtual generated columns, and columns omitted by a publication column list. Snapshot-only jobs and other decoding plugins are unchanged.
- **Impact**: On the next job start or restore, snapshots and auto-created sink tables no longer include unpublished non-key columns. Existing sinks and downstream consumers that expect them may need schema or mapping changes; previously, streamed updates could write NULL into those columns or fail on a schema mismatch. If a required primary key column is unpublished, including in an INSERT-only publication, startup now fails instead of retaining the column and streaming NULL keys.
- **Migration Guide**: Check the publication and downstream schema before upgrading. On PostgreSQL 18, a publication with `publish_generated_columns = stored` can retain stored generated columns; virtual generated columns remain unpublished. For a column-list publication, include every required primary key column (including configured `table-names-config.primaryKeys`) and all other required columns. PostgreSQL also requires replica identity columns when publishing UPDATE/DELETE. Update sink schemas and downstream mappings to omit other unpublished columns; publications without an explicit column list still follow the generated-column rules.

### PostgreSQL CDC: ADD COLUMN of user-defined enum and range types

- **Behavior change**: With `decoding.plugin.name = "pgoutput"` and schema changes enabled, an added column of a user-defined enum, range or multirange type carries the type name from `format_type(oid, NULL)`: quoted when needed and schema-qualified when the type's schema is not on the source connection's `search_path`. Previously the bare `pg_type.typname` was sent downstream.
- **Impact**: A PostgreSQL JDBC sink now runs, for example, `ALTER TABLE ... ADD c inv.mood` instead of `ADD c mood`. A job whose sink resolved the bare name to a same-named type in another schema now fails in the sink. If the column type names cannot be read from the source `pg_type`, the job fails with `POSTGRES-05`.
- **Migration Guide**: Before upgrading, create each user-defined type used by added columns in the sink database under the same schema as on the source.

### Markdown file source `child_ids` array

The Markdown file source now declares `child_ids` as `ARRAY<STRING>` and emits a `String[]` for every row. Previously, it declared `STRING`, emitted comma-separated IDs for parents, and used `null` for leaves. Update downstream schemas and consumers to read an array; leaves now contain an empty array. The element IDs, types, page numbers, and position indexes retain their existing formats.

### FTP connector: control connection replies are now bounded by a 60 second timeout

- **Behavior change: the FTP source and sink stop waiting for a control-connection reply after 60 seconds**
  - **Description**: The FTP file system created its client and called `connect(host, port)` without setting a read timeout. The underlying client's read timeout defaults to `0`, which means wait indefinitely, so a server that accepted the TCP connection but never sent a reply — a stalled server, or a connection accepted by a firewall or load balancer that is silently dropping traffic — left the calling thread blocked forever. The new `control_timeout` option bounds every reply read on the control connection, including the greeting, the login exchange and the per-command replies that precede a transfer, and defaults to 60000 ms. It applies to both the source and the sink.
  - **Impact**: Jobs against a server that is reachable but does not answer the control channel now fail with a timeout instead of hanging. A job that previously stayed in `RUNNING` with no progress and no error now fails with the `SocketTimeoutException` raised by the underlying client, which reports the read that timed out but not the FTP host and port. Connections that answer within 60 seconds are unaffected. This option bounds control-channel replies only: the TCP connect is not covered, and neither is the data connection, so a host that silently drops the initial SYN, or a transfer that stalls after it has started, is not bounded by this option.
  - **Migration Guide**: No action is required. If a server legitimately needs more than 60 seconds to answer a control command, for example on a slow link, raise `control_timeout` on the connector. Set it to `0` to restore the previous wait-indefinitely behavior. Note that the upper bound applies per reply, so a sink that uploads a large file and whose server post-processes it can wait longer than 60 seconds for the final `226 Transfer complete`; raise `control_timeout` for such servers.

### Runtime Requirements

- **Breaking Change: Minimum Java runtime raised from Java 8 to Java 11**
  - **Affected component**: every module — the whole distribution, the Zeta engine, all connectors, and the published Docker image
  - **Description**: The build now targets Java 11 (`maven.compiler.source` and `maven.compiler.target` are `11`), so every published jar contains class file version 55. GitHub CI compiles and tests on JDK 17 against this Java 11 baseline, and the published Docker image moved from `seatunnelhub/openjdk:8u342` to `eclipse-temurin:11-jdk`, keeping a full JDK rather than a JRE so `jps`/`jstack`/`jmap` stay available for diagnosing a running node.
  - **Impact**:
    - A Java 8 JVM can no longer load SeaTunnel classes. Startup fails with `java.lang.UnsupportedClassVersionError: ... has been compiled by a more recent version of the Java Runtime (class file version 55.0)`. This applies to the client, to the Zeta master and worker nodes, and to any process that loads connector jars.
    - **Flink**: the JobManager and TaskManager JVMs load SeaTunnel connector classes, so the whole Flink cluster must run Java 11 or later, not just the submitting client. Flink supports Java 11 from 1.13 onward, and the official Flink images publish `-java11` tags.
    - **Spark**: the driver and executor JVMs load SeaTunnel connector classes, so the whole Spark cluster must run Java 11 or later. Spark only gained official Java 11 support in Spark 3.0 (SPARK-24417). Spark 2.4 does still start under Java 11, but it logs illegal reflective access warnings and puts an old commons-lang3 on the classpath that some connectors trip over, so Spark 3.x is strongly recommended.
    - Third-party connectors that are themselves compiled for Java 8 keep working. A Java 11 JVM loads older class files without changes, so only the JVM version matters, not the bytecode level of your own jars.
  - **Migration Guide**:
    1. Upgrade the JVM to Java 11 or Java 17 on every node that runs SeaTunnel code: the client, the Zeta master and workers, and the Flink or Spark cluster you submit to.
    2. If you submit to Flink, move the cluster onto an image or deployment that runs Java 11 or later.
    3. If you submit to Spark 2.4, upgrade to Spark 3.x running on Java 11 or later. There is no Spark 2.x release that supports Java 11.
    4. If you customized `${SEATUNNEL_HOME}/config/jvm_options` (or the client, master and worker variants), check your additions for flags that Java 11 removed, such as `-XX:+UseConcMarkSweepGC` or `-XX:MaxPermSize`, because the JVM refuses to start on an unrecognized flag. The options shipped by default are already Java 11 compatible.
    5. You do not have to copy the new JDK module flags into a preserved config directory. `seatunnel.sh` and `seatunnel-cluster.sh` append the mandatory `--add-opens`/`--add-exports` flags (`java.base/java.lang`, `java.net`, `java.nio`, `java.util`, `sun.nio.ch`, and `java.security.jgss/sun.security.krb5`) themselves and skip any your `jvm_*_options` already carries, so an in-place upgrade that keeps an old `config/` directory (a mounted Docker volume or a Kubernetes ConfigMap) still starts with them. The same scripts stop with an explicit `SeaTunnel requires Java 11 or newer` message when the detected JVM is older, instead of the raw `Unrecognized option` error a Java 8 launcher would print.

### Application Mode internal API changes

- `ResourceManagerFactory` is now a single concrete class. Its no-argument constructor selects the
  standalone manager, while the four-argument constructor creates an `ApplicationResourceManager`
  for application mode. Platform-specific resource-manager subclasses and factory SPI are removed.
- `ResourceManagerDriver` initialization receives a `ResourceEventHandler`, main-thread executor, IO
  executor, and master-address supplier instead of a `ResourceManagerContext`. Drivers now publish the
  terminal outcome through `finish(...)` and release their platform clients in `close()`.
- `AbstractResourceManager.close()` is now the `final`, idempotent lifecycle entry point, so it can no
  longer be overridden. Move deployment-specific cleanup into `closeResourceManager()`, which `close()`
  invokes exactly once; subclasses that overrode `close()` no longer compile and must migrate.

### User Variables(`-i` variables)

- **`-i` values are no longer visible via `System.getProperties()`**

  - Previously, `-i` parameters were injected into `System.getProperties()` and accessible via `System.getProperty()`. Starting from this version, `-i` parameters are resolved through `Config.resolveWith()` and are no longer visible via `System.getProperties()`.

- **Duplicate keys via `-i` are no longer supported**
  - Duplicate keys passed via `-i` are now rejected with an error.
    Previously, duplicate keys were silently overridden, which could cause unexpected data sync errors due to mistakes such as copy-paste typo.
  - If your code generation or CLI produces duplicated keys, please remove the unused ones.

- **Double-quoted `-i` values are now unwrapped**
  - For example, `-i k="v"` is now equivalent to `-i k=v` (quotes are stripped). Double quotes are mainly intended for string values that contain structural delimiters such as commas (`,`), curly braces (`{}`), and square brackets (`[]`). Plain values without such characters do not need double quotes.

- **Unbalanced `{}` or `[]` are partially parsed into maps and lists**

  - In `-i k=[a,b],c]`, `[a,b]` is parsed as an array, and `c]` is ignored because it has no = (it is not kept as a string).
  - Balanced values that start with `{` or `[` but are not valid HOCON/JSON now fail with a `BadValue` error at parse time. This includes previously working unquoted values such as `-i pattern={a,b}`. To keep them as plain strings, wrap the value in escaped double quotes:
    `-i pattern=\"{a,b}\"`

- **`-i` keys and values are now trimmed, and empty keys are rejected**
  - `-i 'k1= , k2=v2'` now explicitly removes whitespace: `k1` becomes an empty string, and the key of the second pair becomes `k2` instead of ` k2`.
  - `-i ' =v1 , k2=v2'` now reports an error, because the key for `v1` is empty after trimming.
  - `-i`: Meaningful leading and trailing whitespace is silently removed.

### SQL TINYINT array schema

The Zeta SQL ARRAY function now declares TINYINT elements as `ARRAY<TINYINT>`, matching the Byte values it emits. The previous `ARRAY<STRING>` declaration could fail in schema-dependent row consumers. Update downstream declarations that assumed STRING elements; cast the SQL values to STRING explicitly when that schema is required. Restart affected jobs with the corrected schema rather than restoring state that relies on the old declaration.

### SQL transform: DECIMAL rounding, precision validation and exponent bounds

- **Behavior change: DECIMAL/STRING rounding and precision validation for all CAST source types**
  - **Affected component**: the `Sql` transform with `engine = ZETA` or `INTERNAL`
  - **Description**: A DECIMAL or STRING source was rounded to the target scale with `CEILING`, so every dropped digit rounded a positive value up and a negative value towards zero: casting a DECIMAL or STRING column holding `1.21` to `DECIMAL(10,1)` gave `1.3`, and one holding `-1.25` gave `-1.2`. A FLOAT or DOUBLE source already rounded half away from zero and gave `1.2` and `-1.3`, so the same value produced a different DECIMAL depending on its source type. A numeric SQL literal such as `CAST(1.21 AS DECIMAL(10,1))` is a DOUBLE source, so it already gave `1.2`; a quoted literal such as `CAST('1.21' AS DECIMAL(10,1))` is a STRING source. Every source type now rounds half away from zero. A FLOAT or DOUBLE source is still converted from its exact binary value first, so near a rounding boundary it can give a different result from the same digits as STRING or DECIMAL, and from `CAST` in a database: a STRING or DECIMAL column holding `1.15` gives `1.2` at scale 1, while a DOUBLE column holding `1.15`, or the numeric literal `CAST(1.15 AS DECIMAL(10,1))`, gives `1.1` because its exact value is `1.149999999999999911...`. The same rounding applies when `COALESCE` or `IFNULL` converts its result to the inferred DECIMAL type of its first argument: when `dec2_col` is `DECIMAL(20,2)` and NULL, `COALESCE(dec2_col, dec4_col)` on `1.2345` gave `1.24` and now gives `1.23`. `IF`, `CASE` uses the same conversion, but its result type takes the largest scale of its branches, so it drops digits only when a branch value has more decimal places than the inferred result type, such as a DOUBLE branch or a function result like `MOD(a, b)` whose value keeps more decimal places than its inferred type; those values are now also rounded half away from zero: when `a` is `DECIMAL(3,2)` holding `1.21` and `b` is `DECIMAL(2,1)` holding `2.0`, `CASE WHEN 1=1 THEN MOD(a, b) ELSE b END` gave `1.3` and now gives `1.2`.
  - **Impact**: Jobs that cast a DECIMAL or STRING column to a smaller scale, explicitly with `CAST` or implicitly through `COALESCE` or `IFNULL`, can produce different values: positive values whose dropped digits are below one half are now rounded down, and negative values whose dropped digits are one half or more are now rounded away from zero. Conversions that do not drop digits remain unchanged only when the value fits the target precision; for example, `CAST(10 AS DECIMAL(2,1))` drops no digits but fails because `10.0` needs three digits.
  - **Migration Guide**: Review scale-reducing DECIMAL/STRING conversions, including implicit conversions in `IF`, `CASE`, `COALESCE` and `IFNULL`. Also review every explicit DECIMAL CAST, including integral, FLOAT and DOUBLE inputs: values outside the target precision now fail even if no digits are dropped. Widen the declared target to retain the value, or use `TRY_CAST` to return NULL for a failed conversion. Reconcile previously written rounded values.
  - **Range validation**: After rounding, the value must fit precision `p`. For example, `CAST('-9.95' AS DECIMAL(2,1))` fails because `-10.0` needs three digits; `TRY_CAST` returns `NULL`, while `CAST('-9.94' AS DECIMAL(2,1))` returns `-9.9`. Implicit DECIMAL conversions in `IF`, `CASE`, `COALESCE` and `IFNULL` retain their existing behavior: they round to the inferred scale without enforcing its precision, because inference can understate arithmetic carries or wider fallback values. Explicit CAST expressions within their arguments still validate the declared target. For example, `IFNULL(a + b, 0)` with two `DECIMAL(5,2)` values of `999.99` returns `1999.98`, and `COALESCE(rate, 100)` with a NULL `DECIMAL(3,2)` rate returns `100.00`. Output type inference is unchanged; a downstream sink can still reject a value wider than that schema. Use an explicit sufficiently wide CAST when the sink requires matching precision. Use a wider target precision when the rounded value must be retained.

  - **Resource bound**: To bound exponent expansion, DECIMAL conversion rejects a nonzero value requiring a scale adjustment of more than 10,000 digits, including implicit conversions in `IF`, `CASE`, `COALESCE` and `IFNULL`. This is a resource bound, not the declared precision limit. Zero and values small enough to round directly to zero do not require expansion. For example, a DECIMAL value `1E+500000000` fails before materialization. Normalize such exponents upstream; an outer `TRY_CAST` cannot catch an error while evaluating its argument.

### Zeta SQL Transform: CAST to INT rejects out-of-range numeric values

- **Behavior change: `CAST` to `INT` from a numeric source now fails instead of silently wrapping**
  - **Affected component**: `seatunnel-transforms-v2`, `SystemFunction.castAs` (Zeta SQL transform)
  - **Description**: Converting a numeric value to `INT` | `INTEGER` went through
    `Number.intValue()`, which keeps only the low-order 32 bits, so `CAST(bigint_col AS INT)` on
    `3000000000` returned `-1294967296` and a value just below `Integer.MIN_VALUE` came back as
    `2147483647`, flipping sign. A string source already went through `Integer.parseInt` and
    reported the overflow, so the same expression either failed or corrupted the value depending
    only on the source column type. The numeric path now reports it too. `TINYINT`, `SMALLINT` and
    `BYTE` are unchanged, because they convert with `Byte.parseByte` and `Short.parseShort`, which
    already rejected an out-of-range value. Planner acceptance is unchanged: the set of source
    types allowed for each target is exactly what it was.
  - **Impact**: A job that relied on the wraparound, deliberately or not, now fails at the row that
    overflows rather than writing a wrong number. In-range values, widening casts and identity casts
    are unaffected. `FLOAT` and `DOUBLE` are out of scope for this change and still return
    `Infinity` for values they cannot represent.
  - **Also affects `COALESCE` and `IFNULL`**: these reach the same conversion boundary, and their
    result type is inferred from the first non-null argument rather than the widest one. So
    `COALESCE(int_col, bigint_col)` targets `INT`, and an out-of-range value taken from the
    `BIGINT` argument was silently truncated in the same way. It now fails too. `CASE` expressions
    are not affected, because their type is inferred as the widest branch, so no narrowing occurs.
  - **Covers wide and non-finite numeric sources**: the range check runs per numeric family rather
    than after a single widening step, because `Number.longValue()` is itself lossy for some of
    them. A `DECIMAL` beyond 64 bits (reachable as `COALESCE(int_col, decimal_col)`), a
    `BigInteger`, and `NaN` or an infinity from a `DOUBLE` are each rejected now instead of
    arriving as a truncated value.
  - **Fractional sources are unchanged**: reached through `COALESCE` or `IFNULL`, a value such as
    `5.7` is still truncated towards zero rather than rejected, which is what this conversion has
    always done. Only the range behaviour changes. A floating-point source written as an explicit
    `CAST` to an integral target is rejected while the statement is prepared, both before and after
    this change. Note the truncating path still differs from a string source, where
    `Integer.parseInt("5.7")` fails; aligning those is a separate decision.
  - **`BIGINT` is covered by a separate change**: it kept its existing conversion when this entry
    was written; the range check for it is described below and was tracked in #12612.
  - **Migration Guide**: Use `TRY_CAST` to get `NULL` instead of an error for values the target
    cannot hold, or widen the target type so the value fits. To keep a truncating conversion,
    compute it explicitly rather than relying on `CAST`.

### Zeta SQL Transform: CAST to BIGINT rejects out-of-range numeric values

- **Behavior change: converting a numeric value to `BIGINT` now fails instead of silently wrapping**
  - **Affected component**: `seatunnel-transforms-v2`, `SystemFunction.castAs` (Zeta SQL transform)
  - **Description**: The `BIGINT` | `LONG` numeric branch converted with `Number.longValue()`, which
    keeps only the low-order 64 bits of a `DECIMAL` or a `BigInteger`, maps `NaN` to `0`, and
    saturates an out-of-range `DOUBLE` at `Long.MAX_VALUE`. Measured on `dev`: `18446744073709551621`
    (2^64+5) arrived as `5`, `18446744073709551616` (2^64) as `0`, `NaN` as `0`, and `1e30` as
    `9223372036854775807`. None of it was reported, so the row was written with a wrong number. The
    conversion is now range-checked against `Long.MIN_VALUE`..`Long.MAX_VALUE`, reusing the same
    per-family check added for `INT`.
  - **Impact**: A job that relied on the wraparound, deliberately or not, now fails at the row that
    overflows rather than writing a wrong number. In-range values, the exact integral wrappers,
    widening casts and identity casts are unaffected.
  - **The reachable route is `COALESCE` and `IFNULL`, not `CAST`**: an explicit `CAST(... AS BIGINT)`
    could never produce this, because the planner admits only `TINYINT`, `SMALLINT`, `INT`, `BIGINT`
    and `STRING` as sources for a `BIGINT` target; the four integral families widen to a long
    exactly, and a `STRING` already reported its own overflow through `Long.parseLong`. A `DECIMAL`
    or `DOUBLE` reaches the target through `COALESCE` and `IFNULL`, whose result type is inferred
    from the first non-null argument rather than the widest, so `COALESCE(bigint_col, decimal_col)`
    targets `BIGINT` and narrowed the decimal silently.
  - **`TRY_CAST` cannot turn these into `NULL`**: for the same reason. `TRY_CAST(decimal_col AS
    BIGINT)` and `TRY_CAST(double_col AS BIGINT)` are rejected while the statement is prepared, with
    `Unsupported CAST FROM ... AS type: BIGINT`, so the per-row path where `TRY_CAST` catches a
    failure is never reached. `TRY_CAST` does return `NULL` for an overflowing `STRING` source, which
    is the one route that reaches the conversion as a cast.
  - **Fractional sources are unchanged**: a value such as `5.7` reaching `BIGINT` through `COALESCE`
    or `IFNULL` is still truncated towards zero rather than rejected. Only the range behaviour
    changes.
  - **Migration Guide**: Use `TRY_CAST` to get `NULL` instead of an error where the source is a
    string, widen the target type so the value fits, or compute a truncating conversion explicitly
    rather than relying on the inferred narrowing in `COALESCE` and `IFNULL`. To keep the widest
    type rather than the type of the first argument, write the cast yourself:
    `COALESCE(CAST(int_col AS BIGINT), bigint_col)`.
    That works for an integral source only: a `DECIMAL` or `DOUBLE` has no cast to `BIGINT`, so
    put it first instead, as in `COALESCE(decimal_col, bigint_col)`. Reordering is not a drop-in
    change though: it also changes which argument wins when both are non-null.

### DuckDB timestamp source values

DuckDB `TIMESTAMP_S`, `TIMESTAMP_MS` and `TIMESTAMP_NS` source values now map to SeaTunnel `TIMESTAMP` instead of falling back to `STRING`. All four DuckDB timestamp types report their native fractional-second precision (`TIMESTAMP` 6, `TIMESTAMP_S` 0, `TIMESTAMP_MS` 3, `TIMESTAMP_NS` 9). MySQL automatic DDL uses this precision up to its 6-digit limit, so a `TIMESTAMP_NS` source column becomes `DATETIME(6)` and cannot retain all 9 source digits. Review downstream schemas and remove any time-zone compensation previously applied to these values.

When the DuckDB sink creates a table, SeaTunnel `TIMESTAMP` columns with scales 0, 3, 6 and 9 become `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP` and `TIMESTAMP_NS`, respectively. Intermediate positive scales use the next wider native precision; an unspecified scale retains the default `TIMESTAMP` mapping. An explicit scale 0 means whole seconds: automatic DDL now creates `TIMESTAMP_S` where it previously created a microsecond `TIMESTAMP`. Existing target tables are not migrated; check the declared source scale and target type before relying on fractional seconds.

The writer binds local `TIMESTAMP` values as timestamp text, preserving the wall clock of `LocalDateTime` and every fractional digit the target column supports. This avoids the tested DuckDB JDBC driver (1.3.1.0) shifting DST-gap values and Gregorian-cutover dates through its typed timestamp binding, or dropping sub-microsecond digits. SQL `NULL` remains `NULL`; other data types retain their existing JDBC binding.

A standard DuckDB `TIMESTAMP` source now reports scale 6. Generated DDL can therefore explicitly declare fractional precision, such as MySQL `DATETIME(6)`, PostgreSQL `timestamp(6)`, SQL Server `DATETIME2(6)` and Oracle `TIMESTAMP(6)`, where it previously relied on the target default. For scale 0, the current MySQL, PostgreSQL, SQL Server and Oracle converters omit the precision; this is their mapping policy, not a restriction of those databases. Existing target tables are not resized automatically; review generated DDL and existing column definitions during upgrade.

Standard `TIMESTAMP` values are read as `LocalDateTime`, avoiding JVM time-zone and Gregorian-cutover normalization. With SeaTunnel's tested DuckDB JDBC version (1.3.1.0), the three aliases reconcile UTC-calendar and plain timestamp reads across DST boundaries, preferring the UTC value only when it falls in a spring-forward gap in the JVM default zone. Earlier alias values before 1970-01-01 retain the previous timestamp-getter behavior: a pre-epoch wall clock inside a spring-forward gap of the JVM default zone is still moved forward by the transition and pre-cutover dates still come back shifted. Reconciling those pre-epoch values is deferred and is not covered by the writer change above, which affects writes only. This applies to `table_path`, `table_list` and `query` reads. Errors reading a standard `TIMESTAMP` are reported instead of silently switching to a lossy fallback.

Historical alias dates, pre-1970 fractional-second values and `infinity` remain subject to driver limitations. The typed path does not make these edge cases lossless. In the tested driver, `getString` renders a `java.sql.Timestamp`, so reading text and parsing it does not recover the original value.

If you project a timestamp as a string in the source query and keep it a `STRING` downstream, validate that conversion on your DuckDB version first. With the tested engine v1.3.1, `CAST(TIMESTAMP_NS AS VARCHAR)` can emit NUL bytes in place of leading fractional zeros; for example, `2024-06-15 12:34:56.000000001` produces six NUL bytes before `001`. Do not assume this cast is lossless.

### DuckDB BIT and ENUM automatic DDL

- Scalar `BIT` and `ENUM` columns with no catalog length now retain an unspecified STRING length
  instead of the previous 1/255 fallback. Positive lengths are unchanged. Automatically generated
  columns use MySQL `LONGTEXT` or PostgreSQL `text` instead of the old bounded string types.
- Existing target tables are not resized. Review their column definitions and widen them manually
  before transferring values that exceed the existing limits.
- With `create_index = true` (the default), MySQL automatic table creation fails when one of these
  columns is a primary key: `LONGTEXT` cannot be used as a full-column primary key. Pre-create the
  target table with an explicitly bounded key type that fits the source data and MySQL index limits,
  and use `schema_save_mode = "ERROR_WHEN_SCHEMA_NOT_EXIST"` to preserve that schema. Do not use
  `RECREATE_SCHEMA` for a manually defined target. An arbitrary key-prefix length can reject distinct
  source keys that share that prefix, so it is not a semantics-preserving substitute.

### Helm Chart: Zeta REST API v1 disabled by default

- **Behavior change: the Kubernetes Helm chart no longer enables the unauthenticated Zeta REST API v1**
  - **Affected component**: Helm chart `deploy/kubernetes/seatunnel` (`conf/hazelcast-master.yaml`,
    `conf/hazelcast-worker.yaml`, `values.yaml`)
  - **Description**: The chart previously set `hazelcast.network.rest-api.enabled: true`, exposing the
    deprecated Zeta REST API v1 (including `submit-job`, `stop-job`, `encrypt-config`, logs and thread
    dump) on the Hazelcast member port (5801) without authentication. It is now `false`, matching the
    standalone `config/hazelcast.yaml` default and the v1 documentation. The default Prometheus pod
    annotations are repointed from `5801` (`/hazelcast/rest/instance/metrics`) to the REST API v2 /
    Jetty listener on `8080` (`/metrics`), which returns the same samples.
  - **Impact**: Deployments that called REST API v1 on port 5801 must switch to REST API v2 on port
    8080. Prometheus setups that scraped `5801/hazelcast/rest/instance/metrics` directly (rather than
    through the pod annotations) must update the target to `8080/metrics`. Job submission through the
    Hazelcast client protocol and REST API v2 on 8080 are unaffected. Because the ConfigMap is mounted
    with `subPath` and the Deployments carry no config checksum annotation, running pods keep the old
    setting until restarted, so restart the master/worker pods after `helm upgrade`.
  - **Migration Guide**: Use REST API v2 on port 8080 (the chart's documented interface). If Zeta REST
    API v1 is genuinely required, set `rest-api.enabled: true` in a custom ConfigMap
    (`existingConfigMap`) and restrict the member port (5801) with a `NetworkPolicy`. Restart the pods
    after upgrading so the new configuration is applied.

### Job Event HTTP Reporting

- **Behavior change: HTTP redirects are not followed**
  - **Affected component**: Zeta job event HTTP reporting (`JobEventHttpReportHandler`).
  - **Description**: Redirect responses are treated as unsuccessful deliveries instead of forwarding
    the request to another endpoint. This prevents configured headers from being forwarded and
    prevents redirects from changing the event POST into a GET.
  - **Migration Guide**: Configure the final event-report URL directly, using an endpoint that
    accepts the POST and returns a successful 2xx response. Configuration keys are unchanged.

- **Behavior change: HTTPS event reporting requires TLS 1.2 or newer**
  - **Affected component**: Zeta job event HTTP reporting (`JobEventHttpReportHandler`).
  - **Description**: The upgraded HTTP client keeps its stronger default TLS policy, offering
    TLS 1.2 and TLS 1.3 instead of the previous client's TLS 1.0/1.1 compatibility. Endpoints
    that only support TLS 1.0 or TLS 1.1 can no longer receive HTTPS event reports. Plain HTTP
    endpoints are unaffected by this TLS change.
  - **Migration Guide**: Upgrade the HTTPS collector or gateway to support TLS 1.2 or TLS 1.3
    with a protocol and cipher suite supported by the SeaTunnel JVM. Do not rely on legacy
    TLS fallback; configuration keys are unchanged.

### JsonPath Transform

- Recognized destination-type conversion failures now honor the existing column
  and row error policies. Column `SKIP` yields a null field; column `SKIP_ROW` or
  row `SKIP` (without a column override) drops the row. Explicit column `FAIL`
  still takes precedence; the default remains `FAIL`.
- Under `FAIL`, recognized conversion errors now surface as
  `ErrorDataTransformException` with `JSONPATH_ERROR_CODE-07`, rather than the raw
  converter exception or its `COMMON-*` code. Source records, extracted values
  and raw causes are intentionally omitted from these diagnostics and skip logs.
  Update alerts/runbooks keyed on the old exception text or code. Unsupported
  conversions and unexpected failures retain their existing behavior; this does
  not add `ROUTE_TO_TABLE` support or change checkpoint formats.
- Path-reading error policies are unchanged. `ErrorDataTransformException` now
  attaches a sanitized `JsonPathException` cause, rather than the original
  exception, because its message or stack trace may contain source data or a
  private path literal. Previously there was no cause. Diagnostics retain only
  safe field identifiers and the original exception type; they omit source JSON,
  configured paths and raw exception text. The cause chain remains available,
  but the original cause subtype and stack detail are intentionally lost. Update
  stack-trace parsers and alerts that assumed no nested cause or relied on the
  previous message text.

### Replace Transform Schema Refresh

- **Behavior change**: Replace resolves `replace_fields` against the refreshed input schema after schema changes and checkpoint restoration. Previously cached positions could replace an unrelated column or leave the configured field unchanged after column positions shifted.
- **Impact and migration**: If a configured field was dropped or renamed, schema refresh now fails with the existing missing-field error instead of processing subsequent rows with stale positions. Update `replace_fields` to match the source schema before restarting. No option, default, API, or checkpoint format changes are introduced.

### SQL and Calcite Vector Arithmetic

- **Behavior correction**: `VECTOR_NORM`, `INNER_PRODUCT`, `COSINE_DISTANCE`,
  `L1_DISTANCE`, `L2_DISTANCE` and `VECTOR_NORMALIZE` now widen float elements before
  intermediate multiplication or subtraction. Finite inputs no longer produce
  incorrect infinity, NaN or zero merely because an intermediate float operation
  overflows or underflows. Results can also differ in their low-order digits.
- **Migration**: Review thresholds and previously computed vector metrics or normalized
  embeddings before replaying data. No options, types, schemas or state formats change.
  Null inputs and actual zero vectors retain their handling. No non-finite input
  validation or sanitization is added; corrected finite intermediates can also
  affect results when mixed with non-finite elements. Normalized output elements
  remain float, and random-projection arithmetic is unaffected.

### SQL ARRAY_MAX and ARRAY_MIN Precision

- **Behavior correction: exact integral and DECIMAL array extrema**
  - **Affected component**: `seatunnel-transforms-v2`, `Sql` transform with
    `engine = ZETA` (default) or `INTERNAL`, on Zeta, Flink and Spark execution engines.
  - **Description**: Arrays containing only Byte, Short, Integer, Long and BigDecimal
    values are compared exactly, including mixtures of integral and DECIMAL values.
    For example, `ARRAY_MAX` over BIGINT values `[9007199254740992, 9007199254740993]`
    now selects `9007199254740993`. A Long `1` and BigDecimal
    `1.00000000000000000001` no longer compare equal. If any Float, Double or other
    Number subtype (including BigInteger) is present, the whole array retains
    legacy double-based ordering and its possible precision loss.
  - **Impact**: Jobs relying on rounded comparisons may select different values.
    The selected original element retains its type and DECIMAL scale, so a different
    result may also have a different original scale. Equal values retain the first
    element. Declared output types, input coercion, null handling and floating-point
    ordering are unchanged.
  - **Migration Guide**: No configuration or state migration is required. Review
    downstream expectations that depended on the previous rounded results.

### Redis Authentication

- Redis sources and sinks now authenticate as the configured nonblank `user` in both `SINGLE` and
  `CLUSTER` mode. Previously, `SINGLE` used password-only authentication followed by `ACL SETUSER`,
  and `CLUSTER` ignored `user`. Connection setup no longer creates or modifies ACL users.
- Before upgrading, create the intended ACL user and grant its required command and key permissions,
  including `INFO` for connector initialization, `SELECT` in `SINGLE` mode, and `CLUSTER SLOTS` for
  topology discovery in `CLUSTER` mode. Set `auth` to that user's password. An omitted or empty password
  is sent as an empty string when `user` is nonblank.
- To keep using the default user, remove `user` and retain `auth` when a password is required.
  Named users require Redis 6 or later. Legacy configurations without a username remain unchanged.

### Zeta SQL Transform: built-in AES_ENCRYPT / AES_DECRYPT

- **Behavior change: AES_ENCRYPT / AES_DECRYPT are now built-in functions**
  - **Affected component**: `seatunnel-transforms-v2` (Zeta SQL transform).
  - **Description**: `AES_ENCRYPT(value, key[, iv])` and `AES_DECRYPT(value, key[, iv])` are now
    built-in Zeta SQL functions and are dispatched before user-registered `ZetaUDF`s. They use
    `AES/CBC/PKCS5Padding` with Base64 output; without an explicit IV a random IV is generated and
    prepended to the ciphertext so `AES_DECRYPT` can recover it without an explicit IV.
  - **Impact**: A job that registered a custom `ZetaUDF` named `AES_ENCRYPT` or `AES_DECRYPT` (the
    previous workaround for the missing built-in) will, after upgrading, silently start using this
    built-in implementation instead of the UDF. If the UDF used a different key derivation, IV
    handling or output encoding, ciphertext already written by the UDF may fail to decrypt (or,
    roughly once in 256 for CBC padding, decrypt to garbage).
  - **Migration Guide**: Rename the existing UDF, or switch to the built-in functions. To stay
    wire-compatible with the `FieldEncrypt` `AesCbcEncryptor`, supply the key with the `base64:`
    prefix (a bare key is derived as a passphrase via SHA-256 and is **not** interchangeable with
    `FieldEncrypt`). See [SQL Functions](../../transforms/sql-functions.md) for the full contract.

### Zeta SQL Transform: built-in UNIX_TIMESTAMP

- **Behavior change: UNIX_TIMESTAMP is now a built-in function**
  - **Affected component**: `seatunnel-transforms-v2` (Zeta SQL transform).
  - **Description**: `UNIX_TIMESTAMP()` / `UNIX_TIMESTAMP(string[, pattern])` /
    `UNIX_TIMESTAMP(dateTime)` is now a built-in Zeta SQL function, dispatched before
    user-registered `ZetaUDF`s, and its output type is resolved as `BIGINT`
    (`BasicType.LONG_TYPE`).
  - **Impact**: A job that registered a custom `ZetaUDF` named `UNIX_TIMESTAMP` (the
    previous workaround for the missing built-in) will, after upgrading, silently start
    using this built-in implementation instead of the UDF. The declared output type is
    now forced to `BIGINT` regardless of what the UDF's `resultType` returned, which may
    break the downstream sink schema if the UDF returned a different type.
  - **Migration Guide**: Rename the existing UDF, or switch to the built-in function.
    See [SQL Functions](../../transforms/sql-functions.md) for the full contract.

### Zeta SQL Transform: FROM_UNIXTIME and UNIX_TIMESTAMP text patterns use English locale

- **Behavior change: text pattern letters are now interpreted in English regardless of the worker JVM locale**
  - **Affected component**: `seatunnel-transforms-v2` (Zeta SQL transform).
  - **Description**: `getFormatter`, the shared `DateTimeFormatter` factory used by `FROM_UNIXTIME` (format path) and `UNIX_TIMESTAMP` (parse path), now passes `Locale.ENGLISH` to `DateTimeFormatter.ofPattern`. Previously the JVM default FORMAT locale was captured, so text pattern letters such as `MMM` (month name), `EEE` (weekday), or `a` (AM/PM) rendered or parsed in the worker's language.
  - **Impact**: On a non-English worker (for example `de-DE`), `FROM_UNIXTIME(epoch, 'dd MMM yyyy')` previously produced `23 Okt 2026` and now produces `23 Oct 2026`; `UNIX_TIMESTAMP('23 Oct 2026', 'dd MMM yyyy')` previously returned `NULL` (parse failure) and now returns the correct epoch. English-locale workers are unaffected. This is consistent with `DAYNAME` and `MONTHNAME`, which already pin English via `DateFormatSymbols.getInstance(Locale.ENGLISH)`.
  - **Migration Guide**: No action is needed for correctness — English was always the intended locale for text patterns. If a downstream consumer relied on localized month or weekday names in `FROM_UNIXTIME` output, update it to expect English names. See [SQL Functions](../../transforms/sql-functions.md) for the full pattern reference.

### RabbitMQ Connector

- **Breaking Change: `amqps://` connections now verify broker certificates**
  - **Affected component**: `seatunnel-connectors-v2/connector-rabbitmq`
  - **Description**: Previously, connecting with an `amqps://` `url`/`uri` implicitly installed a
    trust-all trust manager without hostname verification. Certificate verification is now
    enforced for `amqps://` connections, consistent with the `ssl = true` host/port path.
  - **Impact**: Jobs that connect with `amqps://` URLs to brokers using self-signed or private-CA
    certificates will fail to connect after upgrading.
  - **Migration Guide**: Import the broker certificate (or your private CA chain) into the JVM
    trust store of the SeaTunnel runtime, or switch to the `host`/`port` + `ssl = true`
    configuration with a properly configured trust store.

### FakeSource (connector-fake)

- Declarative option constraints are now enforced at factory validation time instead of
  silently passing and failing only at runtime. Affected options: `split.num`,
  `vector.dimension` and `binary.vector.dimension` must be > 0; `row.num`,
  `split.read-interval`, `map.size`, `array.size`, `bytes.length` and `string.length` must be
  >= 0; `tinyint.min/max`, `smallint.min/max`, `int.min/max`, `bigint.min/max`,
  `float.min/max`, `double.min/max` and `vector.float.min/max` must satisfy `min <= max`.
  Note that `row.num = 0` (empty source) is still valid. Existing jobs that set invalid
  values and previously ran successfully will now fail fast at startup with a validation
  error.
- Before generating rows, FakeSource now rejects `null` or out-of-range values in
  `tinyint.template` (`[-128, 127]`) and `smallint.template` (`[-32768, 32767]`).
  An empty list (`[]`) now fails validation in `template` mode but still uses the configured
  range in explicit or default `range` mode. To migrate, remove the template and use `range`
  mode, or supply a non-empty list of integers within the inclusive bounds.

### SQL Numeric Predicate Precision

- **Behavior change: exact numeric operands no longer compare through `double`**
  - **Affected component**: `seatunnel-transforms-v2`, `Sql` transform (`ZETA` and `INTERNAL`).
  - **Description**: Comparisons and `IN`/`NOT IN` checks preserve precision when both
    evaluated operands are integral or `DECIMAL`, including comparisons in searched
    and simple `CASE` expressions. For example, `BIGINT` `9007199254740993` no longer
    equals the integer literal `9007199254740992`.
  - **Impact**: Filters can select different rows, and `CASE` expressions can choose
    different branches. Comparisons involving `FLOAT` or `DOUBLE` retain their existing
    behavior. Literals containing a decimal point still evaluate as `DOUBLE`. Unary minus
    preserves `DECIMAL` precision for both `-decimal_col` and
    `-CAST('...' AS DECIMAL(p, s))`. Each `IN` element independently selects the
    exact or floating path, so mixing exact and floating operands can still match
    distinct large values and does not guarantee transitive equality.
  - **Migration Guide**: Review affected predicates and `CASE` expressions, and reconcile
    previously written data that relied on rounded comparison results. For exact decimal
    constants, use quoted strings with sufficient scale, such as
    `CAST('-123456789012345678.99' AS DECIMAL(38, 2))` or
    `-CAST('123456789012345678.99' AS DECIMAL(38, 2))`. When CAST reduces the scale, every
    source type rounds half away from zero (see "SQL transform: DECIMAL rounding, precision
    validation and exponent bounds" above), so negating before or after CAST gives the same result.
    `FLOAT`/`DOUBLE` inputs cannot recover precision already lost to floating-point evaluation. See [Numeric comparisons](../../transforms/sql.md#numeric-comparisons)
    for examples and limits. No configuration, output schema or state format changes are required.

### SQL Transform: conditions on NULL follow standard SQL

- **Affected component**: `seatunnel-transforms-v2`, `Sql` transform (`ZETA` and `INTERNAL`).
- **Description**: `<>` and `!=` no longer keep a row when only one side is NULL. `NOT IN` no longer keeps a row when the list contains NULL, and `IN` no longer matches NULL with a NULL in the list. These comparisons are unknown in standard SQL.
- **Impact**: `WHERE` can keep fewer rows, and `CASE WHEN`, `IF` and `MULTI_IF` can take the other branch. For example, `WHERE status <> 'deleted'` no longer returns rows where `status` is NULL.
- **Migration Guide**: To keep these rows, add `OR status IS NULL`. Remove NULL from `NOT IN` lists. See [NULL in conditions](../../transforms/sql.md#null-in-conditions). No configuration change is needed.

### DataValidator Array Length

The `LENGTH` rule now counts array elements rather than characters in the
array's Java identity string. This can change which array-valued rows pass
validation. Review array length limits that were adjusted to the previous
behavior, and check previously skipped or routed data before replaying it.
String, collection, binary and null handling remain unchanged. No configuration
or state format migration is required.

### Zeta REST Pagination Parameter Validation

- **Behavior change: `page` and `rows` are validated on paginated endpoints**
  - **Affected component**: `seatunnel-engine-server`, REST endpoints `GET /finished-jobs/:state`,
    `GET /running-jobs` and `GET /running-jobs/summary`. The latter two are served by the same
    `RunningJobsServlet` instance, so both receive the validation.
  - **Description**: These endpoints now reject a `page` or `rows` value that is not an integer or
    is not greater than 0, and reject a page whose start offset would overflow a 32-bit integer.
    Previously `rows=0` was accepted and returned an empty page, a negative `rows` produced an
    internal error, and a sufficiently large `page` combined with `rows` could wrap to a small
    positive offset and silently return the wrong page.
  - **Impact**: Requests that relied on `rows=0` returning an empty page now receive `400` with a
    message naming the offending parameter. Callers passing valid positive values are unaffected.
    The response shape, the `{"data": [...], "total": n}` envelope, and the behaviour of a page
    starting exactly at `total`, which still returns an empty page, are all unchanged.

### MySQL-CDC: NULL in a nullable unique key column is emitted as NULL

- **Behavior change: MySQL-CDC emits NULL instead of the type default for nullable unique key columns of tables without a primary key**
  - **Affected component**: `seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql`
  - **Description**: For a table without a primary key, the MySQL DDL parser (Debezium 1.9.8) promoted the first unique key to the primary key and marked its columns NOT NULL, although the database allows NULL in them. NULL values in these columns were emitted as the type default (for example `0`, `''` or the epoch) in the snapshot and binlog phases, including after a binlog DDL such as `ALTER TABLE ... ADD UNIQUE KEY` or `CREATE UNIQUE INDEX`. These columns now keep their declared nullability and NULL is emitted as NULL. Real primary key columns are unchanged. This relies on nullable columns no longer being used as the snapshot split column (see "CDC: nullable columns are no longer used as the snapshot split column"): with `exactly_once = true`, a NULL in the split column would otherwise fail the split range check.
  - **Impact**: Sinks now receive NULL where they previously received the type default. A sink column declared `NOT NULL`, or a sink `primary_keys` that includes such a column, can reject these rows.
  - **Migration Guide**: Make the affected sink columns nullable, and do not use a nullable column as the sink primary key. A job restored from a checkpoint that already holds the schema of such a table (saved after a binlog DDL on it) keeps the old behavior for that table until it is started without that checkpoint.

### Connector Changes

- **Breaking Change: Doris Source option key `doris.request.retriesdoris.deserialize.queue.size` renamed to `doris.deserialize.queue.size`**
  - **Affected component**: `seatunnel-connectors-v2/connector-doris` (`DorisSourceOptions.DORIS_DESERIALIZE_QUEUE_SIZE`)
  - **Description**: The option key for the asynchronous Arrow deserialization queue size has been a typo since it was introduced in #7895: the key was accidentally concatenated as `doris.request.retriesdoris.deserialize.queue.size`, gluing the preceding option's name (`doris.request.retries`) onto the intended key (`doris.deserialize.queue.size`). The option key is now the intended `doris.deserialize.queue.size`. The default value (`64`) and the option behavior are unchanged.
  - **Impact**: Configurations that explicitly set the old malformed key `doris.request.retriesdoris.deserialize.queue.size` will no longer be picked up; the connector will fall back to the default queue size of `64`. The old key was a concatenation artifact and could only be discovered by copying it from the docs, so most users are unaffected.
  - **Migration Guide**: If you explicitly tuned this option, rename the key to `doris.deserialize.queue.size` in your source configuration.

- **Behavior change: HTTP sink write failures now fail the task instead of being silently dropped**
  - **Affected component**: `seatunnel-connectors-v2/connector-http/connector-http-base`
  - **Description**: Previously, `HttpSinkWriter.doHttpRequest` handled both a non-200 HTTP response and any request exception (network error, timeout, serialization error) by logging at `error` level and returning normally, so the failed row/batch was silently dropped while the job kept running and checkpoints completed. The writer now throws `HttpConnectorException` (`REQUEST_FAILED`) for both cases, so the failure propagates to the engine and fails the task/job.
  - **Impact**: Jobs whose downstream HTTP endpoint occasionally returns non-200 or is occasionally unreachable used to keep running with silent data loss; after this change they fail loudly at the first failed write. The connector still has no built-in retry or dead-letter mechanism, so re-submitting a failed job may deliver rows that succeeded before the failure again — make sure the receiver tolerates duplicate delivery on retry/restart.
  - **Migration Guide**: No configuration change is required. If your endpoint is expected to return non-200 responses as part of normal operation, handle them upstream of the sink or add an external retry mechanism before upgrading.

### Transform Changes

- **Behavior change: every `table_transform` entry is validated at submission time**
  - **Affected component**: all transforms that support `table_transform`: `Copy`, `Calcite`, `DataValidator`, `DefineSinkType`, `DynamicCompile`, `FieldEncrypt`, `FieldMapper`, `Filter`, `FilterRowKind`, `JsonPath`, `Metadata`, `Python`, `RegexExtract`, `Replace`, `Sql`, `Split`, `TableMerge` and `TextChunk`.
  - **Description**: An entry without a non-blank `table_path` used to be filtered out silently, so the entry was ignored and the job ran anyway; entries were not checked against the per-table rule until a row was processed. Entries are now validated before the job starts: each one has to select its table with a non-blank `table_path` and to be a complete single-table rule of that transform, and the transform-level rule has to be either absent or complete.
  - **Impact**: A config that still carries a stale entry - for example `table_transform = [{ field_rules = [...] }]` without `table_path` - was accepted before and now fails at submission with `Each 'table_transform' entry must select its table with a non-blank 'table_path'`, or with `Invalid 'table_transform' entry for table [...]` when a mandatory option of the entry is missing. Single-table jobs (without `table_transform`) are not affected.
  - **Migration Guide**: Add `table_path` to every entry and complete it like a single-table config of the same transform. Entries that are no longer needed can also be removed, because a `table_transform`-only config is valid.
- **[BREAKING]** Assert sink: `sink_type` in `column_rule` is now checked against the actual column type. It was ignored before, so a mismatching declaration fails the job while an omitted one stays unchecked; remove the key or set the actual type when upgrading.

### Format Changes

- **CSV source defaults for missing and configured null fields**: When a CSV source declares
  `schema.columns[].defaultValue`, a column absent from the file header or a field matching
  `null_format` now receives that default instead of null. Jobs without configured defaults are
  unchanged, and an empty field remains null unless it matches `null_format`. If downstream logic
  intentionally relied on null despite a configured default, remove that default from the source
  schema before upgrading.
  Configured defaults are now converted to the column type when the CSV reader is created.
  A default that cannot be converted, such as `CURRENT_TIMESTAMP` for a TIMESTAMP column, now
  fails the job at reader creation instead of being ignored, even if no field needs the default.
  Defaults must be literal values, not SQL expressions. Fix or remove invalid defaults before upgrading.

- **Breaking Change: JSON serialization of numeric fields now follows the runtime value type**
  - **Affected component**: `seatunnel-formats/seatunnel-format-json` (`RowToJsonConverters`) - affects every connector that serializes rows with the JSON format (for example Kafka, RabbitMQ, Pulsar, and file JSON sinks)
  - **Description**: Previously, a field declared as a numeric type in the catalog (`TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL`) was serialized by blindly casting the runtime value to the Java type implied by the declared type (for example `(long) value` for `BIGINT`). In multi-table jobs (for example CDC jobs writing JSON to RabbitMQ/Kafka) where several tables share one catalog schema but carry different physical column types, a `String` or `BigDecimal` runtime value in such a field threw a raw `ClassCastException` and killed the job. Now numeric fields are serialized according to their runtime type: any numeric wrapper (`Byte`, `Short`, `Integer`, `Long`, `Float`, `Double`, `BigInteger`, `BigDecimal`) becomes the corresponding JSON number; numeric character sequences are parsed into JSON numbers, while non-numeric text is emitted as a JSON string; `Float`/`Double` values in a field declared as `DECIMAL` are serialized via `BigDecimal.valueOf` to avoid floating-point representation artifacts.
  - **Impact**: Heterogeneous numeric values that previously crashed the job with `ClassCastException` now serialize successfully, and the emitted JSON numeric shape follows the runtime value rather than the declared column type (a `String` or `BigDecimal` value in a `BIGINT` column keeps its exact numeric value). Runtime values that can neither be represented as a number nor parsed from text (for example `byte[]`, `Map`, `LocalDateTime`) now fail fast with a typed `SeaTunnelJsonFormatException` (`UNSUPPORTED_DATA_TYPE`) instead of a raw `ClassCastException`. Downstream consumers that assume the JSON numeric shape always matches the declared column type should be reviewed. (#11415)

- **Behavior change: JSON deserialization keeps the precision of `DECIMAL` values nested in arrays**
  - **Affected component**: `seatunnel-formats/seatunnel-format-json` (`JsonDeserializationSchema`) - affects every connector that reads rows with the JSON format (for example Kafka, RabbitMQ, Pulsar, and file JSON sources)
  - **Description**: A `DECIMAL` declared inside an `ARRAY` (for example `ARRAY<DECIMAL>`, `ARRAY<ARRAY<DECIMAL>>` or `ARRAY<ROW<DECIMAL>>`) was not found when deciding whether the numbers of a document must be parsed as `BigDecimal`, because an array is not a composite type. Its elements were parsed as `double` first and converted to `DECIMAL` afterwards, so they lost every digit beyond `double` precision, while a scalar `DECIMAL` column of the same schema kept them. A `DECIMAL` nested in an array now retains its numeric precision exactly like a scalar `DECIMAL`. No option, default value or row shape changed.
  - **Impact**: Elements of a declared `DECIMAL` array are no longer rounded to about 17 significant digits. Since the underlying mapper setting applies to the whole document, in a schema that declares a `DECIMAL` inside an array a bare number assigned to a `STRING` field now keeps all of its digits (`3.14159265358979323846` instead of `3.141592653589793`). The same happens to floating-point numbers nested inside a JSON object or array that a `STRING` field captures as text: the object or array is re-rendered from the decimal values, so those numbers can keep more digits or switch to exponent notation (`1e-10` becomes `1E-10`), while numbers quoted as JSON strings inside the same object or array keep their original text. Quoted JSON strings, and schemas without any `DECIMAL`, are unaffected. (#12871)
  - **Migration Guide**: If a downstream step compares the text of such numeric values, review those comparisons against the exact digits, or make the source provide quoted JSON strings for `STRING` columns that carry bare numbers. JSON objects or arrays stored in a `STRING` column belong to the same category: compare their serialized text (digits and exponent notation) before relying on it, or have the source send those values as quoted JSON strings. `DECIMAL` columns require no configuration change to retain their declared numeric precision.

### Engine Behavior Changes

- **Behavior change: REST restore submissions are refused while the source job is still active**
  - **Affected component**: `seatunnel-engine-server`, REST v2 `POST /submit-job`, `POST /submit-job/upload` and
    `POST /submit-jobs` for explicit `restoreMode=CHECKPOINT|SAVEPOINT` and legacy
    `isStartWithSavePoint=true` savepoint requests.
  - **Description**: The submit path now checks the source job status on the master and returns HTTP `400`
    if a known source is still active, such as `RUNNING`, `DOING_SAVEPOINT` or `CANCELING`. An unknown
    source ID still goes through the existing checkpoint lookup. Non-numeric source IDs are rejected
    with HTTP `400`. Existing request formats remain supported: savepoint restore can still use `jobId`
    as the source when `restoreSourceJobId` is omitted, including with the legacy flag.
  - **Impact**: Scripts or clients that submitted a restore against a job that was still running now receive
    `400` instead of a new job. Restores from finished, failed, cancelled or savepoint-stopped jobs behave as
    before.
  - **Migration Guide**: Stop the source job first, for example `POST /stop-job` with
    `isStopWithSavePoint: true` for a savepoint restore or a plain stop for a checkpoint restore, wait for its
    status to reach an end state, and then retry the restore. (#13008)

- **File-based IMap storage: legacy job model class names in WAL files are remapped on startup**
  - **Affected component**: `seatunnel-engine/seatunnel-engine-storage/imap-storage-plugins/imap-storage-file`
  - **Description**: SeaTunnel 3.0 relocated the job status model classes (`JobStatus`, `JobResult`, `JobStatusData`) from `org.apache.seatunnel.engine.core.job.*` to `org.apache.seatunnel.engine.common.job.*` (#9689). WAL files written by releases before that relocation still record the old fully-qualified class names, so replaying them on a current distribution fails with `ClassNotFoundException`. The file-based IMap storage now transparently rewrites these three legacy names to their current locations while reading WAL entries. No configuration change is needed.
  - **Impact**: Clusters using file-based IMap persistence can upgrade and restart across the #9689 relocation without manual WAL surgery. Writing is unaffected: new WAL entries always record the current class names. Note that the rewrite is one-directional: WAL files written by a current distribution contain class names that older releases cannot resolve, so downgrading a cluster after it has written new WAL entries requires deleting or manually rewriting the persisted WAL data. (#11781)

- **Behavior change: the REST log-content endpoints return at most 64 MB by default**
  - **Affected component**: `seatunnel-engine-server`, REST v2 endpoints `GET /logs/:file` and
    `GET /log/:file` and their REST v1 equivalents `GET /hazelcast/rest/maps/logs/:file` and
    `GET /hazelcast/rest/maps/log/:file`.
  - **Description**: These endpoints read the requested log file whole, which materialises it on the
    heap twice, so a single request for the log of a long-running streaming job could exhaust a
    node's memory. The new `seatunnel.engine.http.log-response-max-size-mb` option caps how much is
    read and defaults to `64`. A larger file is represented by its last `log-response-max-size-mb`
    of UTF-8 content, aligned to a complete line when possible (or a partial tail of an oversized
    line). The response notice names the actual retained bytes and the file-size snapshot.
  - **Impact**: A cluster upgraded without editing `seatunnel.yaml` starts receiving the tail rather
    than the whole of any log file above 64 MB, with status `200` as before. Anything that archives
    logs through these endpoints - `curl .../logs/<job-id> > job.log`, or the log-analysis flow in
    `docs/en/engines/zeta/log-analysis-with-ai.md` - keeps a partial file unless the limit is
    raised. The truncation notice on the first line makes a partial response recognisable.
  - **Migration Guide**: Set `log-response-max-size-mb: 0` under
    `seatunnel.engine.http` to restore the previous unlimited reads, or raise it to a value that
    covers the log sizes you collect. Leaving it at the default is recommended, since an unlimited
    read of a multi-gigabyte log has to fit in the node's heap.

- **Behavior change: part of the engine startup log output changes**
  - **Affected component**: `seatunnel-engine-server` (`SeaTunnelServer`,
    `AbstractResourceManager`, `StandaloneResourceManager`); only log-based monitoring is affected.
  - **Description**: The `SeaTunnel server start...`, `Init ResourceManager` and `initWorker... `
    lines are no longer written. Worker synchronisation now logs
    `Synchronizing existing worker profiles`, and the standalone resource manager logs
    `Init standalone ResourceManager`.
  - **Impact**: Alerting or log parsing that matches the old text stops matching; runtime behaviour
    and the cluster lifecycle are unchanged.
  - **Migration Guide**: Match the new messages, or key on the surrounding lifecycle events instead
    of the exact text.

### Dependency Upgrades

### HTTP Source: binary POST parameters

- With `format = binary`, `method = POST` and `keep_params_as_form = false`, `params` are now sent as URL query parameters, consistently with text/JSON requests. Previously, they were dropped when `body` was present and sent as form fields when `body` was absent.
- If an endpoint relies on the previous form submission behavior, explicitly set `keep_params_as_form = true`. No option names or defaults change.
- With `keep_params_as_form = true` and a form `Content-Type` containing parameters, such as `application/x-www-form-urlencoded; charset=UTF-8`, the merged body map was previously serialized as JSON. It is now sent as URL-encoded form fields using the declared charset, or UTF-8 when no charset is declared. This affects POST requests with text/JSON and binary responses.
- If an endpoint requires a raw JSON body, set `Content-Type = application/json` and `keep_params_as_form = false`, and supply the intended JSON in `body`. Include any fields previously merged from `params` directly in that JSON body, since `params` are then sent in the URL query.

### HTTP binary chunk size validation

For `Http` sources with `format = binary`, `binary_chunk_size` must be between
`1` and `2147483647` bytes. Previously, nonpositive or overflowing values could
be accepted and fail during reading or silently emit no data. They now fail
initialization. Replace such values with a positive size that fits the worker
heap, or remove the option to use the unchanged 10 MiB default. This does not
change text/JSON sources or the buffered binary collector API.


## 3.0.0

### MySQL CDC Schema-Change Parsing

- **Behavior change: DDL parser listener errors are propagated**
  - **Affected component**: `connector-cdc-mysql`
  - **Description**: Errors raised while processing a parsed DDL are no longer swallowed and
    treated as a no-op. They are now propagated as parsing failures so that a CDC job cannot
    silently skip a schema change.
  - **Impact**: A job may fail on a DDL statement that was previously ignored after an internal
    parser/listener error. Review the source DDL and update it to syntax supported by the
    connector before restarting the job. This change does not alter checkpoint or savepoint
    formats.

### JDBC Connector

- **Breaking Change: JDBC XA restore now uses recovery-order evidence and fail-closed gaps**
  - **Affected component**: `seatunnel-connectors-v2/connector-jdbc` sink exactly-once XA path
  - **Description**: SeaTunnel now consumes `max_commit_attempts` within a single aggregated-commit or restore invocation, and restore replays only the still-prepared suffix starting from the first checkpoint XID that remains in the XA recovery scan. Missing XIDs before that boundary are treated as already resolved only after the suffix commits successfully. If none of the checkpoint XIDs remain in the recovery scan, SeaTunnel treats the whole batch as already resolved and skips replay. If a missing XID appears after the first recovered checkpoint XID, restore still fails closed instead of inferring a successful commit from `XAER_NOTA`-like absence alone.
  - **Impact**: Jobs that previously relied on restore inferring success from a missing XA branch may now fail during recovery when the XA recovery scan still contains later checkpoint XIDs but shows a gap after them. Operators may also observe that `max_commit_attempts` is exhausted within one restore/commit invocation rather than across repeated task restarts.
  - **Migration Guide**: Before upgrading, inspect the resource manager for dangling prepared XA transactions (for example `XA RECOVER` on MySQL or `pg_prepared_xacts` on PostgreSQL). If recovery fails closed because a later checkpoint XID still exists but a following one is missing, investigate whether the missing XID was rolled back, expired, or cleaned up externally before retrying the job. XA recovery cannot distinguish a SeaTunnel-committed XID from one rolled back or removed by an external cleanup actor. Therefore, a missing prefix or all-absent batch is inferred to be resolved; do not externally clean up SeaTunnel-owned prepared branches while their jobs may be restored, and coordinate any cleanup with job recovery.

- **Breaking Change: Mapping of timezone-aware timestamp columns to `TIMESTAMP_TZ` type**
  - **Affected component**: `seatunnel-connectors-v2/connector-jdbc`, `seatunnel-connectors-v2/connector-iceberg`, `seatunnel-connectors-v2/connector-cdc-base`, `seatunnel-connectors-v2/connector-cdc-tidb`, `seatunnel-connectors-v2/connector-starrocks`, `seatunnel-connectors-v2/connector-hudi`, `seatunnel-connectors-v2/connector-snowflake` (via JDBC dialect)
  - **Description**: Previously, JDBC sources mapped both timezone-naive (e.g., MySQL `DATETIME`) and timezone-aware (e.g., MySQL `TIMESTAMP`) timestamp columns to SeaTunnel's internal `TIMESTAMP` type. Now, timezone-aware columns like MySQL `TIMESTAMP`, PostgreSQL `timestamptz`, Oracle `TIMESTAMP WITH LOCAL TIME ZONE`, SQL Server `datetimeoffset`, Snowflake `TIMESTAMP_LTZ/TZ`, and others are explicitly mapped to `TIMESTAMP_TZ`. This ensures that timezone semantics are accurately preserved when writing to formats like Iceberg, where `TIMESTAMP` is saved as `timestamp` (without timezone) and `TIMESTAMP_TZ` is saved as `timestamptz` (with timezone).
  - **Impact**: If your downstream Sink relies on receiving `TIMESTAMP` types and does not support `TIMESTAMP_TZ` natively, you may encounter type mismatch errors. For Iceberg users, this means columns previously written as `timestamp` (without timezone) may now be written as `timestamptz` (with timezone) and change the table schema. You may need to cast the column in sql transform or update your sink configurations. (#10685)
  - **Connector-specific behavior changes**:
    - **Snowflake**: `TIMESTAMP_LTZ` and `TIMESTAMP_TZ` columns are now mapped to `OFFSET_DATE_TIME_TYPE` (`TIMESTAMP_TZ`) instead of `LOCAL_DATE_TIME_TYPE`. This affects both Source and Sink paths for Snowflake.
    - **StarRocks**: `TIMESTAMP_TZ` values written to StarRocks Sink are stored as `DATETIME` (wall-clock only, timezone offset is dropped) due to StarRocks not having a native timezone-aware datetime type.
    - **Hudi**: `TIMESTAMP_TZ` is now mapped to Avro `timestampMillis` (UTC epoch). Existing Hudi tables written with the old schema may need to be re-created if schema evolution is not supported.
    - **CDC (Debezium-based, TiDB)**: CDC connectors now correctly handle `TIMESTAMP_TZ` type in the Debezium deserialization layer. Previously, `TIMESTAMP_TZ` was unsupported and would throw `UnsupportedOperationException`. Users who were previously unable to use timezone-aware columns in CDC pipelines can now do so.
    - **Iceberg (existing tables)**: Before this PR, SeaTunnel's `TIMESTAMP` type was incorrectly written to Iceberg as `timestamp` with timezone (`withZone()`). After this PR, `TIMESTAMP` is written as `timestamp` without timezone (`withoutZone()`), and Iceberg `withZone()` columns are read back as `TIMESTAMP_TZ`. **Upgrade impact**: If you have existing Iceberg tables where timestamp columns were created by an older SeaTunnel version, those columns are stored as `withZone()`. After upgrading, SeaTunnel will read them as `TIMESTAMP_TZ` instead of `TIMESTAMP`. Downstream sinks or transforms that expected `TIMESTAMP` may encounter type mismatch errors. **Migration**: Re-create the affected Iceberg table with the new schema, or use a SQL Transform to cast `TIMESTAMP_TZ` back to `TIMESTAMP` in your pipeline configuration.
    - **TIMESTAMP_TZ downgrade contract**: SeaTunnel applies a two-tier serialization contract for `TIMESTAMP_TZ` depending on what the sink format can represent:
      - **DB column-typed sinks without native timezone support (Doris, StarRocks, Xugu)**: The timezone offset is dropped and the wall-clock value (local datetime) is stored. For example, `2024-01-01T03:00:00+09:00` is stored as `2024-01-01 03:00:00`. This is a lossy operation — the original UTC instant cannot be recovered from the stored value alone.
      - **String/text-based sinks (Text file, Kafka, Pulsar, RocketMQ, RabbitMQ, Redis, etc.)**: The full ISO 8601 offset is preserved (e.g., `"2024-01-01T03:00:00+09:00"`). These formats can represent timezone offsets as strings, so no information is lost. If you need wall-clock behavior for a string sink, use a SQL Transform to cast `TIMESTAMP_TZ` to `TIMESTAMP` before writing.
    - **Xugu TIMESTAMP_TZ (lossy)**: Xugu `TIMESTAMP WITH TIME ZONE` columns are exposed as `TIMESTAMP_TZ` at the type layer, but the actual write path drops the timezone offset and stores only the wall-clock value due to a Xugu JDBC driver batch limitation (bug [E19138]). A warning is logged on the first write.

### API Changes

- **Breaking Change: An unknown log level is rejected by the runtime log level endpoint**
  - **Affected component**: SeaTunnel Engine REST API — `POST /hazelcast/rest/maps/log-level`
  - **Description**: The endpoint answered `200` with `{"status":"SUCCESS"}` for every request, including a level name it could not resolve (`DEBUGG`, `verbose`, a lowercase name of a level that does not exist, an empty value). Nothing was applied in that case, and the unresolved level was handed to log4j2 as `null`, which removes the explicit level of the logger instead of leaving it alone — so the logger silently fell back to its parent, or to `ERROR` for the root logger. An unknown level, a blank level and a missing `level` parameter are now rejected with `400` and a message listing the valid levels; a level name is still accepted in any letter case.
  - **Impact**: Scripts and automation that only check the HTTP status now see `400` where they used to see `200`, for requests that never took effect in the first place. Requests with a resolvable level are unchanged.
  - **Migration Guide**: Send a level log4j2 knows (`OFF`, `FATAL`, `ERROR`, `WARN`, `INFO`, `DEBUG`, `TRACE`, `ALL`, or a level registered by the configuration). The response body of a rejected request names the levels the node accepts.

- **Breaking Change: `Condition.of(option, null)` no longer allowed**
  - **Affected component**: `seatunnel-api` — `org.apache.seatunnel.api.configuration.util.Condition`
  - **Description**: The `Condition` constructor now validates that binary literal operators (such as `EQUAL`, `NOT_EQUAL`, `GREATER_THAN`, etc.) must have a non-null `expectValue`. Previously, `Condition.of(option, null)` was silently accepted; it now throws `IllegalArgumentException` at construction time.
  - **Impact**: No production code in the main repository uses `Condition.of(option, null)`, so the practical impact is zero. However, any custom or third-party connector code that relied on this pattern will need to be updated.
  - **Migration Guide**: If you need to check whether an option is absent or unset, use `Conditions.notBlank(option)` (for strings) or handle the absence at the `OptionRule.Builder` level with `optional(...)` instead of passing `null` as the expected value.

- **Breaking Change: `OptionValidationException` message format changed to structured aggregation**
  - **Affected component**: `seatunnel-api` — `org.apache.seatunnel.api.configuration.util.ConfigValidator`
  - **Description**: `ConfigValidator.validate(OptionRule)` now collects all structural and value constraint errors and throws a single `OptionValidationException` with a structured multi-line message instead of failing on the first error.

  **Before (fail-fast, single error)**
  ```
  ErrorCode:[API-02], ErrorDescription:[Option item validate failed] - There are unconfigured options, the options('host') are required.
  ```

  **After (aggregated, structured)**
  ```
  ErrorCode:[API-02], ErrorDescription:[Option item validate failed] - Option validation failed (2 errors):
    [1] option: 'host'
        type: required
        constraint: required option is not configured
    [2] option: 'port'
        type: value
        constraint: 'port' >= 1
  ```
  - **Impact**: Code that parses the exception message by matching substrings like `"are required"` or assumes a single-error format will need to be updated. The error code (`API-02`) and the `" - "` separator between the code prefix and the body remain unchanged.
  - **Migration Guide**: Update any string-matching logic on `OptionValidationException.getMessage()` to handle the new multi-line numbered format. Use `getRawMessage()` to get the body without the `ErrorCode` prefix if needed.

### Configuration Changes

- **Breaking Change: Released connector installation defaults to direct HTTPS downloads**
  - **Affected component**: `bin/install-plugin.sh` on Linux and macOS
  - **Description**: Fixed release versions are now downloaded directly from Maven Central over HTTPS and verified with a published SHA-512 or SHA-1 checksum. Previously, every connector was resolved through the bundled Maven Wrapper.
  - **Impact**: Existing environments that depend on Maven `settings.xml` for mirrors, authenticated repositories, proxies, or custom TLS policies may no longer install released connectors with the default command.
  - **Migration Guide**: Set `SEATUNNEL_PLUGIN_DOWNLOAD_METHOD=maven` when running `install-plugin.sh` to preserve the previous Maven resolution behavior. Alternatively, set `SEATUNNEL_MAVEN_REPOSITORY` to an HTTPS Maven-compatible mirror that publishes connector checksum files.

- **Breaking Change: CatalogFactory creation path now validates `optionRule()`**
  - **Affected component**: `seatunnel-api` — `FactoryUtil.createOptionalCatalog()`
  - **Description**: The `FactoryUtil.createOptionalCatalog()` method now calls `ConfigValidator.validate(catalogFactory.optionRule())` before creating a catalog instance. Previously, no validation was performed on the catalog factory's option rules during catalog creation.
  - **Impact**: Catalog factories whose `optionRule()` declares options as `required` that are not always present in the config passed to `createOptionalCatalog()` will now throw `OptionValidationException`. This primarily affects the JDBC connector path via `JdbcCatalogUtils.findCatalog()`.
  - **Migration Guide**: If you have a custom `CatalogFactory` implementation, ensure that its `optionRule()` accurately reflects which options are truly mandatory vs optional in the config that reaches it at runtime.

### Connector Changes

- **Breaking Change: BigQuery Sink Connector — default schema save mode introduces automatic table creation**
  - **Affected component**: `seatunnel-connectors-v2/connector-bigquery`
  - **Description**: The BigQuery sink connector (`connector-bigquery`) now implements `SupportSaveMode` with support for `schema_save_mode` and `data_save_mode`. The default `schema_save_mode` is set to `CREATE_SCHEMA_WHEN_NOT_EXIST`.
  - **Impact**: Upgrading existing pipelines targeting a non-existent table will now automatically create the table in BigQuery with the source schema instead of failing fast at the BigQuery API layer.
  - **Migration Guide**: To preserve the legacy fail-fast behavior, explicitly configure `schema_save_mode = "ERROR_WHEN_SCHEMA_NOT_EXIST"` in your BigQuery sink configuration.

- **Breaking Change: ORC file sink preserves case of nested struct field names**
  - **Affected component**: `seatunnel-connectors-v2/connector-file/connector-file-base` (used by all File/HDFS/S3/OSS ORC sinks that share `OrcWriteStrategy`)
  - **Description**: Previously, `OrcWriteStrategy.buildFieldWithRowType(...)` forced every nested `ROW` (struct) field name to lowercase when building the ORC schema, so a nested field declared as `MD5` was persisted as `md5` in the file footer. Downstream consumers that read the column by its declared original-case name received null/missing values. The `.toLowerCase()` call has been removed from the recursive nested-field branch, so nested struct field names are now written verbatim in the file schema.
  - **Impact**: ORC files written by SeaTunnel after this change embed the original-case nested field names in their schema footer. Users that adapted to the old behavior (for example, case-sensitive ORC readers with `orc.schema.evolution.case.sensitive=true`, Spark with `spark.sql.caseSensitive=true`, or pipelines that expected `md5` rather than `MD5`) will see the inverse problem: null values or schema mismatches when reading new files. Directories that mix pre-upgrade files (lowercase nested names) with post-upgrade files (original case) will contain inconsistent nested-schema shapes for the same logical column, which case-sensitive schema merging cannot reconcile.
  - **Migration Guide**:
    - **Mixed-version directories**: Re-materialize the directory so every file is produced by the new version, or write pre- and post-upgrade files into separate directories and read them independently.
    - **Case-sensitive consumers**: Configure the reader for case-insensitive schema evolution where supported, or remap the column at read time.
    - **Case-only sibling fields** (for example `MD5` and `md5` in the same struct): now representable; case-insensitive downstream consumers (such as Hive) may treat them as ambiguous — disambiguate at the source if needed.

- **Breaking Change: Google Bigtable Source `scan_row_limit` is now a per-split cap**
  - **Affected component**: `seatunnel-connectors-v2/connector-google-bigtable`
  - **Description**: The enumerator now partitions a table (or the configured `start_rowkey` / `end_rowkey` range) into tablet-sized splits via `sampleRowKeys`. `scan_row_limit` is still applied with `query.limit(...)` once per split in the reader. Before this change the source always produced exactly one split, so `scan_row_limit` acted as a table-wide row cap. After this change a table with multiple tablets yields multiple splits even when `parallelism = 1` (the single reader is assigned every split), and the job-level upper bound is about `scan_row_limit × split count`. See [Google Bigtable Source](../../connectors/source/GoogleBigtable.md#scan_row_limit-int).
  - **Impact**: Existing jobs that set `scan_row_limit` to bound total output (sampling, testing, cost control, or downstream capacity) can read far more rows after upgrade with no config change.
  - **Migration Guide**: If you need a table-wide cap, narrow the scan with `start_rowkey` / `end_rowkey`, or lower `scan_row_limit` so that `scan_row_limit × expected split count` stays within the previous budget. To keep the previous single-split behavior, the connector still falls back to one split when sampling fails, returns no keys, or the intersection is empty — that is not a supported way to pin the old cap. (#11876)
- **CDC Connector: restored state for tables removed from the capture set is no longer reused**
  - **Affected component**: `seatunnel-connectors-v2/connector-cdc/connector-cdc-base` and CDC connectors built on it.
  - **Description**: When a CDC job restores from a checkpoint or savepoint, SeaTunnel now filters per-table incremental state against the currently captured table set before assigning the restored split. State for tables that have been removed from the job's capture configuration is not reused. If table discovery is unavailable or returns no tables, SeaTunnel keeps the restored state unchanged to avoid discarding checkpoint metadata during a transient source-database problem.
  - **Impact**: A job that removes captured tables and then restores from an older checkpoint no longer attempts to resume incremental state for those removed tables. This avoids restore failures caused by stale table metadata. The behavior applies only during checkpoint/savepoint restore; newly started jobs are unchanged.
  - **Migration Guide**: No configuration change is required. Before restoring an existing CDC job after changing its capture table set, verify that the removed tables are intentionally no longer part of the job.

- **Breaking Change: Iceberg Connector — source table primary key is no longer silently inherited**
  - **Affected component**: `seatunnel-connectors-v2/connector-iceberg`
  - **Description**: `SchemaUtils.toIcebergSchema()` previously fell back to the CDC source
    table's primary key when `iceberg.table.primary-keys` was not explicitly configured. This
    silently set `identifier-field-ids` on auto-created Iceberg tables, activating equality-delete
    semantics and causing silent INSERT data loss in append-only CDC pipelines
    (see [#10747](https://github.com/apache/seatunnel/issues/10747)). The fallback has been
    removed.
  - **Impact**: Jobs that set `iceberg.table.upsert-mode-enabled=true` without an explicit
    `iceberg.table.primary-keys` will now fail at startup with a clear `IllegalArgumentException`.
    Jobs that relied on implicit PK inheritance to drive upsert semantics must now set
    `iceberg.table.primary-keys` explicitly.
  - **Migration Guide**:
    - **Upsert mode jobs**: Add `iceberg.table.primary-keys = "<your key columns>"` to the Iceberg
      sink config.
    - **Append-only CDC jobs**: No action needed — omitting `iceberg.table.primary-keys` now
      correctly routes writes through the pure append writer with no equality deletes.
    - **Existing Iceberg tables** that already have `identifier-field-ids` stored in their
      Glue/Hive metastore schema are not affected at runtime; only newly auto-created tables change
      behavior.

- **Breaking Change: File source connectors reject POI-engine Excel files larger than `poi_excel_max_file_size` (default 50 MB)**
  - **Affected component**: `seatunnel-connectors-v2/connector-file` (LocalFile, HdfsFile, S3File, FtpFile, SftpFile, OssFile, OssJindoFile, ObsFile, CosFile)
  - **Description**: Apache POI fully materializes an Excel workbook into memory before any row can be read, which can drive a Zeta worker into heavy GC pressure or OOM on large `.xls`/`.xlsx` files. A new `poi_excel_max_file_size` option (default 50 MB) now makes POI reject an Excel file that exceeds the limit before the workbook is built. The guard covers both plain and archived (ZIP/TAR/TAR_GZ/GZ) Excel entries, and applies only when `excel_engine = POI` (the default); the streaming `excel_engine = EasyExcel` path is not bound by this limit.
  - **Impact**: Existing jobs that read POI-engine Excel files larger than 50 MB - which previously succeeded at the cost of heavy memory pressure - will now fail fast with a `FileConnectorException` instead of potentially OOMing the worker.
  - **Migration Guide**: For POI jobs that must read large Excel files and have sufficient worker memory, raise the limit with `poi_excel_max_file_size = <bytes>`. Otherwise switch to `excel_engine = EasyExcel`, which streams rows lazily and is not subject to the limit.

- **Breaking Change: Prometheus Sink `flush_interval` option removed**
  - **Affected component**: `seatunnel-connectors-v2/connector-prometheus`
  - **Description**: The Prometheus Sink no longer starts its own background flush thread. The connector-level `flush_interval` option has been removed. Timer-based flushing is now driven by the engine through `sink.flush.interval` in the job `env` block, which is **supported only by the Zeta engine**.
  - **Impact**:
    - **Spark and Flink lose sub-checkpoint timer-based flushing.** The removed `flush_interval` scheduler was a plain connector-owned thread that ran on all engines. Its replacement, `sink.flush.interval`, is a Zeta engine primitive; the Spark and Flink sink writer contexts do not implement it, so there is no periodic timer flush on those engines. On Spark and Flink the buffer is flushed when it reaches `batch_size`, on checkpoint (the sink flushes in `prepareCommit()`), and when the writer is closed. Buffered points are therefore bounded by the checkpoint interval rather than held until the job stops; for lower latency between checkpoints, tune `batch_size` accordingly.
    - A leftover `flush_interval` key in the `Prometheus` sink block is rejected only when the config is validated with `--check` / `--dry-run=static` / `--dry-run=connect` (which run `validateUnknownKeys`). A directly submitted job silently ignores the stray key; the connector logs a warning once per sink writer at startup instead (so a job with parallelism N, multiple tables, or replicas logs it multiple times).
  - **Migration Guide**: Remove `flush_interval` from the `Prometheus` sink block. To keep timer-based flushing on Zeta, set `sink.flush.interval` (milliseconds) in the job `env` block. On Spark and Flink, buffered points are flushed on each checkpoint; tune `batch_size` for lower latency between checkpoints. The `batch_size` trigger and the final flush on writer close are unchanged on all engines.

- **Breaking Change: File connectors reject `DOCTYPE` declarations in XML input (XXE hardening)**
  - **Affected component**: `seatunnel-connectors-v2/connector-file/connector-file-base` (`XmlReadStrategy`), and every file source built on it: LocalFile, HdfsFile, S3File, OssFile, OssJindoFile, CosFile, FtpFile, SftpFile (`file_format_type = xml`)
  - **Description**: The XML reader previously parsed user-supplied files with a default dom4j `SAXReader`, leaving DTD processing and external entity resolution at their JAXP defaults. A crafted `DOCTYPE`/external-entity payload could disclose local worker-node files, trigger SSRF-style fetches, or exhaust memory via entity expansion ("billion laughs"). `XmlReadStrategy` now routes every parse through a hardened reader that enables JAXP secure processing, rejects any `<!DOCTYPE ...>` declaration outright, disables external general/parameter entities and external DTD loading, and installs a deny-all `EntityResolver` as a parser-agnostic backstop.
  - **Impact**: XML files that previously parsed successfully only because they carried a `<!DOCTYPE ...>` declaration — even a benign one with no external `SYSTEM`/`PUBLIC` reference — now fail with `FileConnectorException(FILE_READ_FAILED)`. There is no configuration option to opt back into the previous behavior.
  - **Migration Guide**: Remove the `DOCTYPE` declaration from XML files before ingesting them with SeaTunnel, or pre-process/re-export the file without it. Well-formed XML without a `DOCTYPE` declaration is unaffected. (#11250)

### CDC Connector Changes

- **Deprecation: inherited CDC sink schema-change no-op will be rejected after the compatibility window**
  - **Affected component**: CDC jobs with `schema-changes.enabled = true` and a sink writer that does not implement `SupportSchemaEvolutionSinkWriter`
  - **Description**: In `evolve` mode, both supported Flink sink paths prefer `SupportSchemaEvolutionSinkWriter` and retain explicitly overridden deprecated `SinkWriter.applySchemaChange` with a warning. For one release, a writer that inherits the default no-op also logs a warning and drops the event. This fallback will be removed in the next release. (#11162)
  - **Impact**: Existing CDC jobs whose writer only inherits the deprecated no-op keep running during the compatibility window, but still do not evolve the sink schema and will fail after the fallback is removed.
  - **Migration Guide**: Implement an idempotent `SupportSchemaEvolutionSinkWriter` for end-to-end evolution. Alternatively disable `schema-changes.enabled`, or exclude event types the sink should not receive. Use `schema-changes.behavior = ignore` only for comment-only changes; it does not suppress row-layout changes.

### Transform Changes

- **Behavior change: AMAZON embedding honors retry options**
  - **Affected component**: `Embedding` transform with `model_provider = AMAZON`.
  - **Description**: Configured SeaTunnel retry and backoff options now reach the Bedrock runtime. Previously, the transform ignored these settings and used one SeaTunnel attempt.
  - **Impact and migration**: Configured `model_retry_max_attempts` values greater than 1 now enable SeaTunnel retries, which may incur additional model charges; use 1 to retain a single SeaTunnel attempt. The default remains 1. The SDK's own retry and timeout behavior is unchanged; `model_request_timeout_ms` is not currently applied to Bedrock calls.

- **[BREAKING]** SQL Transform `PARSEDATETIME`, `TO_DATE`, and `IS_DATE` functions now only accept whitelisted datetime format patterns. Custom format patterns that were previously accepted will now fail at runtime. The supported patterns are:
  - DateTime: `yyyy-MM-dd HH:mm:ss`, `yyyy-MM-dd HH:mm:ss.SSS`, `yyyy-MM-dd'T'HH:mm:ss`, `yyyy-MM-dd'T'HH:mm:ss.SSS`, `yyyy/MM/dd HH:mm:ss`, `yyyy/MM/dd HH:mm:ss.SSS`, `yyyyMMddHHmmss`
  - Date: `yyyy-MM-dd`, `yyyy/MM/dd`, `yyyyMMdd`
  - Time: `HH:mm:ss`, `HH:mm:ss.SSS`, `HHmmss`

  **Exception Type Change**: Invalid datetime format patterns now throw `SeaTunnelRuntimeException` instead of `TransformException`. If you have error handling or monitoring systems that catch `TransformException` for datetime parsing errors, you will need to update them to handle `SeaTunnelRuntimeException`.

  **Migration Guide**: If you are using custom datetime format patterns in `PARSEDATETIME`, `TO_DATE`, or `IS_DATE` functions, you must update your queries to use one of the supported patterns above. If your data uses a different format, you may need to preprocess the input data to match a supported format, or use string manipulation functions to transform the format before parsing.
- **[BREAKING]** Several transform plugins now perform stricter submission-time config validation via declarative `OptionRule`. Configs that previously passed submission but failed at runtime will now be rejected at submission time with a descriptive `OptionValidationException`:

  | Transform | Newly Rejected Config | Previous Behavior | Migration |
  |-----------|----------------------|-------------------|-----------|
  | `DefineSinkType` | `columns` entries with null/empty `column` or `type` | Runtime NPE or undefined behavior | Ensure every entry has non-empty `column` and `type` fields |
  | `DefineSinkType` | `columns` with duplicate column names | Silent override or runtime conflict | Remove duplicate column entries |
  | `FieldEncrypt` | `max_field_length` set to ≤ 0 | Ignored or unexpected truncation | Set `max_field_length` to a positive integer, or remove the option to use the default |
  | `DynamicCompile` | `compile_pattern = SOURCE_CODE` without a non-blank `source_code` | Runtime compilation failure | Provide `source_code` when using `SOURCE_CODE` pattern |
  | `DynamicCompile` | `compile_pattern = ABSOLUTE_PATH` without a non-blank `absolute_path` | Runtime file-read failure | Provide `absolute_path` when using `ABSOLUTE_PATH` pattern |

  **Migration Guide**: Review your transform configs against the table above. If any of your existing configs match a "Newly Rejected" pattern, update them before upgrading. The error messages at submission time now clearly identify which option is invalid and why.
- **[BREAKING]** SQL Transform `CEIL` / `CEILING`, `FLOOR` and `TRUNC` / `TRUNCATE` now return the data type of their
  argument, as their documentation has always specified. Previously `CEIL` and `FLOOR` declared `INT` and `TRUNC`
  declared `DOUBLE` regardless of the input type, which silently produced wrong values:

  | Expression | Input | Previous result | Current result |
  |------------|-------|-----------------|----------------|
  | `CEIL(bigint_col)` | `9007199254740993` | `1` | `9007199254740993` |
  | `FLOOR(double_col)` | `1.0E18` | `2147483647` | `1.0E18` |
  | `TRUNC(bigint_col)` | `9007199254740993` | declared `DOUBLE`, returned a `Long` | `9007199254740993` |

  **Migration Guide**: If a downstream sink column was created against the old `INT` / `DOUBLE` output type, widen it to
  match the source column type (for example `BIGINT` for `CEIL(bigint_col)`), or wrap the expression in an explicit
  `CAST(... AS INT)` to keep the previous schema. Expressions over `INT` columns are unaffected.
- **[BREAKING]** SQL Transform `ROUND`, `TRUNC` / `TRUNCATE` and `MOD` no longer round-trip their arguments through
  `double`, so `DECIMAL` and large `BIGINT` values keep full precision. For example
  `ROUND(CAST('12345678901234567890.987654321' AS DECIMAL(38,9)), 2)` previously returned
  `12345678901234567000.00` and now returns `12345678901234567890.99`, and `MOD(9007199254740993, 2)` previously
  returned `0` and now returns `1`. Jobs that (intentionally or not) depended on the old lossy values will see
  different — now correct — output.
- **[BREAKING]** SQL Transform arithmetic on `DECIMAL` columns is now exact, and division rounds to nearest:
  - Operands of `+`, `-`, `*` and `/` were previously converted with `BigDecimal.valueOf(value.doubleValue())`, which collapsed them to a `double` and discarded everything beyond ~17 significant digits. Values now keep full precision — for example, on `DECIMAL(38,2)` columns `123456789012345678.99 + 0.01` returns `123456789012345679.00` instead of `123456789012345680.01`.
  - Division now uses `RoundingMode.HALF_UP` instead of `RoundingMode.UP`. `UP` always rounded away from zero, so at scale 2 `10 / 3` returned `3.34` instead of `3.33`, and `1 / 1000` returned `0.01` instead of `0.00`.
  - `%` (`MOD`) is unaffected; it already delegated to the `MOD` function rather than converting operands itself.
  - `*` now rounds its result to the scale declared for the output column (`HALF_UP`), the same way `/` already did. Exact multiplication produces a result whose scale is the sum of the operand scales, while the column is declared as `DECIMAL(max(precision), max(scale))`; emitting the wider value would break sinks that encode against the declared schema. On `DECIMAL(38,2)` columns `10.25 * 3.75` returns `38.44`, where the old lossy conversion happened to return `38.4375` for these particular values.
  - Dividing by a zero `DECIMAL` now fails with a `TransformException` naming the operation, where the underlying cause was previously `java.lang.ArithmeticException("/ by zero")`. The failing expression was already reported either way, since the SQL engine wraps anything thrown while evaluating an expression; only the cause type changed. This matches how `MOD` by zero has always been reported.

  **Migration Guide**: Results that were previously inflated by the old rounding mode, or truncated by the `double` conversion, will change. Multiplication results may now carry *fewer* decimal places than before: the old conversion sometimes emitted a value wider than the declared column scale, and that value is now rounded down to it, so a job reading `38.4375` from a `DECIMAL(38,2)` column will read `38.44` after upgrading. Any code that inspects the *cause* of a division failure and matches on `ArithmeticException` should be updated to expect `TransformException`. If a downstream system was reconciled against the old values, re-baseline it after upgrading. Any workaround that compensated for the old behavior (for example subtracting a correction term after a division) should be removed.
- **[BREAKING]** SQL Transform `ABS`, and `ROUND` / `CEIL` / `CEILING` / `FLOOR` with a negative digit count, now
  fail with a `TransformException` when the result does not fit the argument's own data type, instead of silently
  wrapping around to a wrong — usually negative — value:

  | Expression | Argument type | Previous result | Current result |
  |------------|---------------|-----------------|----------------|
  | `ABS(-2147483648)` | `INT` | `-2147483648` | `TransformException` |
  | `ABS(-9223372036854775808)` | `BIGINT` | `-9223372036854775808` | `TransformException` |
  | `ROUND(2147483647, -1)` | `INT` | `-2147483646` | `TransformException` |
  | `ROUND(9223372036854775807, -1)` | `BIGINT` | `-9223372036854775806` | `TransformException` |
  | `CEIL(32767, -1)` | `SMALLINT` | `-32766` | `TransformException` |
  | `FLOOR(-2147483648, -1)` | `INT` | `2147483646` | `TransformException` |

  `ABS` has always been documented this way — "ABS(-2147483648) should be 2147483648, but this value is not allowed
  for this data type. It leads to an exception" — the implementation simply never did it. `TRUNC` / `TRUNCATE` round
  toward zero and so can never grow a value out of its own range; they are unaffected, as are `FLOAT`, `DOUBLE` and
  `DECIMAL` arguments.

  **Migration Guide**: A job that previously emitted these wrapped values now fails on the row that overflows. Cast
  the argument to a wider type to keep the job running — `ABS(CAST(int_col AS BIGINT))` or
  `ROUND(CAST(int_col AS BIGINT), -1)` — or filter the offending rows out upstream. If a downstream system was
  reconciled against the old wrapped values, re-baseline it after upgrading.

- **[BREAKING]** SQL Transform now dispatches `TINYINT` and `SMALLINT` arguments correctly in the numeric
  functions that previously omitted them. `ROUND` / `CEIL` / `CEILING` / `FLOOR` / `TRUNC` / `TRUNCATE` had no
  `TINYINT` branch, so a `TINYINT` argument fell through the type switch and was returned unrounded, with no
  exception and no log line. `ABS` and `SIGN` had no `TINYINT` or `SMALLINT` branch and rejected those columns
  outright:

  | Expression | Argument type | Previous result | Current result |
  |------------|---------------|-----------------|----------------|
  | `ROUND(44, -1)` | `TINYINT` | `44`, silently not rounded | `40` |
  | `CEIL(44, -1)` | `TINYINT` | `44`, silently not rounded | `50` |
  | `ROUND(127, -1)` | `TINYINT` | `127`, silently not rounded | `TransformException`, `130` exceeds `TINYINT` |
  | `ABS(-44)` | `TINYINT` | `TransformException`, "Unsupported arg type" | `44` |
  | `ABS(-300)` | `SMALLINT` | `TransformException`, "Unsupported arg type" | `300` |
  | `SIGN(-44)` | `TINYINT` | `TransformException`, "Unsupported arg type" | `-1` |

  The same type switch also gained a `default` branch, so any numeric type it does not handle now fails with a
  `TransformException` instead of being returned unrounded. `SIGN` on a `DECIMAL` argument now uses
  `BigDecimal.signum()` rather than a `double` conversion, so a value smaller than `Double.MIN_VALUE` reports its
  true sign instead of `0`.

  **Migration Guide**: A job with a `TINYINT` column that silently skipped rounding now receives the rounded value;
  if a downstream system was reconciled against the old unrounded output, re-baseline it after upgrading. If a
  rounded `TINYINT` no longer fits its own type, cast the argument to a wider type — `ROUND(CAST(tiny_col AS INT), -1)`
  — or filter the offending rows out upstream. Queries that worked around the `ABS` / `SIGN` rejection by casting
  (`ABS(CAST(tiny_col AS INT))`) continue to work unchanged and can be simplified at your convenience.

## 2.3.13

### API Changes

- **Breaking Change: Engine REST table metrics key format**
  - **Affected component**: SeaTunnel Engine REST API (job metrics in `/job-info`)
  - **Description**: To support multiple Sources/Sinks/Transforms processing the same table, the key format of table-level metrics has changed from `{tableName}` to `{VertexIdentifier}.{tableName}` (for example, `Sink[0].fake.user_table`).
  - **Impact**: Existing Grafana dashboards, Prometheus alert rules, and custom monitoring integrations that reference the old keys must be updated.

  **Before**
  ```json
  {
    "TableSinkWriteCount": {
      "fake.user_table": "15"
    }
  }
  ```

  **After**
  ```json
  {
    "TableSinkWriteCount": {
      "Sink[0].fake.user_table": "10",
      "Sink[1].fake.user_table": "5"
    }
  }
  ```

### Transform Changes

- DataValidator transform: In `row_error_handle_way = ROUTE_TO_TABLE` mode, the routed error row `table_id` now includes the upstream database/schema prefix (for example, `db1.ffp` / `db1.schema1.ffp` instead of `ffp`).
- Adjusted SQL Transform date & time functions:
  - `DATEDIFF(<start>, <end>, 'MONTH')` now returns the total number of months between the two dates across years (for example, from `2023-01-01` to `2024-03-01` returns `14` instead of `15`).
  - `WEEK(<datetime>)` now returns the ISO week number directly (previous behavior added an extra `+1` to the ISO week value).
