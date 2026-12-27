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

# Dirty record collection and validation

Dirty handling is optional on **Flink** and **Spark** engines. On the SeaTunnel **Zeta** engine, `dirty.collector` and `dirty.validator` are ignored without failing or warning — use [Error Handling (`sink_error_handler`)](error-handling.md) on Zeta instead. With neither `dirty.collector` nor `dirty.validator`, existing sink behavior is unchanged.

An optional validator can reject a `SeaTunnelRow` before it reaches the sink and send that exact row (along with any diagnostic message or exception) to its collector. Every delegate write exception still fails the write, including classified row errors: a buffered batch failure may concern an earlier row. Configuring an active `dirty.collector` without `dirty.validator` logs a planning-time `WARN` and collects no records (so `threshold` is never triggered) unless a sink with exact row attribution explicitly invokes `context.getDirtyRecordCollector()`.

## Configuration and precedence

Both blocks can be placed in `env` or a sink. A sink-level `dirty.collector` replaces the complete `env` collector block; its fields are not merged individually. The validator block inherits independently from `env` when the sink omits it. An explicit sink-level `null` block disables that inherited collector or validator.

Unknown collector/validator types or initialization errors fail explicitly during job planning on both Flink and Spark. An absent collector uses `noop`; a present collector block must contain a non-blank `type`. A configured validator must include `type` and requires an active collector. Validator errors fail the job rather than silently accepting the record.

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
  dirty.collector = {
    type = "log"
    threshold = 1
    fail_on_threshold = true
    include_stack_trace = false
    log_payload = "false"
  }
}
source {
  FakeSource {
    row.num = 5
    schema.fields { id = int, name = string }
  }
}
sink {
  Kafka {
    topic = "clean_events"
    bootstrap.servers = "kafka:9092"
  }
}
```

The example above configures only `dirty.collector` to illustrate block placement and precedence: without `dirty.validator`, job planning logs a `WARN` and no records reach the collector (so `threshold` is never triggered) unless a sink explicitly invokes `context.getDirtyRecordCollector()`. See [Custom SPI implementations](#custom-spi-implementations) below for combining `dirty.collector` with `dirty.validator`.

## Built-in collectors

`type = "noop"` (alias `none`) performs no collection. `type = "log"` logs dirty records and maintains a local per-collector-instance `AtomicLong` counter. `threshold` is evaluated per collector/task instance, not as a globally enforced or checkpoint-persisted total across Flink or Spark tasks. When `fail_on_threshold = true`, reaching the threshold throws `DirtyRecordThresholdExceededException` (wrapped in Flink's `SuppressRestartsException` to avoid non-durable counter restart loops; Spark task retries still follow `spark.task.maxFailures`). Restarts or retries can reset or replay counts and collection side effects; custom collectors must provide their own durable recovery and deduplication when required.

| log collector option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `log_level` | string | `ERROR` | `ERROR`, `WARN`, `INFO` or `DEBUG` (case-insensitive); other values fail fast during initialization. |
| `log_first_n_records` | long | `10` | Log the first N dirty records per collector; must be non-negative. |
| `log_every_n_records` | long | `1000` | Also log every Nth record; must be positive. Set `1` to explicitly log every record. |
| `include_stack_trace` | boolean | `false` | Include the full exception stack trace in the log message. When `mask_fields` is non-empty, only the exception class name is logged. |
| `threshold` | long | `-1` | Count at which the threshold action runs; non-positive disables it. |
| `fail_on_threshold` | boolean | `false` | Throw when count reaches or exceeds a positive threshold; otherwise warn once per collector instance. Requires a positive `threshold`. |
| `log_payload` | string | `false` | `false` logs arity, `fields` logs field names, `full` logs values; other values fail fast during initialization. |
| `mask_fields` | list of strings | `[]` | Trimmed, case-insensitive non-blank field names masked when logging full values. |

Unknown keys, `null` option values, or `fail_on_threshold = true` with a non-positive `threshold` in `dirty.collector` (when `type = "log"`) fail fast during initialization.

The log collector samples diagnostics by default: the first 10 records and every 1000th record thereafter. Sampling is local to each collector instance. Every record still increments the counter and evaluates the threshold, including unsampled records and records whose configured log level is disabled. Payload and exception formatting runs only for enabled samples. On close, the collector emits at most one summary of observed, logged and suppressed records at the configured level. Use `log_every_n_records = 1` only when per-record diagnostics are required.

Keep payload logging disabled for data that must not appear in logs. If full payload logging is deliberately enabled, configure `mask_fields` for sensitive fields. Configured `mask_fields` entries are trimmed and matched case-insensitively; if any entry matches no column in the resolved table schema, the collector logs a one-time `WARN`. When `mask_fields` is non-empty and authoritative field-name mapping is unavailable (for example due to missing schema metadata or a row-arity mismatch), the log collector fails closed and masks every field value instead of logging raw values under positional names. When `mask_fields` is non-empty, free-text `errorMessage` values are redacted (`<redacted>`) and only exception class names are logged even if `include_stack_trace = true`. Without `mask_fields`, `include_stack_trace` defaults to `false`, and custom validators should still avoid embedding sensitive raw column values in `ValidationResult` messages. Validation requires an active collector; `noop` cannot silently discard rejected records.

## Custom SPI implementations

A collector implements `DirtyRecordCollectorProvider` (`getType`, `createCollector`) and returns a serializable `DirtyRecordCollector`. A validator implements `DirtyDataValidator` and returns `ValidationResult.clean()` or a dirty result from `validate(row, catalogTable)`. Register provider and validator class names in:

```text
META-INF/services/org.apache.seatunnel.api.table.factory.Factory
```

Initialization runs during job planning and the policy is serialized to workers. There is no worker-side init callback after deserialization. Keep policy state serializable, and lazily create worker resources when needed; do not depend on live transient resources opened by the planning instance. Implement `close()` for resources owned by each instance.

Package the implementation and service entry in a JAR available to both job planning and the engine's worker/translation classloaders (for example via `env.jars`). Select a collector by its provider type. Select a validator by its factory identifier or class name:

```hocon
env {
  jars = "file:///path/to/my-dirty-extensions.jar"
}
sink {
  Kafka {
    topic = "clean_events"
    bootstrap.servers = "kafka:9092"
    dirty.collector { type = "log", threshold = 1, fail_on_threshold = true }
    dirty.validator { type = "com.example.RequiredFieldsValidator" }
  }
}
```

## Runtime boundaries

The configured wrapper runs around real sink writers on Flink and Spark. Only single-table inputs and single-table writers are supported. Active dirty handling rejects multiple input catalog tables during planning, including per-table sink-template fallback; policies are resolved before sink preparation and save-mode side effects. Multi-table-capable sinks implementing `SupportMultiTableSink` or `MultiTableSink` (such as `Jdbc`, `Console`, `Doris`, `StarRocks`, `Elasticsearch`, `Iceberg`, `Paimon`, `Hudi`, `Hive` and CDC sinks) are rejected during planning even for one input table, before invoking their save-mode handlers; single-table sinks (such as `Kafka`, `ClickHouseFile`, `Milvus`, `Neo4j`, `Sls`, or `Cassandra` with `async_write = false`) are supported. At writer startup, active dirty handling rejects `MultiTableSinkWriter` and writers declaring row-error routing or deferred terminal outcomes via `SinkWriter.Context` (connectors that issue internal asynchronous writes without declaring deferred terminal outcomes still run validation only before `write`, and their asynchronous write errors propagate unchanged). Without dirty handling, existing paths keep their original behavior.

Validation runs before `write`. On Flink, when dirty handling is active, `SinkDirtyRecordCount` is registered for validator-rejected rows (excluding the terminal row that aborts the task by throwing `DirtyRecordThresholdExceededException` when `fail_on_threshold = true`), and rejected rows are excluded from `SinkWriteCount`, `SinkWriteBytes` and `SinkWriteQPS`; Spark does not currently expose an equivalent dirty-record metric. All delegate write exceptions propagate unchanged, so batch or latched flush failures cannot collect a healthy current row by mistake. Schema-capable delegates retain their schema callbacks and physical sink-table identity, delegates inheriting the default no-op `applySchemaChange` continue to drop unsupported schema-change events without advancing cached metadata, and the wrapper updates its cached table metadata only after a schema-capable delegate successfully applies a schema change event (clearing it to fail closed if an unrecognized event omits post-change metadata). Errors during commit, checkpoint, schema changes and close still propagate through their existing lifecycle. Policy instances are closed after planning/injection on the client/driver (before Spark executes `.save()`) and on writer close, abort, or writer-factory failure on workers; the wrapper does not add durable error storage or replay. Use a custom collector when durable rejected-record storage is required.
