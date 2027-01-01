---
sidebar_position: 10
---

# Connector FAQ

This page covers common startup failures and links to FAQs for individual connectors.

These FAQ sections are intended to be quick navigation, not a second source of truth. For exact
option names, defaults, and full examples, always use the connector option table and linked
detailed sections on the connector page itself.

For general SeaTunnel questions (engine setup, variable substitution, scheduling, etc.) see the [General FAQ](../faq.md).

---

## Why do I get `API-06: Factory initialize failed`?

This error reports a failure while SeaTunnel creates or prepares a connector. Read the
`Caused by` chain in the submission output or in the engine log that handled the request.
Choose the next check based on the nested error.

| Nested error | What to check |
| --- | --- |
| Could not find a factory for the identifier | Compare the connector name in the submitted job with the available factory identifiers in the log. Verify that the connector package for your SeaTunnel version is installed where the job is parsed and run. |
| `ClassNotFoundException`, `NoClassDefFoundError`, or `NoSuchMethodError` | Identify the class or method in the error. Check driver and dependency placement and versions on the affected nodes. The JDBC connector package and the database vendor's driver are separate JARs. |
| A required option is missing or a value is invalid | Use the source or sink options for your exact connector and SeaTunnel version. Check the config that was actually submitted. |
| Connection refused, authentication failed, or a TLS error | Check connectivity, permissions, and certificate trust from the process that tried to connect. |

See [Diagnose Runtime Logs](../engines/zeta/log-analysis-with-ai.md) for an example exception chain
and [Connector Isolated Dependency Loading](./connector-isolated-dependency.md) for dependency layout.

## CDC Connectors

Change Data Capture connectors read real-time change events (INSERT / UPDATE / DELETE) from database transaction logs.

| Connector | Common FAQ Topics |
|---|---|
| [MySQL CDC](./source/MySQL-CDC.md#faq) | Required permissions, binlog settings, replica support, tables without primary keys, snapshot phase, DDL propagation, `server-id` conflicts, snapshot performance, timezone/charset |
| [PostgreSQL CDC](./source/PostgreSQL-CDC.md#faq) | Required permissions, logical decoding plugins, replica support, tables without primary keys, replication slot management, replication lag |
| [Oracle CDC](./source/Oracle-CDC.md#faq) | LogMiner permissions, supplemental logging, CDB/PDB multi-tenant, tables without primary keys, LogMiner performance, supported Oracle versions |

---

## Message Queue Connectors

| Connector | Common FAQ Topics |
|---|---|
| [Kafka Source](./source/Kafka.md#faq) | `start_mode` options, filtering by message key, supported formats, SASL/Kerberos authentication, consumer group offset commit |
| [Kafka Sink](./sink/Kafka.md#faq) | Automatic topic creation, `partition_key_fields` behavior, exactly-once delivery, SASL/Kerberos authentication, supported formats |

---

## Sink Connectors

### OLAP / Analytical Stores

| Connector | Common FAQ Topics |
|---|---|
| [Doris Sink](./sink/Doris.md#faq) | Automatic table creation, exactly-once with 2PC, "Label already exists" error, DELETE propagation, column case sensitivity, Stream Load format |
| [StarRocks Sink](./sink/StarRocks.md#faq) | Automatic table creation, upsert and DELETE support, `labelPrefix` usage, column case sensitivity, `nodeUrls` vs `base-url` |
| [ClickHouse Sink](./sink/Clickhouse.md#faq) | Automatic table creation, batch write performance, supported data types, "Table doesn't exist" error |

### Relational Databases

| Connector | Common FAQ Topics |
|---|---|
| [JDBC Sink](./sink/Jdbc.md#troubleshooting) | Automatic table creation, exactly-once with XA transactions, upsert / primary key configuration, multi-table writing, missing JDBC driver |

### Data Lakes / File Systems

| Connector | Common FAQ Topics |
|---|---|
| [Hive Sink](./sink/Hive.md#faq) | Supported file formats, partitioned tables, Kerberos authentication, small file problem, schema evolution |

---

## Tips for Finding Answers

1. **Connector-specific issues** → go directly to the connector's page and scroll to its **FAQ** section.
2. **Type and schema questions** (e.g., JSON schema, Debezium schema, Oracle CLOB, MySQL TINYINT, ORC/Parquet mapping) → see [Type and Schema FAQ](./type-schema-faq.md).
3. **File and object storage questions** (e.g., MinIO/S3, small files, save modes, multi-table file paths) → see [File and Object Storage FAQ](./file-object-storage-faq.md).
4. **Cross-connector sink write topics** (e.g., "`generate_sink_sql` vs `query`", "`schema_save_mode`", "`data_save_mode`", or `enable_upsert`) → see [Sink Write Modes and Save Modes](./common-options/sink-write-modes.md).
5. **Other cross-connector topics** (e.g., "does SeaTunnel support CDC?") → see the [General FAQ](../faq.md).
6. **Still stuck?** → search the [GitHub Issues](https://github.com/apache/seatunnel/issues) or reach out via the [mailing list](https://lists.apache.org/list.html?dev@seatunnel.apache.org).
