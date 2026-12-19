import ChangeLog from '../changelog/connector-iceberg.md';

# Apache Iceberg

> Apache Iceberg sink connector

## Support Iceberg Version

- 1.10.2, writing tables of format version 1, 2 and 3

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Sink connector for Apache Iceberg. It supports CDC writes, automatic table creation, table schema evolution, and multi-table write jobs.

## Key features

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table write](../../introduction/concepts/connector-v2-features.md)

## Supported DataSource Info

| Datasource | Dependent |                                   Maven                                   |
|------------|-----------|---------------------------------------------------------------------------|
| Iceberg    | hive-exec | [Download](https://mvnrepository.com/artifact/org.apache.hive/hive-exec)  |
| Iceberg    | libfb303  | [Download](https://mvnrepository.com/artifact/org.apache.thrift/libfb303) |

## Database Dependency

> In order to be compatible with different versions of Hadoop and Hive, the scope of hive-exec in the project pom file are provided, so if you use the Flink engine, first you may need to add the following Jar packages to <FLINK_HOME>/lib directory, if you are using the Spark engine and integrated with Hadoop, then you do not need to add the following Jar packages.

```
hive-exec-xxx.jar
libfb303-xxx.jar
```

> Some versions of the hive-exec package do not have libfb303-xxx.jar, so you also need to manually import the Jar package.

## Data Type Mapping

| SeaTunnel Data type | Iceberg Data type |
|---------------------|-------------------|
| BOOLEAN             | BOOLEAN           |
| TINYINT             | INTEGER           |
| SMALLINT            | INTEGER           |
| INT                 | INTEGER           |
| BIGINT              | LONG              |
| FLOAT               | FLOAT             |
| DOUBLE              | DOUBLE            |
| DATE                | DATE              |
| TIME                | TIME              |
| TIMESTAMP           | TIMESTAMP         |
| TIMESTAMP_TZ        | TIMESTAMPTZ       |
| STRING              | STRING            |
| BYTES               | FIXED<br/>BINARY  |
| DECIMAL             | DECIMAL           |
| ROW                 | STRUCT            |
| ARRAY               | LIST              |
| MAP                 | MAP               |

When the sink creates a table with `format-version = 3`, `TIMESTAMP` and `TIMESTAMP_TZ` columns with nanosecond precision (column scale 9, for example an Iceberg `timestamp_ns` column read by the Iceberg source) are created as `TIMESTAMP_NS` and `TIMESTAMPTZ_NS`. These types only hold values from the year 1677 to 2262; a value outside that range fails the write. Other scales, nested fields, columns added by schema evolution and tables of format version 1 and 2 keep microsecond timestamps. On the Spark engine, rows carry `TIMESTAMP` values in microseconds and `TIMESTAMP_TZ` values in milliseconds, so the extra precision is already cut before it reaches the sink.

Writing into an existing format version 3 table also accepts `TIMESTAMP_NS` and `TIMESTAMPTZ_NS` columns. `UNKNOWN` columns only accept null values. `VARIANT` columns are not supported yet: leave them out of the written rows, which works for Parquet data files only. Tables with `GEOMETRY` or `GEOGRAPHY` columns cannot be written yet.

## Sink Options

| Name                                   | Type    | Required | Default                      | Description                                                                                                                                                                                                                                                                                                               |
|----------------------------------------|---------|----------|------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| catalog_name                           | string  | no       | default                      | User-specified catalog name. default is `default`                                                                                                                                                                                                                                                                         |
| namespace                              | string  | no       | default                      | The iceberg database name in the backend catalog. default is `default`                                                                                                                                                                                                                                                    |
| table                                  | string  | no       | -                            | The iceberg table name in the backend catalog. If not set, the table name of the upstream table is used.                                                                                                                                                                                                                  |
| iceberg.catalog.config                 | map     | yes      | -                            | Specify the properties for initializing the Iceberg catalog, which can be referenced in this file: [CatalogProperties.java](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/CatalogProperties.java)                                                                                                              |
| hadoop.config                          | map     | no       | -                            | Properties passed through to the Hadoop configuration                                                                                                                                                                                                                                                                     |
| iceberg.hadoop-conf-path               | string  | no       | -                            | The specified loading paths for the 'core-site.xml', 'hdfs-site.xml', 'hive-site.xml' files.                                                                                                                                                                                                                              |
| case_sensitive                         | boolean | no       | false                        | Controls whether column name matching is done case-sensitively.                                                                                                                                                                                                                                                           |
| iceberg.table.write-props              | map     | no       | -                            | Properties passed through to Iceberg writer initialization, these take precedence, such as 'write.format.default', 'write.target-file-size-bytes', and other settings, can be found with specific parameters at [TableProperties.java](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/TableProperties.java). |
| iceberg.table.auto-create-props        | map     | no       | -                            | Configuration specified by Iceberg during automatic table creation.                                                                                                                                                                                                                                                       |
| iceberg.table.schema-evolution-enabled | boolean | no       | false                        | Setting to true enables Iceberg tables to support schema evolution during the synchronization process                                                                                                                                                                                                                     |
| iceberg.table.primary-keys             | string  | no       | -                            | Default comma-separated list of columns that identify a row in tables (primary key)                                                                                                                                                                                                                                       |
| iceberg.table.partition-keys           | string  | no       | -                            | Comma-separated partition fields used when creating tables. A literal value applies to every table; `${partition_keys}` uses each upstream table's partition keys when available in its metadata.                                                                                                                         |
| iceberg.table.upsert-mode-enabled      | boolean | no       | false                        | Set to `true` to enable upsert mode, default is `false`                                                                                                                                                                                                                                                                   |
| iceberg.table.overwrite-mode-enabled   | boolean | no       | false                        | Atomically replace the target table or branch with the rows from a batch job |
| schema_save_mode                       | Enum    | no       | CREATE_SCHEMA_WHEN_NOT_EXIST | the schema save mode, please refer to `schema_save_mode` below                                                                                                                                                                                                                                                            |
| data_save_mode                         | Enum    | no       | APPEND_DATA                  | the data save mode, please refer to `data_save_mode` below                                                                                                                                                                                                                                                                |
| custom_sql                             | string  | Required when `data_save_mode` is `CUSTOM_PROCESSING` | -                            | Custom `delete` SQL for `CUSTOM_PROCESSING` data save mode, for example `delete from ... where ...`.                                                                                                                                                                                                                     |
| iceberg.table.commit-branch            | string  | no       | -                            | Default branch for commits                                                                                                                                                                                                                                                                                                |
| multi_table_sink_replica               | int     | no       | 1                            | Replica number for every table writer in multi-table sink mode. Use this when one upstream job writes to multiple Iceberg tables and each table needs more than one sink writer.                                                                                                                                           |
| flush_row_size                         | long    | no       | -                            | Rotate a sink writer after it has handled this many rows, instead of keeping it open until the next checkpoint. Bounds the writer memory of large upsert and CDC loads. Must be greater than 0. Please refer to `flush_row_size` below.                                                                     |
| krb5_path                              | string  | no       | /etc/krb5.conf              | The path of `krb5.conf`, used for Kerberos authentication.                                                                                                                                                                                                                                                                |
| kerberos_principal                     | string  | no       | -                            | The principal for Kerberos authentication.                                                                                                                                                                                                                                                                               |
| kerberos_keytab_path                   | string  | no       | -                            | The keytab file path for Kerberos authentication.                                                                                                                                                                                                                                                                         |

## Sink Option descriptions

### iceberg.table.auto-create-props [map]

Table properties used when the sink creates the table. Set `format-version` to choose the Iceberg table format version; supported values are `1`, `2` and `3`, and Iceberg creates format version 2 tables when it is not set. Any other value fails the job before the table is created. The property only applies to tables the sink creates: an existing table keeps its format version, upgrade it with your Iceberg engine, for example `ALTER TABLE ... SET TBLPROPERTIES ('format-version' = '3')` in Spark.

```hocon
iceberg.table.auto-create-props = {
  "format-version" = "3"
}
```

Format version 3 tables support append, upsert and CDC writes. The sink uses equality deletes for previously committed rows and Puffin deletion vectors for rows invalidated in the current task writer's new data files, for example when the same key changes repeatedly before a checkpoint. It does not scan existing data files to locate deleted rows or rewrite their deletion vectors. Parquet, ORC and Avro data files are supported; the deletion vectors always use Puffin. Format version 2 keeps its existing equality and position delete writers, and remains the default for newly created tables.

### Upsert, CDC writes and checkpoint replay

For partitioned upsert tables, include all partition source columns in the primary key, as required by Iceberg equality deletes. Keep updates for a key on the same sink writer and in source order. A partition-changing update must delete the old key/partition as well as insert the new one; `UPDATE_BEFORE` is ignored in upsert mode, just as for format version 2. Enable checkpointing for streaming jobs.

When a schema change or `flush_row_size` resets the task writer within a checkpoint, later equality deletes must see earlier writer generations in an older snapshot. The sink publishes these generations as ordered commit groups for both format versions 2 and 3, recording each group's payload fingerprints in its snapshot. A failure between groups leaves a visible prefix of the checkpoint; replay through ordinary commit or restore skips the published results and completes the remaining groups. Such a checkpoint is not atomic across groups. A single writer generation, and append-only generations without this delete dependency, still use one snapshot. The snapshot properties `seatunnel.checkpoint-id`, `seatunnel.commit-group` and `seatunnel.commit-group-count` describe the checkpoint and its group. They do not establish publication.

Checkpoint replay is checked in both ordinary and restore commits. The sink records versioned fingerprints of the immutable writer results in `seatunnel.commit-ids` in the same Iceberg snapshot as their data and delete files. Summary size grows by roughly 65 characters per nonempty writer result. Checkpoint IDs remain diagnostic metadata: different jobs may reuse a number without losing their new files. The check is scoped to the configured table branch. For older snapshots without fingerprints, the complete set of files must be found; a partial match fails rather than silently dropping or duplicating data. Manifest-read errors are propagated.

Every unmatched commit, including a fresh job, can read historical manifests for legacy snapshots with the same positive checkpoint ID. The sink reuses these file identities across groups in a single commit call, while checking the current branch ancestry for each group. For an unmatched payload without a positive checkpoint ID, a gap in snapshot ancestry additionally requires scanning live manifests; this compatibility check can scale with the table's file count, including for a fresh batch payload. Fingerprint-matched replay and fresh positive-ID commits do not require this live-file scan.

Retain the snapshot ancestry, manifests and pending data/delete files needed by every checkpoint that may still be restored. Snapshot expiration, branch rollback, or orphan-file cleanup must not remove that recovery evidence. Replay after the relevant history has expired is not covered by this guarantee. A v3 delta writer cleans up its own unprepared files on handled failure or cancellation. Files returned by a successful prepare are left for commit or recovery. As with the engine's single aggregated committer, only one active attempt may publish a given checkpoint payload; concurrent independent jobs with different files are supported, but overlapping attempts for the same payload require engine fencing. No checkpoint serialization or configuration change is required.

### iceberg.table.upsert-mode-enabled [boolean]

When this option is `true`, `iceberg.table.primary-keys` must be configured explicitly. The sink does not inherit primary keys from the source table automatically.

### iceberg.table.partition-keys [string]

Use a comma-separated list, for example `dt,region` or Iceberg transforms such as `days(ts)`. A literal value applies to every auto-created table in a multi-table job. To use each upstream table's partition keys, set `iceberg.table.partition-keys = "${partition_keys}"`; SeaTunnel resolves this placeholder from that table's metadata before creating its sink. If the upstream metadata does not contain partition keys, configure them explicitly.

### iceberg.table.overwrite-mode-enabled [boolean]

Set to `true` to replace all data on the target table or branch in one Iceberg snapshot. When the input is empty, the sink keeps the existing data and creates no data snapshot.

Use `job.mode = BATCH` without periodic checkpoints. The input must contain only `INSERT` rows. Keep `data_save_mode = APPEND_DATA` and `iceberg.table.upsert-mode-enabled = false`. Choose a schema save mode other than `RECREATE_SCHEMA`, which drops the existing table before writing.

The target table or branch must be owned by this job alone while it runs: the replacement is validated against the branch snapshot seen at commit time, and the job fails with a concurrent-commit conflict if another writer appends to or deletes from the same branch before the replacement is published. The competing data is preserved; re-run the job after the other writer stops.

### iceberg.table.commit-branch [string]

Write commits to the specified Iceberg branch. Leave it empty to commit to the table's default branch.

### flush_row_size [long]

By default a sink writer keeps its task writer open until the next checkpoint. With a primary key (`iceberg.table.primary-keys`, upsert mode or a CDC source), the task writer remembers every key it has written so that a later change of the same row can be written as a position delete or deletion vector, and only frees them when it is completed. A large batch load with a long checkpoint interval, or a batch job that only checkpoints at the end, can therefore run out of memory.

Set `flush_row_size` to complete the task writer after it has handled this many rows and start a new one. This closes the current files early and releases the remembered keys. The number of rows represented by one task writer is bounded, while the files produced by completed generations still accumulate until the checkpoint. When omitted, the writer continues to rotate at checkpoints and schema changes.

See [Upsert, CDC writes and checkpoint replay](#upsert-cdc-writes-and-checkpoint-replay) for how rotations split publication into ordered snapshots. Zeta restores through the sink's restore path. Flink 1.20 passes recovered committables through the normal commit path, which uses the same publication check. Flink 1.13 and 1.15 discard recovered global committables, so they cannot complete a partially published checkpoint. For jobs that require recovery of split checkpoints, use an engine version that forwards recovered committables. A very small `flush_row_size` can increase checkpoint duration because the sink publishes groups in order.

Smaller values use less memory but produce more and smaller files. A rotation completes the files of all open partitions of a partitioned table, not only of the current one. Each generation with equality deletes may start another snapshot. The actual count depends on the operation mix and the number of writer rotations. Too small a value can therefore bloat the table metadata and slow down planning; keep it large, for example a few hundred thousand to a few million rows, and only expire snapshots once they are no longer needed for checkpoint recovery.

```hocon
sink {
  Iceberg {
    ...
    iceberg.table.primary-keys = "id"
    iceberg.table.upsert-mode-enabled = true
    flush_row_size = 1000000
  }
}
```

### schema_save_mode [Enum]

Before the sink starts writing, controls how the target table schema is handled.
- `RECREATE_SCHEMA` : Drop the target table if it exists, and then recreate it.
- `CREATE_SCHEMA_WHEN_NOT_EXIST` : Create the target table if it does not exist, or skip creation if it exists.
- `ERROR_WHEN_SCHEMA_NOT_EXIST` : Throw an error if the target table does not exist.
- `IGNORE` : Ignore schema handling and do not perform any schema-related checks or DDL actions.

### data_save_mode [Enum]

Before the sink starts writing, controls how existing data in the target table is handled.
- `DROP_DATA` : Delete existing data in the target table.
- `APPEND_DATA` : Keep existing data in the target table and append new data.
- `CUSTOM_PROCESSING` : Execute user-defined processing. This option requires the `custom_sql` option.
- `ERROR_WHEN_DATA_EXISTS` : Throw an error if the target table already contains data.

### custom_sql [string]

When `data_save_mode = CUSTOM_PROCESSING`, configure the `delete` SQL that removes the target data before the sink writes. This option is required in that mode.

For Iceberg `timestamptz` columns, comparison and `IN`/`NOT IN` predicates accept timestamp literals with an offset, for example `event_time >= '2026-09-12 10:00:00.123456+05:30'`. Offsets are converted to the corresponding UTC instant at microsecond precision. Offset-free literals retain their existing UTC interpretation. Iceberg `timestamp` columns without a time zone continue to require offset-free literals.

The existing file-level delete restriction still applies: Iceberg rejects a delete when only some rows in a data file match the condition.

### krb5_path [string]

The path of `krb5.conf`, used for Kerberos authentication.

### kerberos_principal [string]

The principal for Kerberos authentication.

### kerberos_keytab_path [string]

The keytab file path for Kerberos authentication.

## Task Example

### Simple

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  MySQL-CDC {
    plugin_output = "customers_mysql_cdc_iceberg"
    server-id = 5652
    username = "st_user"
    password = "seatunnel"
    table-names = ["mysql_cdc.mysql_cdc_e2e_source_table"]
    url = "jdbc:mysql://mysql_cdc_e2e:3306/mysql_cdc"
  }
}

transform {
}

sink {
  Iceberg {
    catalog_name="seatunnel_test"
    iceberg.catalog.config={
      "type"="hadoop"
      "warehouse"="file:///tmp/seatunnel/iceberg/hadoop-sink/"
    }
    namespace="seatunnel_namespace"
    table="iceberg_sink_table"
    iceberg.table.write-props={
      write.format.default="parquet"
      write.target-file-size-bytes=536870912
    }
    iceberg.table.primary-keys="id"
    iceberg.table.partition-keys="f_datetime"
    iceberg.table.upsert-mode-enabled=true
    iceberg.table.schema-evolution-enabled=true
    case_sensitive=true
  }
}
```

### Hive Catalog

```hocon
sink {
  Iceberg {
    catalog_name = "seatunnel_test"
    iceberg.catalog.config = {
      type = "hive"
      uri = "thrift://localhost:9083"
      warehouse = "hdfs://your_cluster/tmp/seatunnel/iceberg/"
    }
    namespace = "seatunnel_namespace"
    table = "iceberg_sink_table"
    iceberg.table.write-props = {
      write.format.default = "parquet"
      write.target-file-size-bytes = 536870912
    }
    iceberg.table.primary-keys = "id"
    iceberg.table.partition-keys = "f_datetime"
    iceberg.table.upsert-mode-enabled = true
    iceberg.table.schema-evolution-enabled = true
    case_sensitive = true
  }
}
```

> Hive metastore compatibility: the Hive catalog is supported with Hive 2.3.9 and 3.1.2. Standalone Hive Metastore 4.x is not supported yet. Against a standalone HMS 4.2.1, the table-level thrift calls fail with `TApplicationException: Invalid method name: 'get_table'` (wrapped by Iceberg as `Failed to get table info from metastore <db>.<table>`), because `get_table` was removed from the HMS 4 Thrift IDL while the connector's Iceberg HiveCatalog still uses the Hive 2.3.x client protocol. This is tracked in [apache/iceberg#12878](https://github.com/apache/iceberg/issues/12878); the connector will pick up HMS 4.x support once an HMS 4-capable Iceberg metastore client is released. HMS distributions that patch the removed methods back in may accept these calls, but that combination is not covered here.

### Hadoop Catalog

```hocon
sink {
  Iceberg {
    catalog_name = "seatunnel_test"
    iceberg.catalog.config = {
      type = "hadoop"
      warehouse = "hdfs://your_cluster/tmp/seatunnel/iceberg/"
    }
    namespace = "seatunnel_namespace"
    table = "iceberg_sink_table"
    iceberg.table.write-props = {
      write.format.default = "parquet"
      write.target-file-size-bytes = 536870912
    }
    iceberg.table.primary-keys = "id"
    iceberg.table.partition-keys = "f_datetime"
    iceberg.table.upsert-mode-enabled = true
    iceberg.table.schema-evolution-enabled = true
    case_sensitive = true
  }
}
```

### Commit To Iceberg Branch

```hocon
sink {
  Iceberg {
    catalog_name = "seatunnel_test"
    iceberg.catalog.config = {
      type = "hadoop"
      warehouse = "file:///tmp/seatunnel/iceberg/hadoop-sink/"
    }
    namespace = "seatunnel_namespace"
    table = "iceberg_sink_table"
    iceberg.table.commit-branch = "audit_branch"
  }
}
```

### Glue Catalog

```hocon
sink {
  Iceberg {
    catalog_name = "seatunnel_test"
    iceberg.catalog.config = {
      warehouse     = "s3://your-bucket/warehouse/"
      catalog-impl  = "org.apache.iceberg.aws.glue.GlueCatalog"
      io-impl       = "org.apache.iceberg.aws.s3.S3FileIO"
      client.region = "your-region"
    }
    namespace = "seatunnel_namespace"
    table     = "iceberg_sink_table"
    iceberg.table.write-props = {
      write.format.default = "parquet"
      write.target-file-size-bytes = 536870912
    }
    iceberg.table.primary-keys = "id"
    iceberg.table.partition-keys = "f_datetime"
    iceberg.table.upsert-mode-enabled = true
    iceberg.table.schema-evolution-enabled = true
    case_sensitive = true
  }
}

```

### AWS S3 Tables REST Catalog

Amazon S3 Tables is a storage service for tabular data that's optimized for analytics workloads, with features designed to continuously improve query performance and reduce storage costs for tables. S3 Tables is purpose-built for storing tabular data, such as daily purchase transactions, streaming sensor data, or ad impressions. Tabular data represents data in columns and rows, like in a database table.

You can connect an Iceberg REST client to the Amazon S3 Tables Iceberg REST endpoint and then make REST API calls to create, update, or query tables in S3 table buckets. The endpoint implements a standardized set of Iceberg REST APIs specified in the Apache Iceberg REST Catalog Open API specification. The endpoint works by translating Iceberg REST API operations to corresponding S3 Tables operations.

Data in S3 Tables is stored in a new bucket type: table buckets, which store tables as subresources. Table buckets support storing tables in Apache Iceberg format. Using standard SQL statements, you can query tables through Iceberg-compatible query engines such as Amazon Athena, Amazon Redshift, and Apache Spark.

```hocon
sink {
  Iceberg {
    catalog_name = "s3_tables_catalog"
    namespace = "s3_tables_catalog"
    table = "user_data"

    iceberg.catalog.config = {
      type: "rest"
      warehouse: "arn:aws:s3tables:<Region>:<accountID>:bucket/<bucketname>"
      uri: "https://s3tables.<Region>.amazonaws.com/iceberg"
      rest.sigv4-enabled: "true"
      rest.signing-name: "s3tables"
      rest.signing-region: "<Region>"
    }
  }
}
```

### Kerberos Authentication

The following example demonstrates how to configure Iceberg sink with Kerberos authentication when using Hadoop catalog with HDFS:

```hocon
sink {
  Iceberg {
    catalog_name = "seatunnel_test"
    iceberg.catalog.config = {
      type = "hadoop"
      warehouse = "hdfs://your_cluster/tmp/seatunnel/iceberg/"
    }
    namespace = "seatunnel_namespace"
    table = "iceberg_sink_table"
    iceberg.table.write-props = {
      write.format.default = "parquet"
      write.target-file-size-bytes = 536870912
    }
    krb5_path = "/etc/krb5.conf"
    kerberos_principal = "hive/your_host@EXAMPLE.COM"
    kerberos_keytab_path = "/path/to/your.keytab"
    iceberg.table.primary-keys = "id"
    iceberg.table.partition-keys = "f_datetime"
    iceberg.table.upsert-mode-enabled = true
    iceberg.table.schema-evolution-enabled = true
    case_sensitive = true
  }
}
```

Description:

- `krb5_path`: The path to the `krb5.conf` file used for Kerberos authentication.
- `kerberos_principal`: The principal for Kerberos authentication in the format `primary/instance@REALM`.
- `kerberos_keytab_path`: The keytab file path for Kerberos authentication.

### Multiple table

#### example1

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  Mysql-CDC {
    url = "jdbc:mysql://127.0.0.1:3306/seatunnel"
    username = "root"
    password = "******"
    
    table-names = ["seatunnel.role","seatunnel.user","galileo.Bucket"]
  }
}

transform {
}

sink {
  Iceberg {
    ...
    namespace = "${database_name}_test"
    table = "${table_name}_test"
  }
}
```

#### example2

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Jdbc {
    driver = oracle.jdbc.driver.OracleDriver
    url = "jdbc:oracle:thin:@localhost:1521/XE"
    user = testUser
    password = testPassword

    table_list = [
      {
        table_path = "TESTSCHEMA.TABLE_1"
      },
      {
        table_path = "TESTSCHEMA.TABLE_2"
      }
    ]
  }
}

transform {
}

sink {
  Iceberg {
    ...
    namespace = "${schema_name}_test"
    table = "${table_name}_test"
  }
}
```

## FAQ

### How do I enable upsert mode in Iceberg sink?

Set `iceberg.table.upsert-mode-enabled=true` and configure `iceberg.table.primary-keys` with a comma-separated list of columns. The sink does not inherit primary keys from the source automatically, so the primary key list is required in this mode.

### What does `iceberg.table.partition-keys` accept?

A comma-separated list of column names (for example `dt,region`) or Iceberg transform expressions such as `days(ts)`. A literal value applies to every auto-created table. For multi-table jobs whose upstream table metadata contains partition keys, `iceberg.table.partition-keys = "${partition_keys}"` uses the generic SeaTunnel table-placeholder mechanism to resolve each table's keys independently. Configure explicit keys when the upstream metadata does not provide them.

### How do I commit to a non-default Iceberg branch?

Set `iceberg.table.commit-branch` to the branch name. Leave it empty to keep committing to the table's default branch.

### When is `custom_sql` required?

`custom_sql` is required only when `data_save_mode = CUSTOM_PROCESSING`. It is the `delete` SQL that runs against the target Iceberg table before the sink writes new rows.

### How does Kerberos authentication work for Iceberg sinks?

Set `krb5_path`, `kerberos_principal`, and `kerberos_keytab_path` to the values described in the source FAQ. These options are evaluated by the Hadoop FileSystem used by the Iceberg writer and apply when the catalog is Hadoop or Hive with HDFS.

## Changelog

<ChangeLog />
