import ChangeLog from '../changelog/connector-hudi.md';

# Hudi

> Hudi sink connector

## Description

The Hudi sink connector writes SeaTunnel rows to an Apache Hudi table stored on HDFS or an
S3-compatible filesystem. It supports both single-table and multi-table jobs, with CDC
changelog persistence, configurable commit cleanup, and pluggable indexing.

Use this connector when you want a copy-on-write or merge-on-read Hudi table backed by
SeaTunnel CDC input (e.g. MySQL-CDC, PostgreSQL-CDC) or batch sources. The connector writes
Hudi data files plus `.hoodie` metadata and lets you choose between `INSERT`, `UPSERT`, and
`BULK_INSERT` write modes through `op_type`.

## Key features

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table write](../../introduction/concepts/connector-v2-features.md)
- [x] [timer flush](../../introduction/concepts/connector-v2-features.md)

:::tip Exactly-once semantics

Exactly-once is opt-in, set `semantics = EXACTLY_ONCE` and enable the checkpoint. With the default
`AT_LEAST_ONCE` semantics a retried job can commit the records of a failed attempt twice, see
[Exactly-once semantics](#exactly-once-semantics).

:::

:::caution Hive Metastore synchronization

The SeaTunnel Hudi sink writes Hudi data files and `.hoodie` metadata, but it does not register the table in or synchronize the table with Hive Metastore. Options matching `hoodie.datasource.hive_sync.*` are not supported sink options and are not passed to the Hudi write client. Run Apache Hudi's `HiveSyncTool` or another table registration process separately when Hive Metastore registration is required.

:::

## Options

Base configuration:

|            name            |  type   | required | default value                | description |
|----------------------------|---------|----------|------------------------------|-------------|
| table_dfs_path             | string  | yes      | -                            | Root path for Hudi table data and metadata. |
| conf_files_path            | string  | no       | -                            | Semicolon-separated local paths to HDFS client configuration files. |
| kerberos_principal         | string  | no       | -                            | Kerberos principal; set together with kerberos_keytab_path. |
| kerberos_keytab_path       | string  | no       | -                            | Local keytab path accessible in the catalog and writer processes. |
| krb5_path                  | string  | no       | -                            | Optional local Kerberos configuration file; changes a JVM-wide setting. |
| table_list                 | Array   | no       | -                            | Per-table settings for multi-table jobs. |
| schema_save_mode           | enum    | no       | CREATE_SCHEMA_WHEN_NOT_EXIST | How to handle the target schema before the job starts. |
| data_save_mode             | enum    | no       | APPEND_DATA                  | How to handle existing table data before the job starts. |
| multi_table_sink_replica   | int     | no       | 1                            | Replica number for every table writer in multi-table sink mode. |
| semantics                  | enum    | no       | AT_LEAST_ONCE                | Write semantics: `AT_LEAST_ONCE` or `EXACTLY_ONCE`. `EXACTLY_ONCE` requires the checkpoint to be enabled. |
| common-options             | Config  | no       | -                            | [Common sink options](../common-options/sink-common-options.md). |

Table list configuration:

|       name                 |  type  | required | default value | description |
|----------------------------|--------|----------|---------------|-------------|
| table_name                 | string | yes      | -             | Target Hudi table name. |
| database                   | string | no       | default       | Target Hudi database name. |
| table_type                 | enum   | no       | COPY_ON_WRITE | Hudi table type: `COPY_ON_WRITE` or `MERGE_ON_READ`. |
| op_type                    | enum   | no       | INSERT        | Write operation: `INSERT`, `UPSERT`, or `BULK_INSERT`. |
| record_key_fields          | string | no       | -             | Field or fields used to build the Hudi record key; required for `UPSERT`. |
| partition_fields           | string | no       | -             | Field or fields used to build the partition path. |
| precombine_field           | string | no       | -             | Field used to resolve multiple updates to the same record. |
| batch_interval_ms          | Int    | no       | 1000          | Currently unused; flushes are triggered only by `batch_size` or a checkpoint. |
| batch_size                 | Int    | no       | 1000          | Maximum buffered rows before a flush. |
| insert_shuffle_parallelism | Int    | no       | 2             | Shuffle parallelism for insert operations. |
| upsert_shuffle_parallelism | Int    | no       | 2             | Shuffle parallelism for upsert operations. |
| min_commits_to_keep        | Int    | no       | 20            | Minimum number of commits retained during cleaning. |
| max_commits_to_keep        | Int    | no       | 30            | Maximum number of commits retained during cleaning. |
| index_type                 | enum   | no       | BLOOM         | Hudi index type: `BLOOM`, `SIMPLE`, or `GLOBAL_BLOOM`. |
| index_class_name           | string | no       | -             | Fully qualified custom Hudi index class name. |
| record_byte_size           | Int    | no       | 1024          | Estimated average record size in bytes. |
| cdc_enabled                | boolean| no       | false         | Persist Hudi CDC change-log data when enabled. |

Note: When this configuration corresponds to a single table, you can flatten the configuration items in `table_list` to the outer layer. For a multi-table job, keep table-specific options inside each `table_list` entry; `table_dfs_path`, `conf_files_path`, `schema_save_mode`, and `data_save_mode` remain at the sink level.

`record_key_fields` is required for `UPSERT` (validated at startup). For `INSERT` and `BULK_INSERT`, omitting it gives each row a random UUID record key. For CDC input, the upstream record must contain the fields used by `record_key_fields`; set `cdc_enabled = true` only when the Hudi CDC change log is required.

### Kerberos authentication

Set both nonblank `kerberos_principal` and `kerberos_keytab_path` at the sink level
(also for multi-table jobs). Omitting both preserves the existing authentication behavior.
Partial or blank credentials are rejected. The dotted JDBC options `use.kerberos`,
`kerberos.principal` and `kerberos.principal.file` are not Hudi options.

Login and ticket-renewal failures are reported as authentication errors. Catalog operations retain
their missing/existing database or table exception types. Other authenticated I/O failures report
the operation and exception category without retaining credential-bearing messages or causes.
Each catalog/write-client provider owns its identity and lazily created worker pool. When a
waiting caller is interrupted, the provider waits for the admitted operation to finish before
reporting the interruption. Closing waits for admitted work and client cleanup before releasing
the filesystem and identity. A failed or interrupted writer batch is not retried by close.
This ordering does not roll back a commit that already took effect, and cancellation may wait
for an underlying filesystem operation to return. Configure appropriate HDFS/network timeouts
for the deployment; interruption alone is not a hard I/O deadline.

`conf_files_path` must load `hadoop.security.authentication=kerberos`, along with
the HDFS configuration for the target cluster. XML loading alone does not log in.
The connector logs in from the keytab; an external worker keytab login is not required.
The keytab and XML files must be readable wherever save-mode/catalog initialization runs
and on every writer worker. Do not put keytab contents in the job configuration.

```hocon
kerberos_principal = "seatunnel@EXAMPLE.COM"
kerberos_keytab_path = "/etc/security/keytabs/seatunnel.keytab"
krb5_path = "/etc/krb5.conf"
conf_files_path = "/etc/hadoop/core-site.xml;/etc/hadoop/hdfs-site.xml"
```

Each catalog and cached/direct write client owns a returned UGI. Filesystem/client
initialization, writes, deletes, automatic commits and cleanup use that identity;
ticket renewal is checked before operations. Authenticated Java-engine parallel streams
run in a private identity-scoped pool instead of an already initialized common pool.
The connector does not replace Hadoop's global login user. Hadoop security initialization
and `java.security.krb5.conf` remain JVM-wide, so jobs sharing a worker must use compatible
Hadoop security/realm configuration.

Credential-free tests cover identity propagation and error/cleanup paths; they do not
verify KDC login or real ticket expiry. For deployment validation, run an INSERT job and
UPSERT/delete CDC job against a Kerberos-protected HDFS with no pre-login, repeat in
multi-table mode, and exercise save-mode catalog creation and job shutdown. Keep a
streaming job running across ticket renewal; verify another concurrent identity remains
independent. Also check missing/unreadable keytabs and unreachable KDC failures without
exposing credentials in logs.

### table_name [string]

`table_name` The name of hudi table.

### database [string]

`database` The database of hudi table.

### table_dfs_path [string]

`table_dfs_path` The dfs root path of hudi table, such as 'hdfs://nameservice/data/hudi/'.

### table_type [enum]

`table_type` The type of hudi table. The value is `COPY_ON_WRITE` or `MERGE_ON_READ`.

### record_key_fields [string]

`record_key_fields` The record key fields of hudi table, its are used to generate record key. It must be configured when op_type is `UPSERT`. When it is omitted for `INSERT` or `BULK_INSERT`, each row gets a random UUID record key.

### partition_fields [string]

`partition_fields` The partition key fields of hudi table, its are used to generate partition.

### precombine_field [string]

`precombine_field` The precombine field of hudi table, its are used in preCombining before actual write. 

### index_type [enum]

`index_type` The index type of hudi table. Currently, `BLOOM`, `SIMPLE`, and `GLOBAL_BLOOM` are supported.

### index_class_name [string]

`index_class_name` The customized index classpath of hudi table, example `org.apache.seatunnel.connectors.seatunnel.hudi.index.CustomHudiIndex`.

### record_byte_size [Int]

`record_byte_size` The byte size of each record, This value can be used to help calculate the approximate number of records in each hudi data file. Adjusting this value can effectively reduce the number of hudi data file write magnifications.

### conf_files_path [string]

`conf_files_path` The environment conf file path list(local path), which used to init hdfs client to read hudi table file. The example is '/home/test/hdfs-site.xml;/home/test/core-site.xml;/home/test/yarn-site.xml'.

### op_type [enum]

`op_type` The operation type of hudi table. The value is `INSERT`, `UPSERT`, or `BULK_INSERT`.

### batch_interval_ms [Int]

`batch_interval_ms` is retained for compatibility. To schedule time-based flushes on Zeta, configure
`sink.flush.interval` in the job `env` block.

### batch_size [Int]

`batch_size` The maximum number of rows buffered before one flush to Hudi.

### insert_shuffle_parallelism [Int]

`insert_shuffle_parallelism` The parallelism of insert data to hudi table.

### upsert_shuffle_parallelism [Int]

`upsert_shuffle_parallelism` The parallelism of upsert data to hudi table.

### min_commits_to_keep [Int]

`min_commits_to_keep` The min commits to keep of hudi table.

### max_commits_to_keep [Int]

`max_commits_to_keep` The max commits to keep of hudi table.

### cdc_enabled [boolean]

`cdc_enabled` Whether to persist the CDC change log. When enable, persist the change data if necessary, and the table can be queried as a CDC query mode.

### schema_save_mode [Enum]

Controls how the connector handles the target table schema before the job starts:

- `RECREATE_SCHEMA`: Create the table if it does not exist; otherwise delete and recreate it.
- `CREATE_SCHEMA_WHEN_NOT_EXIST`: Create the table only when it does not exist.
- `ERROR_WHEN_SCHEMA_NOT_EXIST`: Fail when the table does not exist.
- `IGNORE`: Do not perform schema handling.

### data_save_mode [Enum]

Choose how to handle existing data before the synchronization task starts.

`DROP_DATA`: Keep the table structure and delete existing data.

`APPEND_DATA`: Keep the table structure and existing data.

`ERROR_WHEN_DATA_EXISTS`: Throw an error when data already exists.

### common options

Sink plugin common parameters, please refer to [Sink Common Options](../common-options/sink-common-options.md) for details.

## Timer Flush

Timer flush is an engine-level feature supported only by Zeta. Configure `sink.flush.interval` in the job `env` block
to write pending Hudi records even when `batch_size` has not been reached. Spark and Flink do not inject `FlushSignal`
records and therefore do not trigger this scheduled flush.

```hocon
env {
  sink.flush.interval = 5000
}
```

Hudi timer flush reuses the connector's synchronized batch flush. With the default `AT_LEAST_ONCE`
semantics the Hudi client commits every flushed batch immediately, so timer flush provides
at-least-once delivery and a retry can create additional commits. With `semantics = EXACTLY_ONCE`
timer flush only stages the records into the instant of the current checkpoint, and they become
visible when that checkpoint completes.
With at-least-once delivery, generated record keys for `INSERT` or `BULK_INSERT` can produce duplicate rows after recovery; `UPSERT` with stable `record_key_fields` limits duplicate logical records.

## Exactly-once semantics

Set `semantics = EXACTLY_ONCE` to write with the two-phase commit protocol of the engine:

```hocon
env {
  checkpoint.interval = 10000
}

sink {
  Hudi {
    table_dfs_path = "/tmp/seatunnel_mnt/hudi"
    table_name = "st_test"
    semantics = "EXACTLY_ONCE"
    op_type = "UPSERT"
    record_key_fields = "c_bigint"
  }
}
```

How it works:

1. While the job is running the writers only write the records into a Hudi instant and never commit
   it. All the batches of one checkpoint are written with the same instant.
2. When a checkpoint completes, the aggregated committer commits the instant of that checkpoint.
   Committing is what makes the files visible to the readers.
3. The commit info of a checkpoint is part of the checkpoint state. If the commit is lost, for
   example because the job failed between the checkpoint completion and the commit, the job commits
   the same instant again after it restores from that checkpoint. An instant that is already
   committed is skipped, so the records are never published twice.
4. The records of a checkpoint that never completed are not committed. The source replays them after
   the pipeline restarts, and the instant that the failed attempt left behind is rolled back by the
   connector itself: by the writer when it closes, by the committer on the engines that call
   `abort`, and on restore, where every commit instant of the table that the restored checkpoint
   state does not reference is rolled back before the restored instants are committed.

With `EXACTLY_ONCE` the failed writes cleaning policy of the Hudi client is set to `NEVER`. Hudi
therefore neither rolls back an instant that waits for its checkpoint, nor starts the per instant
writer heartbeat that the `LAZY` policy relies on. Two consequences matter:

* The commit of a checkpointed instant does not depend on the heartbeat of the writer that produced
  it, so the restore path works no matter how long the pipeline was down. With the `LAZY` policy the
  commit would fail with `Heartbeat ... has expired`, or a cleanup of the table would roll the
  instant back, once the writer had been gone for longer than
  `hoodie.client.heartbeat.interval_in_ms * hoodie.client.heartbeat.tolerable.misses` (60s * 2 by
  default).
* A long running job does not accumulate one heartbeat timer thread and one heartbeat file per
  checkpoint, because no heartbeat is started at all.

Hudi does not clean up failed writes of an exactly-once table by itself. The connector reclaims the
instants of a failed attempt in three places: the writer rolls back the instant it still owns when it
closes, `abort` rolls back the instants of an aborted checkpoint on the engines that call it, and a
job that restores from a checkpoint rolls back every commit instant that the restored checkpoint
state does not reference. The last case is what keeps a job that restarts regularly from
accumulating orphaned instants and their files, including the instant of a checkpoint that handed
its records over but never completed.

Two cases are left to the operator: an instant left by a job that never completed a checkpoint, so
that there is no restored state to compare against, and an instant of a pipeline that is started
again from scratch instead of restored. Those instants stay on the active timeline until they are
rolled back manually, for example with Hudi's `HoodieWriteClient#rollback` or `hoodie-cli`. Because
the reclaim assumes that the restored job is the only writer of the table, do not run two
exactly-once jobs against the same table.

Requirements and trade-offs:

* The checkpoint must be enabled, otherwise no instant is ever committed and no record becomes
  visible. Use `AT_LEAST_ONCE` for a batch job without checkpoint or a job that must publish the
  records as soon as they are flushed.
* The records are visible only after a checkpoint completes, so the visibility latency is at least
  the checkpoint interval.
* A record that Hudi rejects (for example a payload or schema conversion failure) fails the
  checkpoint instead of being dropped from it, because a checkpoint that completed is never
  replayed.
* The pending instants of a job are kept in the checkpoint state of the committer and in its memory
  until their checkpoint completes, so a very long checkpoint interval keeps the write statuses of
  that interval on the heap.
* Do not switch a running pipeline from `EXACTLY_ONCE` back to `AT_LEAST_ONCE`: the checkpoint state
  of the committer is dropped in that mode, so the pending instants of the last checkpoints would
  never be committed. Finish them with an `EXACTLY_ONCE` run, or roll them back manually.
* The instants are committed by the aggregated committer when the engine completes a checkpoint
  (Zeta, Flink) or a micro batch (Spark), so the sink needs an engine that commits the commit info
  of a successful checkpoint.
* Parallel writers still follow the Hudi single writer concurrency control, so two jobs (or two
  writers) that update the same file group can overwrite each other. Keep a single writer per table,
  or make sure the writers work on disjoint keys and partitions.
* A commit whose instant is not on the active timeline anymore, for example because an operator
  or another writer of the same table rolled it back, fails the job with an explicit error instead
  of silently publishing incomplete data.

## Examples

### Single Table Upsert

When `op_type` is `UPSERT`, `record_key_fields` must be configured.

```hocon
sink {
  Hudi {
    table_dfs_path = "/tmp/seatunnel_mnt/hudi"
    database = "st"
    table_name = "st_test"
    table_type = "COPY_ON_WRITE"
    op_type = "UPSERT"
    record_key_fields = "c_bigint"
    batch_size = 1000
    batch_interval_ms = 1000
  }
}
```

### Minimal Single Table

For append-only writes, only `table_dfs_path` and `table_name` are required.

```hocon
sink {
  Hudi {
    table_dfs_path = "/tmp/seatunnel_mnt/hudi"
    table_name = "st_test"
  }
}
```

### Multiple Tables

Use `table_list` when the upstream source produces multiple tables.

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
  Hudi {
    table_dfs_path = "hdfs://nameservice/data/"
    conf_files_path = "/home/test/hdfs-site.xml;/home/test/core-site.xml;/home/test/yarn-site.xml"
    table_list = [
      {
        database = "st1"
        table_name = "role"
        table_type = "COPY_ON_WRITE"
        op_type = "INSERT"
        batch_size = 10000
      },
      {
        database = "st1"
        table_name = "user"
        table_type = "COPY_ON_WRITE"
        op_type = "UPSERT"
        record_key_fields = "user_id"
        batch_size = 10000
      },
      {
        database = "st1"
        table_name = "Bucket"
        table_type = "MERGE_ON_READ"
      }
    ]
  }
}
```

### CDC To Hudi

Enable `cdc_enabled` when the target Hudi table needs to persist CDC changelog information.

```hocon
sink {
  Hudi {
    table_dfs_path = "/tmp/seatunnel_mnt/hudi"
    database = "st"
    table_name = "st_test"
    table_type = "COPY_ON_WRITE"
    op_type = "UPSERT"
    record_key_fields = "id"
    cdc_enabled = true
  }
}
```

### S3 Storage

The sink can write to an S3-compatible path. The `connector-hudi` module does not depend on `hadoop-aws`/`aws-java-sdk`, so resolving the `s3a://` scheme requires placing `hadoop-aws` and the matching AWS SDK bundle (or SeaTunnel's `seatunnel-hadoop-aws` jar) into `$SEATUNNEL_HOME/lib` (or the connector's plugin lib directory) before the example below will work. After that, provide the required Hadoop filesystem settings through `conf_files_path` (or the runtime classpath), then use an `s3a://` table path.

```hocon
sink {
  Hudi {
    table_dfs_path = "s3a://hudi/"
    conf_files_path = "/etc/hadoop/core-site.xml;/etc/hadoop/hdfs-site.xml"
    table_name = "st_test"
    op_type = "UPSERT"
    record_key_fields = "id"
  }
}
```

## Changelog

<ChangeLog />
