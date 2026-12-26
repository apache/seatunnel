import ChangeLog from '../changelog/connector-hudi.md';

# Hudi

> Hudi source connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

The Hudi source connector reads the latest snapshot of a `COPY_ON_WRITE` Apache Hudi table that is stored on HDFS, a
local filesystem or an S3-compatible filesystem.

The latest completed commit is resolved once, when the job is created. Every reader reads the table as of this commit,
even if other jobs write to the table meanwhile. The job finishes after it has read the base file of every file group.

## Key features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [ ] [stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [ ] [column projection](../../introduction/concepts/connector-v2-features.md)
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [ ] [support user-defined split](../../introduction/concepts/connector-v2-features.md)

## Supported tables

The connector uses Hudi 0.15.0 and reads tables up to table version 6, i.e. tables that are written by Hudi 0.x. The job
fails with an error message when it is created if the table

- has the type `MERGE_ON_READ`,
- has another base file format than Parquet,
- is a bootstrapped table,
- does not store its partition columns in the data files (`hoodie.datasource.write.drop.partition.columns`), or
- uses schema-on-read evolution (`hoodie.schema.on.read.enable`).

Incremental, CDC and time travel queries are not supported.

Files that were written before a column was added or widened, for example from `int` to `long`, are read with the latest
schema of the table. Added columns are null in those files.

## Checkpoint and restore

A checkpoint waits until the base file that is being read is finished, so `checkpoint.timeout` has to be longer than it
takes to read the largest base file of the table.

A job that is resumed from a savepoint goes on with the commit that it was reading, even if the table has newer commits.
The Hudi cleaner has to retain this commit until the job is finished. If the table schema has changed since the job was
created, the resumed job fails before it reads any more rows. Submit it without the savepoint to read the latest commit.

## Data Type Mapping

| Avro type in the Hudi table schema                        | SeaTunnel Data type |
|-----------------------------------------------------------|---------------------|
| boolean                                                   | BOOLEAN             |
| int                                                       | INT                 |
| long                                                      | BIGINT              |
| float                                                     | FLOAT               |
| double                                                    | DOUBLE              |
| string, enum                                              | STRING              |
| bytes, fixed                                              | BYTES               |
| decimal                                                   | DECIMAL             |
| date                                                      | DATE                |
| time-millis                                               | TIME                |
| timestamp-millis, timestamp-micros                        | TIMESTAMP, in UTC   |
| local-timestamp-millis, local-timestamp-micros            | TIMESTAMP           |
| array of boolean, int, long, float, double or string      | ARRAY               |
| map                                                       | MAP                 |
| record                                                    | ROW                 |

The Hudi metadata columns, such as `_hoodie_record_key`, are not part of the output.

## Options

| name                 | type   | required | default value | description                                                                    |
|----------------------|--------|----------|---------------|--------------------------------------------------------------------------------|
| table_path           | string | yes      | -             | Base path of the Hudi table, i.e. the directory that contains `.hoodie`.       |
| query_type           | enum   | no       | SNAPSHOT      | Query type. Only `SNAPSHOT` is supported.                                      |
| conf_files_path      | string | no       | -             | Semicolon-separated local paths to HDFS client configuration files.            |
| kerberos_principal   | string | no       | -             | Kerberos principal; set together with `kerberos_keytab_path`.                  |
| kerberos_keytab_path | string | no       | -             | Local keytab path accessible where the job is created and in every worker.     |
| krb5_path            | string | no       | -             | Optional local Kerberos configuration file; changes a JVM-wide setting.        |
| common-options       | config | no       | -             | [Common source options](../common-options/source-common-options.md).           |

### table_path [string]

The base path of one table, for example `hdfs://nameservice/data/hudi/default/orders`. For a table that was written by the
[Hudi sink](../sink/Hudi.md), this is `<table_dfs_path>/<database>/<table_name>`.

### query_type [enum]

`SNAPSHOT` reads the latest committed state of the whole table. Every other value is rejected.

### conf_files_path [string]

The local paths of the configuration files that are used to initialize the HDFS client, for example
`/home/test/hdfs-site.xml;/home/test/core-site.xml`. The files must be readable where the job is created and in every
worker.

### Kerberos authentication

`kerberos_principal`, `kerberos_keytab_path` and `krb5_path` work in the same way as in the
[Hudi sink](../sink/Hudi.md#kerberos-authentication).

### common options

Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for
details.

## Hudi cleaner

A long-running job reads files of the commit that was the latest one when the job was created. If the Hudi cleaner deletes
these files meanwhile, the job fails instead of returning incomplete data. In this case, submit the job again, or retain
more commits in the writer (`hoodie.cleaner.commits.retained`). The Hudi sink does not expose this setting and uses the
Hudi default of 10 commits.

## Examples

### Read a table

```hocon
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  Hudi {
    table_path = "hdfs://nameservice/data/hudi/default/orders"
    conf_files_path = "/etc/hadoop/core-site.xml;/etc/hadoop/hdfs-site.xml"
    plugin_output = "orders"
  }
}

sink {
  Console {
    plugin_input = "orders"
  }
}
```

### S3 Storage

As for the [Hudi sink](../sink/Hudi.md#s3-storage), `hadoop-aws` and the matching AWS SDK bundle have to be on the
classpath, and `conf_files_path` provides the filesystem settings.

```hocon
source {
  Hudi {
    table_path = "s3a://bucket/hudi/default/orders"
    conf_files_path = "/etc/hadoop/core-site.xml"
  }
}
```

## Changelog

<ChangeLog />
