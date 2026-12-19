import ChangeLog from '../changelog/connector-iceberg.md';

# Apache Iceberg

> Apache Iceberg source connector

## Support Iceberg Version

- 1.10.2, reading tables of format version 1, 2 and 3

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [x] [stream](../../introduction/concepts/connector-v2-features.md)
- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [column projection](../../introduction/concepts/connector-v2-features.md)
- [x] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [ ] [support user-defined split](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table read](../../introduction/concepts/connector-v2-features.md)
- [x] data format
  - [x] parquet
  - [x] orc
  - [x] avro
- [x] iceberg catalog
  - [x] hadoop(2.7.1 , 2.7.5 , 3.1.3)
  - [x] hive(2.3.9 , 3.1.2)

## Description

Source connector for Apache Iceberg. It can support batch and stream mode.

If split assignment fails, the source keeps the affected splits pending. In batch mode, it reports the failure to the engine without signaling the end of input. In streaming mode, it retries the assignment on a subsequent scan.

## Supported DataSource Info

| Datasource | Dependent |                                   Maven                                   |
|------------|-----------|---------------------------------------------------------------------------|
| Iceberg    | hive-exec | [Download](https://mvnrepository.com/artifact/org.apache.hive/hive-exec)  |
| Iceberg    | libfb303  | [Download](https://mvnrepository.com/artifact/org.apache.thrift/libfb303) |

## Database Dependency

> In order to be compatible with different versions of Hadoop and Hive, the scope of hive-exec in the project pom file are provided, so if you use the Flink engine, first you may need to add the following Jar packages to <FLINK_HOME>/lib directory, if you are using the Spark engine and integrated with Hadoop, then you do not need to add the following Jar packages. If you are using the hadoop s3 catalog, you need to add the hadoop-aws,aws-java-sdk jars for your Flink and Spark engine versions. (Additional locations: <FLINK_HOME>/lib, <SPARK_HOME>/jars)

```
hive-exec-xxx.jar
libfb303-xxx.jar
```

> Some versions of the hive-exec package do not have libfb303-xxx.jar, so you also need to manually import the Jar package.

## Data Type Mapping

| Iceberg Data type | SeaTunnel Data type |
|-------------------|---------------------|
| BOOLEAN           | BOOLEAN             |
| INTEGER           | INT                 |
| LONG              | BIGINT              |
| FLOAT             | FLOAT               |
| DOUBLE            | DOUBLE              |
| DATE              | DATE                |
| TIME              | TIME                |
| TIMESTAMP         | TIMESTAMP           |
| TIMESTAMPTZ       | TIMESTAMP_TZ        |
| TIMESTAMP_NS      | TIMESTAMP, scale 9  |
| TIMESTAMPTZ_NS    | TIMESTAMP_TZ, scale 9 |
| UNKNOWN           | NULL                |
| STRING            | STRING              |
| FIXED<br/>BINARY  | BYTES               |
| DECIMAL           | DECIMAL             |
| STRUCT            | ROW                 |
| LIST              | ARRAY               |
| MAP               | MAP                 |

Lists (`LIST`) are only read when the element type is one of `BOOLEAN`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE` or `STRING`; lists with other element types (such as nested structs or decimals) fail the job.

`TIMESTAMP_NS`, `TIMESTAMPTZ_NS` and `UNKNOWN` only exist in format version 3 tables. Nanosecond timestamps keep their nanoseconds and are reported with column scale 9. `VARIANT`, `GEOMETRY` and `GEOGRAPHY` columns are not supported yet and fail the job; leave them out with the `query` option, for example `select id, ts from table`. Rows removed by deletion vectors are not returned. Row lineage fields (`_row_id`, `_last_updated_sequence_number`) are not read.

## Source Options

| Name                     | Type    | Required | Default              | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
|--------------------------|---------|----------|----------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| catalog_name             | string  | no       | default              | User-specified catalog name.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| namespace                | string  | no       | default              | The iceberg database name in the backend catalog.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| table                    | string  | yes (exactly one of `table` / `table_list`) | -                    | The Iceberg table name in the backend catalog. Configure exactly one of `table` and `table_list`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| table_list               | list    | yes (exactly one of `table` / `table_list`) | -                    | The Iceberg table list in the backend catalog. Configure exactly one of `table` and `table_list`. Each item can set `table`, `query`, and snapshot/stream scan options for that table. Note: item keys use camelCase (e.g. `startSnapshotId`, `streamScanStrategy`), see [Multi-Table Read](#multi-table-read).                                                                                                                                                                                               |
| iceberg.catalog.config   | map     | yes      | -                    | Specify the properties for initializing the Iceberg catalog, which can be referenced in this file: [CatalogProperties.java](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/CatalogProperties.java)                                                                                                                                                                                                                                                                                                                                                                                                             |
| hadoop.config            | map     | no       | -                    | Properties passed through to the Hadoop configuration                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| iceberg.hadoop-conf-path | string  | no       | -                    | The specified loading paths for the 'core-site.xml', 'hdfs-site.xml', 'hive-site.xml' files.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| schema                   | config  | no       | -                    | Use projection to select data columns and columns order.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| case_sensitive           | boolean | no       | false                | If data columns where selected via schema [config], controls whether the match to the schema will be done with case sensitivity.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| start_snapshot_timestamp | long    | no       | -                    | Instructs this scan to look for changes starting from  the most recent snapshot for the table as of the timestamp. <br/>timestamp – the timestamp in millis since the Unix epoch                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| start_snapshot_id        | long    | no       | -                    | Instructs this scan to look for changes starting from a particular snapshot (exclusive).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| end_snapshot_id          | long    | no       | -                    | Instructs this scan to look for changes up to a particular snapshot (inclusive).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| use_snapshot_id          | long    | no       | -                    | Instructs this scan to look for use the given snapshot ID.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| use_snapshot_timestamp   | long    | no       | -                    | Instructs this scan to look for use the most recent snapshot as of the given time in milliseconds. timestamp – the timestamp in millis since the Unix epoch                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| stream_scan_strategy     | enum    | no       | FROM_LATEST_SNAPSHOT | Starting strategy for stream mode execution, Default to use `FROM_LATEST_SNAPSHOT` if don't specify any value,The optional values are:<br/>TABLE_SCAN_THEN_INCREMENTAL: Do a regular table scan then switch to the incremental mode.<br/>FROM_LATEST_SNAPSHOT: Start incremental mode from the latest snapshot inclusive.<br/>FROM_EARLIEST_SNAPSHOT: Start incremental mode from the earliest snapshot inclusive.<br/>FROM_SNAPSHOT_ID: Start incremental mode from a snapshot with a specific id inclusive.<br/>FROM_SNAPSHOT_TIMESTAMP: Start incremental mode from a snapshot with a specific timestamp inclusive. |
| increment.scan-interval  | long    | no       | 2000                 | The interval of increment scan(mills). Must be a positive value.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| common-options           |         | no       | -                    | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| query                    | String  | no       | -                    | The select DML used to filter or project Iceberg data. Use the literal placeholder table name `table`, and do not use table aliases. For example: `select * from table where f1 > 100`, `select fn from table where f1 > 100`. The current LIKE support is limited: the LIKE pattern should not start with `%`; for example, `select f1 from table where f2 like 'tom%'` is supported.                                                                                                                                                                      |
| krb5_path                              | string  | no       | /etc/krb5.conf              | The path to the `krb5.conf` file for Kerberos authentication.                                                                                                                                                                                                                                                                |
| kerberos_principal                     | string  | no       | -                            | The principal for Kerberos authentication.                                                                                                                                                                                                                                                                               |
| kerberos_keytab_path                   | string  | no       | -                            | The path to the keytab file for Kerberos authentication.                                                                                                                                                                                                                                                                         |

## Source Option descriptions

### krb5_path [string]

The path to the `krb5.conf` file for Kerberos authentication.

### kerberos_principal [string]

The principal for Kerberos authentication.

### kerberos_keytab_path [string]

The path to the keytab file for Kerberos authentication.

## Task Example

### Simple

```hocon
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  Iceberg {
    catalog_name = "seatunnel"
    iceberg.catalog.config={
      type = "hadoop"
      warehouse = "file:///tmp/seatunnel/iceberg/hadoop/"
    }
    namespace = "database1"
    table = "source"
    query = "select fn from table where f1 > 100"
    plugin_output = "iceberg"
  }
}

transform {
}

sink {
  Console {
    plugin_input = "iceberg"
  }
}
```

### Multi-Table Read

Use `table_list` when one Iceberg source needs to read more than one table. Do not set `table` at the same time.

Each `table_list` item is parsed as a standalone config and supports the following per-table keys (note that, unlike the root-level options, these keys are camelCase):

| Item key                | Type   | Description                                                                        |
|-------------------------|--------|------------------------------------------------------------------------------------|
| namespace               | string | Ignored: each item is overwritten with the root-level `namespace`, so this key has no effect. To read from another database, use a qualified `db.table` value in `table`. |
| table                   | string | The Iceberg table name.                                                            |
| query                   | string | Filter query for this table, same as the root-level `query` option.                 |
| startSnapshotTimestamp  | long   | Millis since the Unix epoch; scan changes starting from the latest snapshot at this timestamp. |
| startSnapshotId         | long   | Scan changes starting from this snapshot (exclusive).                              |
| endSnapshotId           | long   | Scan changes up to this snapshot (inclusive).                                      |
| useSnapshotId           | long   | Read this snapshot in batch mode.                                                  |
| useSnapshotTimestamp    | long   | Millis since the Unix epoch; read the latest snapshot as of this timestamp in batch mode. |
| streamScanStrategy      | enum   | Stream scan strategy for this table. Supported values: `FROM_LATEST_SNAPSHOT` (default), `TABLE_SCAN_THEN_INCREMENTAL`, `FROM_EARLIEST_SNAPSHOT`, `FROM_SNAPSHOT_ID`, `FROM_SNAPSHOT_TIMESTAMP`. |
| splitSize               | long   | Target split size in bytes for this table (Iceberg `read.split.target-size`).      |
| splitLookback           | int    | How many manifests to look back when combining splits (Iceberg `read.split.planning-lookback`). |
| splitOpenFileCost       | long   | Estimated cost to open a file, used when combining splits (Iceberg `read.split.openfile-cost`). |

```hocon
source {
  Iceberg {
    catalog_name = "seatunnel"
    iceberg.catalog.config = {
      type = "hadoop"
      warehouse = "file:///tmp/seatunnel/iceberg/hadoop/"
    }
    namespace = "database1"
    table_list = [
      {
        table = "table_1"
      },
      {
        table = "table_2"
        query = "select fn from table where f1 > 100"
      }
    ]

    plugin_output = "iceberg"
  }
}
```

### Hadoop S3 Catalog

```hocon
source {
  Iceberg {
    catalog_name = "seatunnel"
    iceberg.catalog.config={
      "type"="hadoop"
      "warehouse"="s3a://your_bucket/spark/warehouse/"
    }
    hadoop.config={
      "fs.s3a.aws.credentials.provider" = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
      "fs.s3a.endpoint" = "s3.cn-north-1.amazonaws.com.cn"
      "fs.s3a.access.key" = "xxxxxxxxxxxxxxxxx"
      "fs.s3a.secret.key" = "xxxxxxxxxxxxxxxxx"
      "fs.defaultFS" = "s3a://your_bucket"
    }
    namespace = "your_iceberg_database"
    table = "your_iceberg_table"
    plugin_output = "iceberg_test"
  }
}
```

### Hive Catalog

```hocon
source {
  Iceberg {
    catalog_name = "seatunnel"
    iceberg.catalog.config={
      type = "hive"
      uri = "thrift://localhost:9083"
      warehouse = "hdfs://your_cluster//tmp/seatunnel/iceberg/"
    }

    namespace = "your_iceberg_database"
    table = "your_iceberg_table"
  }
}
```

> Hive metastore compatibility: the Hive catalog is supported with Hive 2.3.9 and 3.1.2, the versions listed under [Key features](#key-features). Standalone Hive Metastore 4.x is not supported yet. Against a standalone HMS 4.2.1, the table-level thrift calls fail with `TApplicationException: Invalid method name: 'get_table'` (wrapped by Iceberg as `Failed to get table info from metastore <db>.<table>`), because `get_table` was removed from the HMS 4 Thrift IDL while the connector's Iceberg HiveCatalog still uses the Hive 2.3.x client protocol. This is tracked in [apache/iceberg#12878](https://github.com/apache/iceberg/issues/12878); the connector will pick up HMS 4.x support once an HMS 4-capable Iceberg metastore client is released. HMS distributions that patch the removed methods back in may accept these calls, but that combination is not covered here.

### Kerberos Authentication

The following example demonstrates how to configure Kerberos authentication for the Iceberg Source when using Hadoop Catalog and HDFS:

```hocon
source {
  Iceberg {
    catalog_name = "seatunnel"
    iceberg.catalog.config = {
      type = "hadoop"
      warehouse = "hdfs://your_cluster/tmp/seatunnel/iceberg/"
    }
    namespace = "your_iceberg_database"
    table = "your_iceberg_table"
    krb5_path = "/etc/krb5.conf"
    kerberos_principal = "hive/your_host@EXAMPLE.COM"
    kerberos_keytab_path = "/path/to/your.keytab"
    plugin_output = "iceberg_kerberos"
  }
}
```

Description:

- `krb5_path`: The path to the `krb5.conf` file for Kerberos authentication.
- `kerberos_principal`: The principal for Kerberos authentication, in the format of `primary/instance@REALM`.
- `kerberos_keytab_path`: The path to the keytab file for Kerberos authentication.

### Column Projection

```hocon
source {
  Iceberg {
    catalog_name = "seatunnel"
    iceberg.catalog.config={
      type = "hadoop"
      warehouse = "hdfs://your_cluster/tmp/seatunnel/iceberg/"
    }
    namespace = "your_iceberg_database"
    table = "your_iceberg_table"

    schema {
      fields {
        f2 = "boolean"
        f1 = "bigint"
        f3 = "int"
        f4 = "bigint"
      }
    }
  }
}
```

## FAQ

### How do I read multiple Iceberg tables in one job?

Use the `table_list` option and provide one entry per table. Do not set `table` at the same time. Each entry can override `table`, `query`, and the snapshot/stream scan options for that table.

### What is the difference between `start_snapshot_id` and `use_snapshot_id`?

In batch mode, `start_snapshot_id` selects an incremental append scan that excludes the specified snapshot; `end_snapshot_id`, when set, is inclusive. In streaming mode, set `stream_scan_strategy = "FROM_SNAPSHOT_ID"` together with `start_snapshot_id`; the selected starting snapshot is included. For a one-time point-in-time batch read, use `use_snapshot_id` without `start_snapshot_id` or `end_snapshot_id`.

### When should I use `start_snapshot_timestamp` versus `start_snapshot_id`?

In streaming mode, set `stream_scan_strategy = "FROM_SNAPSHOT_TIMESTAMP"` together with `start_snapshot_timestamp` (milliseconds since the Unix epoch). The scan starts inclusively at the first snapshot at or after that timestamp; it does not choose the closest snapshot. To select a starting snapshot by ID instead, use `FROM_SNAPSHOT_ID` with `start_snapshot_id`. For a point-in-time batch read, use `use_snapshot_timestamp` or `use_snapshot_id`.

### How does Kerberos authentication work for Iceberg sources?

Set `krb5_path` to the path of your `krb5.conf`, `kerberos_principal` to `primary/instance@REALM`, and `kerberos_keytab_path` to the absolute path of the keytab file. These options are evaluated by the underlying Hadoop FileSystem and only apply when the catalog (`iceberg.catalog.config`) uses Hadoop or Hive catalog with HDFS.

## Changelog

<ChangeLog />
