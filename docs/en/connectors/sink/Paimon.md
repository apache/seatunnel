import ChangeLog from '../changelog/connector-paimon.md';

# Paimon

> Paimon sink connector

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

Sink connector for Apache Paimon. It supports CDC mode and auto-create table.

### Comparison between SeaTunnel and Paimon version

| Seatunnel Version | Paimon Version   |
|-------------------|------------------|
| 2.3.2  -  2.3.3   | 0.4-SNAPSHOT     |
| 2.3.4             | 0.6-SNAPSHOT     |
| 2.3.5  -  2.3.11  | 0.7.0-incubating |
| 2.3.12  - 2.3.13  | 1.1.1            |

### Key Considerations for Upgrading Paimon from `0.7.0-incubating` to `1.1.1`

1. **Backup Recommendations**
   Although compatibility is ensured, it is strongly recommended to backup critical data, especially the metadata directory, before initiating the upgrade.
2. **Gradual Upgrade Process**
   - **Test Environment Validation**: First validate the upgrade process in a staging environment.
   - **Update JAR Files**: Replace Paimon JAR files with version 1.1.1.
   - **Automatic Format Upgrade**: The system will automatically detect and upgrade older file formats.
3. **Configuration Check**
   Review your configurations to ensure no deprecated options are in use. While most configurations remain backward-compatible, deprecated settings may require updates.
4. **Post-Upgrade Validation**
   Verify the following after upgrading:
   - **Read/Write Operations**: Ensure data ingestion and retrieval workflows function normally.
   - **Query Performance**: Confirm that query response times meet expectations.
   - **New Feature Verification**: Test all newly introduced features (e.g., time travel, enhanced compaction) to ensure proper functionality.

**Note**: These steps help minimize risks and ensure a smooth transition to the stable version 1.1.1.

## Supported DataSource Info

| Datasource | Dependent |                                   Maven                                   |
|------------|-----------|---------------------------------------------------------------------------|
| Paimon     | hive-exec | [Download](https://mvnrepository.com/artifact/org.apache.hive/hive-exec)  |
| Paimon     | libfb303  | [Download](https://mvnrepository.com/artifact/org.apache.thrift/libfb303) |

## Database Dependency

> In order to be compatible with different versions of Hadoop and Hive, the scope of hive-exec in the project pom file are provided, so if you use the Flink engine, first you may need to add the following Jar packages to <FLINK_HOME>/lib directory, if you are using the Spark engine and integrated with Hadoop, then you do not need to add the following Jar packages.

```
hive-exec-xxx.jar
libfb303-xxx.jar
```

> Some versions of the hive-exec package do not have libfb303-xxx.jar, so you also need to manually import the Jar package.

## Key features

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table write](../../introduction/concepts/connector-v2-features.md)
- [ ] [timer flush](../../introduction/concepts/connector-v2-features.md)

## Options

| name                         | type    | required | default value                | Description                                                                                                                                                      |
|------------------------------|---------|----------|------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| warehouse                    | String  | Yes      | -                            | Paimon warehouse path. Must not be blank. For `rest`, use the managed warehouse name instead of a path.                                                                                                                                           |
| catalog_name                 | String  | No       | paimon                       | The name of the Paimon catalog.                                                                                                                                  |
| catalog_type                 | String  | No       | filesystem                   | Catalog type of Paimon. Supports `filesystem`, `hive` and `rest`.                                                                                                        |
| catalog_uri                  | String  | Yes when `catalog_type` is `hive` or `rest` | -                            | Catalog URI of Paimon: the Hive metastore URI, or the REST catalog endpoint. Required when `catalog_type` is `hive` or `rest`.                                                                                                  |
| token.provider               | String  | Yes when `catalog_type` is `rest` | -                            | Authentication provider for the REST catalog: exactly `bear` or `dlf`. |
| token                        | String  | Yes when `token.provider` is `bear` | -                            | Bearer token for the REST catalog. |
| dlf.access-key-id            | String  | Yes when `token.provider` is `dlf` | -                            | DLF access key ID. |
| dlf.access-key-secret        | String  | Yes when `token.provider` is `dlf` | -                            | DLF access key secret. |
| dlf.security-token           | String  | No       | -                            | Optional temporary DLF security token. |
| dlf.region                   | String  | No       | -                            | DLF region. Inferred from `catalog_uri` when omitted. |
| database                     | String  | Yes      | -                            | The database you want to access. Must not be blank.                                                                                                                                 |
| table                        | String  | Yes      | -                            | The table you want to access. Must not be blank.                                                                                                                                    |
| user                         | String  | No       | -                            | The Paimon user used to access the table. Required when the underlying catalog enforces authentication.                                                          |
| password                     | String  | No       | -                            | The Paimon user password. Set it when the underlying catalog enforces authentication; the connector does not enforce a pairing with `user`.                                       |
| hdfs_site_path               | String  | No       | -                            | Deprecated. The path of `hdfs-site.xml`. Prefer `paimon.hadoop.conf` or `paimon.hadoop.conf-path` for new jobs.                                                  |
| schema_save_mode             | Enum    | No       | CREATE_SCHEMA_WHEN_NOT_EXIST | The schema save mode.                                                                                                                                            |
| data_save_mode               | Enum    | No       | APPEND_DATA                  | The data save mode. When set to `DROP_DATA`, Paimon clears current active rows via a native truncate (`OVERWRITE`) commit instead of dropping and recreating the table, so table identity, schema history, tags, branches, and earlier snapshots (subject to Paimon's snapshot retention policy) are preserved. |
| paimon.table.primary-keys    | String  | No       | -                            | Default comma-separated list of columns (primary key) that identify a row in tables. (Notice: The partition field needs to be included in the primary key fields.) |
| paimon.table.partition-keys  | String  | No       | -                            | Default comma-separated list of partition fields to use when creating tables.                                                                                    |
| paimon.table.write-props     | Map     | No       | -                            | Properties passed to Paimon table creation and dynamically overlaid onto existing tables at runtime (immutable options apply only at table creation), see [Paimon CoreOptions](https://paimon.apache.org/docs/master/maintenance/configurations/#coreoptions). |
| paimon.database.props        | Map     | No       | -                            | Properties passed through to the Paimon catalog when creating a database (such as `comment`, `owner`, `location`, or custom database properties). See below. |
| table_options                | Map     | No       | -                            | Sink-specific table options for SaveMode auto-create only (not runtime write-props). See below.                                                                  |
| paimon.hadoop.conf           | Map     | No       | -                            | Properties in Hadoop conf.                                                                                                                                       |
| paimon.hadoop.conf-path      | String  | No       | -                            | The specified loading path for `core-site.xml`, `hdfs-site.xml`, and `hive-site.xml` files.                                                                      |
| paimon.table.non-primary-key | Boolean | No       | false                        | Switch to create `table with PK` or `table without PK`. `true`: table without PK, `false`: table with PK.                                                       |
| branch                       | String  | No       | -                            | The branch name of the Paimon table to write data to. If omitted, data is written to the main branch. For non-main branches, the main table and target branch must already exist, and `schema_save_mode=RECREATE_SCHEMA` or `data_save_mode=DROP_DATA` is not supported. |
| multi_table_sink_replica | int | No | 1 | The replica number of multi table sink writer. Keep it at 1: the Paimon writer does not declare a replica mode yet, so a value above 1 is rejected. See [Sink Common Options](../common-options/sink-common-options.md). |

### table_options [Map]

Sink-specific table options applied when SaveMode auto-creates the target table. They take effect only when `schema_save_mode` triggers table creation, such as `CREATE_SCHEMA_WHEN_NOT_EXIST` or `RECREATE_SCHEMA`. They do **not** alter an existing table and do **not** change runtime writer settings such as `changelog-producer` / `changelog-tmp-path` derived from `paimon.table.write-props`.

`table_options` are merged into the schema options used by auto-create. **On key conflict, `paimon.table.write-props` wins**, so existing jobs that only set write-props keep their current behavior. `paimon.table.write-props` remains the runtime writer config. Use CoreOptions keys from the [Paimon CoreOptions documentation](https://paimon.apache.org/docs/master/maintenance/configurations/#coreoptions); SeaTunnel does not maintain an allowlist—invalid keys fail when Paimon creates the table. Blank keys and null values are rejected at job submission.

> **Upgrade Note**
>
> Starting with dynamic `paimon.table.write-props` overlay on existing tables, mutable Paimon options configured in `paimon.table.write-props` (for example `write-buffer-size`, `file.format`, compaction, or snapshot retention options) now take effect at runtime even when the target table already exists, without altering the persisted catalog/metastore table options. Immutable table-creation options (such as `bucket`, `bucket-key`, `merge-engine`) and `changelog-producer` / `changelog-tmp-path` remain skipped on existing tables. Before upgrading, review existing jobs that write to pre-existing Paimon tables and remove any unintended `paimon.table.write-props` entries that were previously ignored.

Example:

```hocon
sink {
  Paimon {
    warehouse = "file:///tmp/paimon"
    database = "seatunnel"
    table = "test"
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    table_options = {
      bucket = "4"
      file.format = "parquet"
    }
    # Wins over table_options when the same key is set
    paimon.table.write-props = {
      bucket = "8"
    }
  }
}
```

### paimon.database.props [Map]

Properties passed through to the Paimon catalog when creating a new database (`Catalog#createDatabase(name, ignoreIfExists, properties)`). They take effect only when the target database does not yet exist and do **not** alter an existing database.

SeaTunnel does not restrict keys to an allowlist: any valid key-value pair is forwarded directly to the underlying Paimon catalog (for example `comment`, `owner`, `location`, `table-default.*`, or custom Hive Metastore `DBPROPERTIES`). Blank keys, keys with leading/trailing whitespace, null values, and a blank `owner` value are rejected during configuration validation. In HOCON configuration, wrap keys containing `.` in double quotes (for example `"table-default.file.format" = "parquet"`).

When `paimon.database.props` is omitted or empty, SeaTunnel preserves the existing two-argument `Catalog#createDatabase(name, ignoreIfExists)` call and relies on the catalog's default database metadata (including Hive Metastore default ownership). To set a database owner explicitly on Hive or other catalogs, configure `owner` inside `paimon.database.props`.

> **Note**
>
> Paimon's `filesystem` catalog does not persist database properties: specifying `location` fails in Paimon and other properties are ignored with a warning by Paimon.

Example:

```hocon
sink {
  Paimon {
    catalog_type = "hive"
    catalog_uri = "thrift://localhost:9083"
    warehouse = "hdfs://nameservice1/warehouse/paimon"
    database = "orders_db"
    table = "orders"
    paimon.database.props = {
      owner = "data_owner"
      comment = "Orders database"
      "table-default.file.format" = "parquet"
    }
  }
}
```

## Checkpoint in batch mode

When you set `checkpoint.interval` to a value greater than 0 in batch mode, the paimon connector will commit the data to the paimon table when the checkpoint triggers after a certain number of records have been written. At this moment, the written data in paimon that is visible. 
However, if you do not set `checkpoint.interval` in batch mode, the paimon sink connector will commit the data after all records are written. The written data in paimon that is not visible until the batch task completes.

## Changelog Producer

Configure `changelog-producer` to enable the changelog producer mode of the Paimon table. If you use
the auto-create table function of the Paimon sink, set this property in `paimon.table.write-props`
or `table_options`. For existing tables created out-of-band, set it on the table itself.

The changelog producer mode of the Paimon table has [four modes](https://paimon.apache.org/docs/master/primary-key-table/changelog-producer/): `none`, `input`, `lookup`, and `full-compaction`.

All `changelog-producer` modes are currently supported. The default is `none`.

* [`none`](https://paimon.apache.org/docs/master/primary-key-table/changelog-producer/#none)
* [`input`](https://paimon.apache.org/docs/master/primary-key-table/changelog-producer/#input)
* [`lookup`](https://paimon.apache.org/docs/master/primary-key-table/changelog-producer/#lookup)
* [`full-compaction`](https://paimon.apache.org/docs/master/primary-key-table/changelog-producer/#full-compaction)

> **Note**
>
> When you use a streaming mode to read a Paimon table, different `changelog-producer` modes will
> produce [different results](../source/Paimon.md#read-paimon-table-changelog). Pick `input` for the most faithful
> pass-through of upstream CDC events, or `lookup` / `full-compaction` if the upstream does not emit
> full changelog records.

## Filesystems
The Paimon connector supports writing data to multiple file systems. Currently, the supported file systems are HDFS and S3.
If you use the S3 filesystem, configure `fs.s3a.access-key`, `fs.s3a.secret-key`, `fs.s3a.endpoint`, `fs.s3a.path.style.access`, and `fs.s3a.aws.credentials.provider` properties in the `paimon.hadoop.conf` option.
The warehouse path should start with `s3a://`.

## Schema Evolution

CDC ingestion supports a limited number of schema changes. The currently supported schema changes are:

* Adding columns.

* Modifying a column type. More specifically, when you modify the column type, the following changes are supported:

  * altering from a string type (`char`, `varchar`, `text`) to another string type with longer length,
  * altering from a binary type (`binary`, `varbinary`, `blob`) to another binary type with longer length,
  * altering from an integer type (`tinyint`, `smallint`, `int`, `bigint`) to another integer type with wider range,
  * altering from a floating-point type (`float`, `double`) to another floating-point type with wider range.

  > **Note**
  >
  > If `{oldType}` and `{newType}` belong to the same type family, but the old type has higher
  > precision than the new type, this conversion is ignored.

* Dropping columns.

* Renaming columns (optionally combined with the same type-widening / column-position /
  comment / nullability changes listed under "Modifying a column type" above — the change
  handler applies those updates and renames the column in the same step when the name
  differs).

### Field Name Alignment

When writing to an existing Paimon table whose column order differs from the upstream schema (for example, after column reordering by a transform or when the target table was pre-created out-of-band), the Paimon sink aligns upstream fields to target columns by **exact field name** (case-sensitive) instead of column position, including nested `ROW` fields. Both source and target schemas must still have the exact same field count, field names, and compatible types at every level (including when a nested `ROW` value is `null`); missing, extra, or type-incompatible fields are rejected.


## Examples

### REST catalog authentication

`catalog_type = "rest"` uses the REST implementation included in Paimon 1.1.1. Set `catalog_uri` to the HTTPS catalog endpoint and `warehouse` to the managed warehouse **name**, not an HDFS/S3 path. The REST server supplies table locations; workers still need access and credentials for the underlying storage. Existing filesystem and Hive configurations are unchanged.

For REST, `catalog_uri` must be an HTTP or HTTPS URL with a host and no user information. Use HTTPS outside loopback testing: HTTP to a non-loopback host produces a warning because authentication credentials travel in clear text. `token.provider` is required and accepts exactly `bear` or `dlf`. `bear` requires a non-blank `token`; `dlf` requires both `dlf.access-key-id` and `dlf.access-key-secret`.

Bearer tokens and DLF credentials are masked in parsed-configuration logs. For configuration encryption, `token` is included in the default `shade.identifier` handling; add the DLF secret keys explicitly to `shade.options` to encrypt and decrypt them. Log masking alone does not encrypt configuration. Do not put credentials in endpoint URLs. Supply secrets through environment variables or your deployment's secret mechanism.

Only explicitly configured Hadoop storage properties are forwarded to REST. Catalog and authentication keys (`uri`, `warehouse`, `metastore`, `token`, `token.*`, `dlf.*`, including `hadoop.`-prefixed forms) are rejected in `paimon.hadoop.conf` and the configured Hadoop XML files. Configure REST authentication with the top-level options shown below. `dlf.token-path`, `dlf.token-loader`, `dlf.token-ecs-*`, and `token.refresh-time` are not supported in this version and cannot be enabled through `paimon.hadoop.conf`.

Parsed-configuration masking does not redact dependency logs. Paimon 1.1.1 logs Hadoop storage-property values, which may include credentials, when `org.apache.paimon.utils.HadoopUtils` DEBUG logging is enabled. Keep this logger at INFO or higher when using credential-bearing storage configuration.

Paimon 1.1.1's shared OkHttp client follows cross-host redirects and forwards `x-dlf-security-token`, although it strips bearer `Authorization`. Use trusted catalog endpoints that do not redirect to another host; do not rely on redirects to protect DLF temporary credentials. This dependency limitation is not changed by the connector.

Bearer example:

```hocon
sink {
  Paimon {
    catalog_type = "rest"
    catalog_uri = "https://catalog.example.com"
    warehouse = "managed-warehouse"
    database = "example_db"
    table = "example_table"
    "token.provider" = "bear"
    token = ${PAIMON_REST_TOKEN}
  }
}
```

DLF example (replace `catalog_uri` with your DLF endpoint):

```hocon
sink {
  Paimon {
    catalog_type = "rest"
    catalog_uri = "https://catalog.example.com"
    warehouse = "managed-warehouse"
    database = "example_db"
    table = "example_table"
    "token.provider" = "dlf"
    "dlf.access-key-id" = ${DLF_ACCESS_KEY_ID}
    "dlf.access-key-secret" = ${DLF_ACCESS_KEY_SECRET}
    "dlf.security-token" = ${?DLF_SECURITY_TOKEN}
    "dlf.region" = "cn-hangzhou"
  }
}
```

`dlf.security-token` is optional and only needed for temporary credentials. `dlf.region` may be omitted if Paimon can infer it from the DLF endpoint. The connector forwards static credentials; it does not implement automatic refresh of temporary credentials. Live DLF authentication and cloud-storage permissions must be verified in the target deployment.

### Schema evolution
```hocon
env {
  # You can set engine configuration here
  parallelism = 5
  job.mode = "STREAMING"
  checkpoint.interval = 5000
  read_limit.bytes_per_second=7000000
  read_limit.rows_per_second=400
}

source {
  MySQL-CDC {
    server-id = 5652-5657
    username = "st_user_source"
    password = "mysqlpw"
    table-names = ["shop.products"]
    url = "jdbc:mysql://mysql_cdc_e2e:3306/shop"
    
    schema-changes.enabled = true
  }
}

sink {
  Paimon {
    warehouse = "file:///tmp/paimon"
    database = "mysql_to_paimon"
    table = "products"
  }
}
```

### Single table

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
    table-names = ["seatunnel.role"]
  }
}

transform {
}

sink {
  Paimon {
    catalog_name="seatunnel_test"
    warehouse="file:///tmp/seatunnel/paimon/hadoop-sink/"
    database="seatunnel"
    table="role"
  }
}
```

### Single table with s3 filesystem

```hocon
env {
  execution.parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    schema = {
      fields {
        c_map = "map<string, string>"
        c_array = "array<int>"
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_bytes = bytes
        c_date = date
        c_decimal = "decimal(38, 18)"
        c_timestamp = timestamp
      }
    }
  }
}

sink {
  Paimon {
    warehouse = "s3a://test/"
    database = "seatunnel_namespace11"
    table = "st_test"
    paimon.hadoop.conf = {
        fs.s3a.access-key=G52pnxg67819khOZ9ezX
        fs.s3a.secret-key=SHJuAQqHsLrgZWikvMa3lJf5T0NfM5LMFliJh9HF
        fs.s3a.endpoint="http://minio4:9000"
        fs.s3a.path.style.access=true
        fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
    }
  }
}
```

### Single table(Specify hadoop HA config and kerberos config)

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
    table-names = ["seatunnel.role"]
  }
}

transform {
}

sink {
  Paimon {
    catalog_name="seatunnel_test"
    warehouse="hdfs:///tmp/seatunnel/paimon/hadoop-sink/"
    database="seatunnel"
    table="role"
    paimon.hadoop.conf = {
      fs.defaultFS = "hdfs://nameservice1"
      dfs.nameservices = "nameservice1"
      dfs.ha.namenodes.nameservice1 = "nn1,nn2"
      dfs.namenode.rpc-address.nameservice1.nn1 = "hadoop03:8020"
      dfs.namenode.rpc-address.nameservice1.nn2 = "hadoop04:8020"
      dfs.client.failover.proxy.provider.nameservice1 = "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider"
      dfs.client.use.datanode.hostname = "true"
      security.kerberos.login.principal = "your-kerberos-principal"
      security.kerberos.login.keytab = "your-kerberos-keytab-path"
    }
  }
}
```

### Single table(Specify hadoop HA config with hadoop_user_name) 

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
    table-names = ["seatunnel.role"]
  }
}

transform {
}

sink {
  Paimon {
    catalog_name="seatunnel_test"
    warehouse="hdfs:///tmp/seatunnel/paimon/hadoop-sink/"
    database="seatunnel"
    table="role"
    paimon.hadoop.conf = {
      hadoop_user_name = "hdfs"
      fs.defaultFS = "hdfs://nameservice1"
      dfs.nameservices = "nameservice1"
      dfs.ha.namenodes.nameservice1 = "nn1,nn2"
      dfs.namenode.rpc-address.nameservice1.nn1 = "hadoop03:8020"
      dfs.namenode.rpc-address.nameservice1.nn2 = "hadoop04:8020"
      dfs.client.failover.proxy.provider.nameservice1 = "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider"
      dfs.client.use.datanode.hostname = "true"
      security.kerberos.login.principal = "your-kerberos-principal"
      security.kerberos.login.keytab = "your-kerberos-keytab-path"
    }
  }
}
```

### Single table(Hive catalog)

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    schema = {
      fields {
        pk_id = bigint
        name = string
        score = int
      }
      primaryKey {
        name = "pk_id"
        columnNames = [pk_id]
      }
    }
    rows = [
      {
        kind = INSERT
        fields = [1, "A", 100]
      },
      {
        kind = INSERT
        fields = [2, "B", 100]
      },
      {
        kind = INSERT
        fields = [3, "C", 100]
      },
      {
        kind = INSERT
        fields = [3, "C", 100]
      },
      {
        kind = INSERT
        fields = [3, "C", 100]
      },
      {
        kind = INSERT
        fields = [3, "C", 100]
      }
      {
        kind = UPDATE_BEFORE
        fields = [1, "A", 100]
      },
      {
        kind = UPDATE_AFTER
        fields = [1, "A_1", 100]
      },
      {
        kind = DELETE
        fields = [2, "B", 100]
      }
    ]
  }
}

sink {
  Paimon {
    schema_save_mode = "RECREATE_SCHEMA"
    catalog_name="seatunnel_test"
    catalog_type="hive"
    catalog_uri="thrift://hadoop04:9083"
    warehouse="hdfs:///tmp/seatunnel"
    database="seatunnel_test"
    table="st_test3"
    paimon.hadoop.conf = {
      fs.defaultFS = "hdfs://nameservice1"
      dfs.nameservices = "nameservice1"
      dfs.ha.namenodes.nameservice1 = "nn1,nn2"
      dfs.namenode.rpc-address.nameservice1.nn1 = "hadoop03:8020"
      dfs.namenode.rpc-address.nameservice1.nn2 = "hadoop04:8020"
      dfs.client.failover.proxy.provider.nameservice1 = "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider"
      dfs.client.use.datanode.hostname = "true"
    }
  }
}

```

### Single table with write props of paimon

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
    table-names = ["seatunnel.role"]
  }
}

sink {
  Paimon {
    catalog_name="seatunnel_test"
    warehouse="file:///tmp/seatunnel/paimon/hadoop-sink/"
    database="seatunnel"
    table="role"
    paimon.table.write-props = {
        bucket = 2
        file.format = "parquet"
    }
    paimon.table.partition-keys = "dt"
    paimon.table.primary-keys = "pk_id,dt"
  }
}
```

#### Write with the `changelog-producer` attribute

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
  table-names = ["seatunnel.role"]
 }
}

sink {
 Paimon {
  catalog_name = "seatunnel_test"
  warehouse = "file:///tmp/seatunnel/paimon/hadoop-sink/"
  database = "seatunnel"
  table = "role"
  paimon.table.write-props = {
   changelog-producer = full-compaction
   changelog-tmp-path = /tmp/paimon/changelog
  }
 }
}
```

### Write to dynamic bucket table 

Single dynamic bucket table with write props of paimon，operates on the primary key table and bucket is -1.

> Notes:
> - Currently only the ordinary dynamic bucket mode is supported (the primary key must include all partition fields).
> - When running in a cluster environment, `parallelism` must be set to `1`; otherwise, data duplication may occur.

#### core options

Please [reference](https://paimon.apache.org/docs/master/primary-key-table/data-distribution/#dynamic-bucket)

|              name              | type | required | default values |                  Description                   |
|--------------------------------|------|----------|----------------|------------------------------------------------|
| dynamic-bucket.target-row-num  | long | no       | 2000000L       | controls the target row number for one bucket. |
| dynamic-bucket.initial-buckets | int  | no       |                | controls the number of initialized bucket.     |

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
    table-names = ["seatunnel.role"]
  }
}

sink {
  Paimon {
    catalog_name="seatunnel_test"
    warehouse="file:///tmp/seatunnel/paimon/hadoop-sink/"
    database="seatunnel"
    table="role"
    paimon.table.write-props = {
        bucket = -1
        dynamic-bucket.target-row-num = 50000
    }
    paimon.table.partition-keys = "dt"
    paimon.table.primary-keys = "pk_id,dt"
  }
}
```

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
  Paimon {
    catalog_name="seatunnel_test"
    warehouse="file:///tmp/seatunnel/paimon/hadoop-sink/"
    database="${database_name}_test"
    table="${table_name}_test"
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
  Paimon {
    catalog_name="seatunnel_test"
    warehouse="file:///tmp/seatunnel/paimon/hadoop-sink/"
    database="${schema_name}_test"
    table="${table_name}_test"
  }
}
```

### paimon enable privilege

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
  Paimon {
    catalog_name = "seatunnel_test"
    warehouse = "file:///tmp/seatunnel/paimon/hadoop-sink/"
    database = "${database_name}"
    table = "${table_name}"
    user = "paimon"
    password = "******"
  }
}
```

### Truncate target table on startup with Hive catalog

This example recreates the Hive-catalogued Paimon table from the upstream schema on each job start
(`schema_save_mode = "RECREATE_SCHEMA"`) and clears existing data so the sink behaves as a fresh
overwrite. Useful for full-refresh batch jobs.

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    schema = {
      fields {
        pk_id = bigint
        name = string
        score = int
      }
      primaryKey {
        name = "pk_id"
        columnNames = [pk_id]
      }
    }
    rows = [
      { kind = INSERT, fields = [1, "A", 100] }
      { kind = INSERT, fields = [2, "B", 100] }
      { kind = INSERT, fields = [3, "C", 100] }
      { kind = UPDATE_BEFORE, fields = [1, "A", 100] }
      { kind = UPDATE_AFTER,  fields = [1, "A_1", 100] }
      { kind = DELETE,        fields = [2, "B", 100] }
    ]
  }
}

sink {
  Paimon {
    warehouse = "hdfs:///tmp/paimon"
    catalog_type = "hive"
    catalog_uri = "thrift://hadoop04:9083"
    database = "seatunnel_namespace12"
    table = "st_test"
    schema_save_mode = "RECREATE_SCHEMA"
    data_save_mode = "DROP_DATA"
    paimon.hadoop.conf = {
      fs.defaultFS = "hdfs://nameservice1"
      dfs.nameservices = "nameservice1"
      dfs.ha.namenodes.nameservice1 = "nn1,nn2"
      dfs.namenode.rpc-address.nameservice1.nn1 = "hadoop03:8020"
      dfs.namenode.rpc-address.nameservice1.nn2 = "hadoop04:8020"
      dfs.client.failover.proxy.provider.nameservice1 = "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider"
      dfs.client.use.datanode.hostname = "true"
    }
  }
}
```

## FAQ

### Does Paimon sink support automatic table creation and schema evolution?

Yes. When `schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"`, SeaTunnel automatically initializes the destination Paimon table using upstream table schema and primary key information.

### How does Paimon sink achieve exactly-once writes?

Paimon sink integrates with engine two-phase commit (2PC) checkpoint mechanisms across SeaTunnel Zeta, Flink, and Spark. Data written during a checkpoint interval is committed as a formal Paimon snapshot only after checkpoint barriers are fully acknowledged.

### Which table types (Primary Key vs Append-Only) are supported?

Both table types are supported. If the target table defines primary keys (`paimon.table.primary-keys`), the sink performs upsert/delete operations. If no primary keys are defined, the table operates in append-only mode.

## Changelog

<ChangeLog />
