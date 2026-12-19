import ChangeLog from '../changelog/connector-iceberg.md';

# Apache Iceberg

> Apache Iceberg 源连接器

## 支持 Iceberg 版本

- 1.10.2，支持读取表格式版本（format version）1、2 和 3 的表

## 支持这些引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 关键特性

- [x] [批](../../introduction/concepts/connector-v2-features.md)
- [x] [流](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行性](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义split](../../introduction/concepts/connector-v2-features.md)
- [x] 数据格式
  - [x] parquet
  - [x] orc
  - [x] avro
- [x] iceberg 目录
  - [x] hadoop(2.7.1 , 2.7.5 , 3.1.3)
  - [x] hive(2.3.9 , 3.1.2)

## 描述

Apache Iceberg 的源连接器。它可以支持批处理和流模式。

分片分配失败时，源连接器会保留该批待分配的分片。批处理模式下，连接器将异常上报给引擎，不发送读取结束信号。流模式下，连接器会在后续扫描时重试分配。

## 支持的数据源信息

| 数据源 | 依赖 |                                   Maven                                   |
|--------|------|---------------------------------------------------------------------------|
| Iceberg    | hive-exec | [下载](https://mvnrepository.com/artifact/org.apache.hive/hive-exec)  |
| Iceberg    | libfb303  | [下载](https://mvnrepository.com/artifact/org.apache.thrift/libfb303) |

## 数据库依赖

> 为了与不同版本的 Hadoop 和 Hive 兼容，项目 pom 文件中 hive-exec 的范围是 provided，所以如果您使用 Flink 引擎，首先您可能需要将以下 Jar 包添加到 <FLINK_HOME>/lib 目录，如果您使用 Spark 引擎并与 Hadoop 集成，则不需要添加以下 Jar 包。如果您使用 hadoop s3 目录，您需要为您的 Flink 和 Spark 引擎版本添加 hadoop-aws、aws-java-sdk jars。（其他位置：<FLINK_HOME>/lib、<SPARK_HOME>/jars）

```
hive-exec-xxx.jar
libfb303-xxx.jar
```

> hive-exec 包的某些版本没有 libfb303-xxx.jar，所以您还需要手动导入 Jar 包。

## 数据类型映射

| Iceberg 数据类型 | SeaTunnel 数据类型 |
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
| TIMESTAMP_NS      | TIMESTAMP，scale 9  |
| TIMESTAMPTZ_NS    | TIMESTAMP_TZ，scale 9 |
| UNKNOWN           | NULL                |
| STRING            | STRING              |
| FIXED<br/>BINARY  | BYTES               |
| DECIMAL           | DECIMAL             |
| STRUCT            | ROW                 |
| LIST              | ARRAY               |
| MAP               | MAP                 |

列表（`LIST`）仅在元素类型为 `BOOLEAN`、`INT`、`BIGINT`、`FLOAT`、`DOUBLE` 或 `STRING` 时才能读取；其他元素类型（例如嵌套 STRUCT 或 DECIMAL）的列表会导致作业失败。

`TIMESTAMP_NS`、`TIMESTAMPTZ_NS` 和 `UNKNOWN` 仅存在于格式版本 3 的表中。纳秒时间戳保留纳秒精度，并以列精度（scale）9 表示。暂不支持 `VARIANT`、`GEOMETRY` 和 `GEOGRAPHY` 列，读取时作业会失败；可通过 `query` 选项排除这些列，例如 `select id, ts from table`。被 deletion vector 删除的行不会被读取。不会读取行血缘（row lineage）字段（`_row_id`、`_last_updated_sequence_number`）。

## 源选项

| 参数名                     | 类型    | 必须 | 默认值              | 描述                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
|--------------------------|---------|------|----------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| catalog_name             | string  | 否   | default              | 用户指定的目录名称。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| namespace                | string  | 否   | default              | 后端目录中的 iceberg 数据库名称。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| table                    | string  | 是（`table` / `table_list` 二选一）   | -                    | 后端目录中的 Iceberg 表名称。`table` 和 `table_list` 必须二选一配置，不能同时配置。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| table_list               | list    | 是（`table` / `table_list` 二选一）   | -                    | 后端目录中的 Iceberg 表列表。`table` 和 `table_list` 必须二选一配置，不能同时配置。每一项都可以配置 `table`、`query` 以及该表自己的快照/流式扫描参数。注意：每一项的键使用驼峰命名（例如 `startSnapshotId`、`streamScanStrategy`），详见[多表读取](#多表读取)。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| iceberg.catalog.config   | map     | 是   | -                    | 指定初始化 Iceberg 目录的属性，可以在此文件中引用：[CatalogProperties.java](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/CatalogProperties.java)                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| hadoop.config            | map     | 否   | -                    | 传递给 Hadoop 配置的属性                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| iceberg.hadoop-conf-path | string  | 否   | -                    | 为 'core-site.xml'、'hdfs-site.xml'、'hive-site.xml' 文件指定的加载路径。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| schema                   | config  | 否   | -                    | 使用投影来选择数据列和列顺序。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| case_sensitive           | boolean | 否   | false                | 如果通过 schema [config] 选择了数据列，控制是否将与 schema 的匹配进行区分大小写。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| start_snapshot_timestamp | long    | 否   | -                    | 指示此扫描从表的最新快照开始查找更改，从给定的时间戳开始。<br/>timestamp – 自 Unix 纪元以来的时间戳（毫秒）                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| start_snapshot_id        | long    | 否   | -                    | 指示此扫描从特定快照（独占）开始查找更改。                                                                                                                                                                                                                                                                                                                                                                                                                               |
| end_snapshot_id          | long    | 否   | -                    | 指示此扫描查找更改直到特定快照（包含）。                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| use_snapshot_id          | long    | 否   | -                    | 指示此扫描使用给定的快照 ID。                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| use_snapshot_timestamp   | long    | 否   | -                    | 指示此扫描使用给定时间（毫秒）的最新快照。timestamp – 自 Unix 纪元以来的时间戳（毫秒）                                                                                                                                                                                                                                                                                                                                                            |
| stream_scan_strategy     | enum    | 否   | FROM_LATEST_SNAPSHOT | 流模式执行的启动策略，如果不指定任何值，默认使用 `FROM_LATEST_SNAPSHOT`，可选值为：<br/>TABLE_SCAN_THEN_INCREMENTAL：执行常规表扫描，然后切换到增量模式。<br/>FROM_LATEST_SNAPSHOT：从最新快照（包含）开始增量模式。<br/>FROM_EARLIEST_SNAPSHOT：从最早快照（包含）开始增量模式。<br/>FROM_SNAPSHOT_ID：从具有特定 id（包含）的快照开始增量模式。<br/>FROM_SNAPSHOT_TIMESTAMP：从具有特定时间戳（包含）的快照开始增量模式。 |
| increment.scan-interval  | long    | 否   | 2000                 | 增量扫描的间隔（毫秒），必须为正数                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| common-options           |         | 否   | -                    | 源插件通用参数，请参考 [源通用选项](../common-options/source-common-options.md) 详见。                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| query                    | String  | 否   | -                    | 用于过滤或投影 Iceberg 数据的 select DML。这里使用固定占位表名 `table`，不要写真实表名，也不支持表别名。例如：`select * from table where f1 > 100`、`select fn from table where f1 > 100`。当前对 LIKE 语法的支持有限：LIKE 模式不应以 `%` 开头，例如 `select f1 from table where f2 like 'tom%'`。                                                                                                                                                                                                                                                       |
| krb5_path                              | string  | 否       | /etc/krb5.conf              | `krb5.conf` 文件的路径，用于 Kerberos 认证。                                                                                                                                                                                                                                                                |
| kerberos_principal                     | string  | 否       | -                            | Kerberos 认证的 principal。                                                                                                                                                                                                                                                                               |
| kerberos_keytab_path                   | string  | 否       | -                            | Kerberos 认证的 keytab 文件路径。                                                                                                                                                                                                                                                                         |

## 源选项说明

### krb5_path [string]

`krb5.conf` 文件的路径，用于 Kerberos 认证。

### kerberos_principal [string]

Kerberos 认证的 principal。

### kerberos_keytab_path [string]

Kerberos 认证的 keytab 文件路径。

## 任务示例

### 简单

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

### 多表读取

一个 Iceberg Source 需要读取多张表时使用 `table_list`，不要同时配置 `table`。

`table_list` 的每一项按独立配置解析，支持以下每表级别的键。注意：与根级别选项不同，这些键使用驼峰命名（camelCase）：

| 每表键                   | 类型   | 描述                                                                                   |
|-------------------------|--------|----------------------------------------------------------------------------------------|
| namespace               | string | 不生效：每一项都会被根级别 `namespace` 覆盖。如需读取其他数据库，请在 `table` 中使用限定名 `db.table`。 |
| table                   | string | Iceberg 表名。                                                                     |
| query                   | string | 该表的过滤 query，含义与根级别 `query` 选项相同。                                      |
| startSnapshotTimestamp  | long   | 自 Unix 纪元以来的毫秒时间戳；从该时间点最近的快照开始扫描变更。                        |
| startSnapshotId         | long   | 从指定快照（不包含）开始扫描变更。                                                      |
| endSnapshotId           | long   | 扫描变更直到指定快照（包含）。                                                          |
| useSnapshotId           | long   | 批量模式下读取指定快照。                                                                |
| useSnapshotTimestamp    | long   | 自 Unix 纪元以来的毫秒时间戳；批量模式下读取该时间点最近的快照。                        |
| streamScanStrategy      | enum   | 该表的流式扫描策略。可选值：`FROM_LATEST_SNAPSHOT`（默认）、`TABLE_SCAN_THEN_INCREMENTAL`、`FROM_EARLIEST_SNAPSHOT`、`FROM_SNAPSHOT_ID`、`FROM_SNAPSHOT_TIMESTAMP`。 |
| splitSize               | long   | 该表的目标 split 大小（字节），对应 Iceberg `read.split.target-size`。                   |
| splitLookback           | int    | 合并 split 时向前查看的 manifest 数量，对应 Iceberg `read.split.planning-lookback`。     |
| splitOpenFileCost       | long   | 打开一个文件的估算开销，用于合并 split，对应 Iceberg `read.split.openfile-cost`。        |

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

### Hadoop S3 目录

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

### Hive 目录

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

> Hive metastore 兼容性：Hive catalog 支持的 Hive 版本为 2.3.9 和 3.1.2（见[关键特性](#关键特性)）。暂不支持独立的 Hive Metastore 4.x。针对独立 HMS 4.2.1 实测，表级别的 thrift 调用会报错 `TApplicationException: Invalid method name: 'get_table'`（Iceberg 会将其包装为 `Failed to get table info from metastore <db>.<table>`），根因是 `get_table` 方法已从 HMS 4 的 Thrift IDL 中移除，而连接器依赖的 Iceberg HiveCatalog 仍在使用 Hive 2.3.x 客户端协议。该问题在 [apache/iceberg#12878](https://github.com/apache/iceberg/issues/12878) 中跟踪，待 Iceberg 发布支持 HMS 4 的 metastore 客户端后，连接器将跟进支持。部分 HMS 发行版把移除的方法打回了 thrift 接口，这类环境可能可以正常工作，但不属于本文档覆盖的支持范围。

### Kerberos 认证

以下示例演示了在使用 Hadoop Catalog 和 HDFS 时如何配置 Iceberg Source 的 Kerberos 认证：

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

说明：

- `krb5_path`：用于 Kerberos 认证的 `krb5.conf` 文件路径。
- `kerberos_principal`：Kerberos 认证的 principal，格式为 `primary/instance@REALM`。
- `kerberos_keytab_path`：Kerberos 认证的 keytab 文件路径。

### 列投影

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

### 使用自定义端点和静态凭据的 Glue 兼容 Catalog

下面的凭据提供器为 Glue 提供凭据，也是 S3 未显式配置凭据时的默认回退。
如需为 S3 使用不同的凭据，请显式配置 `s3.access-key-id` 和 `s3.secret-access-key`
（使用临时会话凭据时可额外配置 `s3.session-token`）；这些显式配置的 S3 凭据优先于该凭据提供器。
生产凭据应通过[配置加密](../../introduction/configuration/config-encryption-decryption.md)保护，
并限制对作业配置的访问；以下值均为占位符。

```hocon
source {
  Iceberg {
    catalog_name = "seatunnel_test"
    iceberg.catalog.config = {
      warehouse = "s3://your-bucket/warehouse/"
      catalog-impl = "org.apache.iceberg.aws.glue.GlueCatalog"
      io-impl = "org.apache.iceberg.aws.s3.S3FileIO"
      client.region = "your-region"
      client.credentials-provider = "org.apache.seatunnel.connectors.seatunnel.iceberg.aws.StaticAwsCredentialsProvider"
      client.credentials-provider.access-key-id = "YOUR_GLUE_ACCESS_KEY"
      client.credentials-provider.secret-access-key = "YOUR_GLUE_SECRET_ACCESS_KEY"
      s3.access-key-id = "YOUR_S3_ACCESS_KEY"
      s3.secret-access-key = "YOUR_S3_SECRET_ACCESS_KEY"
      glue.endpoint = "https://hostname:port"
      glue.id = "YOUR_GLUE_CATALOG_ID"
    }
    namespace = "seatunnel_namespace"
    table = "iceberg_source_table"
  }
}
```

## 变更日志

<ChangeLog />
