import ChangeLog from '../changelog/connector-hive.md';

# Hive

> Hive Sink 连接器

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

将数据写入 Hive 表。连接器使用 Hive Metastore 管理表，并将数据文件（text、parquet、ORC）写入 HDFS（或配置后的 S3/OSS）。文件格式由目标 Hive 表的 `STORED AS` 设置决定。默认使用两阶段提交协议：写入阶段数据文件先存放在临时事务目录中，checkpoint 提交时才最终落盘——将暂存文件重命名到位，并向 Hive Metastore 注册分区元数据。文件是逐个顺序发布的，因此 checkpoint 提交并不是覆盖全部文件的原子事务，也不会自动回滚已经发布的文件；提交失败的部分会随恢复的 checkpoint 状态重试。

:::tip 提示

为了使用此连接器，您必须确保您的 Spark/Flink 集群已经集成了 Hive。测试过的 Hive 版本是 2.3.9 和 3.1.3。

如果您使用 SeaTunnel 引擎，请使用发行包自带的 `seatunnel-shade-hadoop3-uber-*.jar`，并将 `hive-exec-3.1.3.jar` 和 `libfb303-0.9.3.jar` 添加到 `$SEATUNNEL_HOME/lib/` 目录。
:::

## 关键特性

- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)

默认情况下，我们使用 2PC 提交来确保“精确一次”。

- [x] 文件格式（由 Hive 表的 `STORED AS` 存储格式决定）
    - [x] 文本
    - [x] Parquet
    - [x] ORC
- [x] 压缩编解码器
    - [x] LZO

## 选项

| 名称                                    | 类型      | 必需 | 默认值            | 描述                                                                            |
|---------------------------------------|---------|----|----------------|---------------------------------------------------------------------------------|
| table_name                            | string  | 是    | -              | 目标 Hive 表名，例如 `db1.table1`。多表模式下可使用 `${database_name}.${table_name}`，SeaTunnel 会用上游值进行替换。 |
| metastore_uri                         | string  | 否    | -              | Hive Metastore URI。当未通过 `hive_site_path`、`hive.hadoop.conf-path` 或 `hive.hadoop.conf` 配置 `hive.metastore.client.factory.class` 时必填。多个值用逗号分隔可启用 HA 故障转移。 |
| compress_codec                        | string  | 否    | none           | 显式指定输出压缩格式，优先于表属性。支持的格式见下方说明；继承表属性需开启 `use_table_compression`。 |
| use_table_compression                 | boolean | 否    | false          | 未显式设置 codec 时继承已有 ORC/Parquet 表的压缩属性；其他格式及自动建表流程跳过继承。 |
| hdfs_site_path                        | string  | 否    | -              | `hdfs-site.xml` 的本地路径。新作业不建议使用——优先使用 `hive.hadoop.conf` 或 `hive.hadoop.conf-path`。 |
| hive_site_path                        | string  | 否    | -              | `hive-site.xml` 的本地路径。 |
| hive.hadoop.conf                      | Map     | 否    | -              | 内联的 Hadoop 配置属性。 |
| hive.hadoop.conf-path                 | string  | 否    | -              | 包含 `core-site.xml`、`hdfs-site.xml` 和 `hive-site.xml` 的目录。 |
| remote_user                           | string  | 否    | -              | 非 Kerberos 连接时使用的 Hadoop 远程用户名。 |
| krb5_path                             | string  | 否    | /etc/krb5.conf | Kerberos 认证使用的 `krb5.conf` 路径。 |
| kerberos_principal                    | string  | 否    | -              | Kerberos 认证的 principal。 |
| kerberos_keytab_path                  | string  | 否    | -              | 与 `kerberos_principal` 配套的 keytab 文件路径。 |
| abort_drop_partition_metadata         | boolean | 否    | false          | 为 true 时，任务中止会从 Hive Metastore 中删除分区元数据，但分区下的数据文件仍会被删除。 |
| parquet_avro_write_timestamp_as_int96 | boolean | 否    | false          | 从 timestamp 写入 Parquet `INT96`。仅对 parquet 输出有效。 |
| overwrite                             | boolean | 否    | false          | 提交前替换已有数据。等价于 `data_save_mode = "DROP_DATA"`。 |
| data_save_mode                        | enum    | 否    | APPEND_DATA    | 写入前如何处理已有数据。可选 `APPEND_DATA`（默认）、`DROP_DATA`、`CUSTOM_PROCESSING`、`ERROR_WHEN_DATA_EXISTS`。 |
| schema_save_mode                      | enum    | 否    | CREATE_SCHEMA_WHEN_NOT_EXIST | 写入前如何处理目标表 schema。可选 `RECREATE_SCHEMA`、`CREATE_SCHEMA_WHEN_NOT_EXIST`、`ERROR_WHEN_SCHEMA_NOT_EXIST`、`IGNORE`。 |
| save_mode_create_template             | string  | 否    | -              | 自动创建目标 Hive 表时使用的自定义 DDL 模板。变量：`${database}`、`${table}`、`${rowtype_fields}`、`${rowtype_partition_fields}`、`${table_location}`、`${current_timestamp}`。 |
| common-options                        |         | 否    | -              | Sink 插件通用参数，详见 [Sink 常用选项](../common-options/sink-common-options.md)。 |

### compress_codec [string]

显式指定输出压缩格式，默认 `none`。Parquet 支持的继承压缩格式见 `use_table_compression`。ORC 支持 `NONE`、`SNAPPY`、`ZLIB`、`LZ4`、`LZO` 和 `ZSTD`。配置后优先于表属性；继承表属性请参阅 `use_table_compression`。

### use_table_compression [boolean]

默认值：`false`。开启后，在 sink 初始化时从**已有 ORC 或 Parquet 表**继承压缩属性：ORC 使用 `orc.compress`，Parquet 使用 `parquet.compression`。不会修改表元数据。

优先级：显式 `compress_codec`（包括 `NONE`）> 开启继承后的对应格式表属性 > 原默认值 `NONE`。表属性去除首尾空白后按大小写不敏感匹配；属性缺失、为 null 或为空白时保留默认值。Parquet 支持继承 `NONE`、`UNCOMPRESSED`（映射为 `NONE`）、`SNAPPY`、`GZIP`、`LZO`、`LZ4`、`BROTLI` 和 `ZSTD`。Parquet 拒绝继承 `ZLIB`，因为其映射会静默写为不压缩。未知或不兼容的继承值在 sink 初始化时报错；显式 codec 沿用原有校验行为。运行环境的原生 codec 依赖及下游读取器必须支持所选格式。

其他文件格式会跳过继承，也不校验这两项表属性。初始化时表尚不存在并走自动建表流程时，也会跳过继承，包括 `save_mode_create_template` 中声明的压缩属性。这些情况不会仅因开启选项而失败；显式 codec 处理、正常配置校验和建表错误仍然适用。

ORC 行为保持不变：拒绝没有有效 ORC 映射的继承值。在 ORC ZSTD 仍映射为 NONE 的版本中，继承 ZSTD 会报错；使用前请确认 SeaTunnel 版本支持 ORC ZSTD。

对于通过 `STORED AS PARQUET TBLPROPERTIES ('parquet.compression'='SNAPPY')` 创建的已有表：

```hocon
sink {
  Hive {
    table_name = "default.existing_parquet_table"
    metastore_uri = "thrift://metastore:9083"
    use_table_compression = true
    # 可选：compress_codec = "NONE" 覆盖表属性。
  }
}
```

同一选项也适用于配置 `TBLPROPERTIES ('orc.compress'='SNAPPY')` 的已有 ORC 表。

### table_name [string]

目标 Hive 表名，例如：`db1.table1`。如果源是多模式，您可以使用 `${database_name}.${table_name}` 来生成表名，它将用源生成的 CatalogTable 的值替换 `${database_name}` 和 `${table_name}`。

### metastore_uri [string]

Hive 元存储 URI。支持通过逗号分隔配置多个 URI 用于高可用/故障切换（会自动去除空格）。SeaTunnel 会将该值写入 Hive 的 `hive.metastore.uris`，并在运行时优先使用 Hive 的 `RetryingMetaStoreClient` 实现重试/切换。注意：该能力仅做客户端连接端点切换，元数据一致性需要由 metastore 部署保证。

通过 `hive_site_path`、`hive.hadoop.conf-path` 或 `hive.hadoop.conf` 配置 `hive.metastore.client.factory.class` 时，可以省略此选项。如果 URI 和客户端工厂均未配置，SeaTunnel 不会回退到内嵌 metastore。

### AWS Glue Data Catalog

可以通过 Hive 标准的 metastore 客户端工厂使用 AWS Glue Data Catalog：

```hocon
sink {
  Hive {
    table_name = "default.seatunnel_parquet"
    hive.hadoop.conf = {
      "hive.metastore.client.factory.class" = "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory"
      # 跨 AWS 账号访问 Data Catalog 时可配置
      # "hive.metastore.glue.catalogid" = "123456789012"
    }
  }
}
```

所有创建或使用 Hive Sink 的 SeaTunnel 进程都必须能够从运行时 classpath 加载 AWS Glue Data Catalog 客户端和兼容的已修补 Hive 运行时。支持 Glue 的 Amazon EMR 发行版包含这些组件，但仍需确保 SeaTunnel 进程能够加载它们。其他部署需要安装相互兼容的 Hive 运行时和 AWS Glue Data Catalog 客户端。

认证使用 AWS SDK 默认凭据提供链。请使用运行环境支持的 IAM Role、Web Identity、容器凭据、实例配置文件、环境变量或共享配置，不要在 SeaTunnel 作业配置中填写访问密钥。

如果无法加载配置的工厂类或其兼容 Hive 类，Sink 初始化会直接失败，不会回退到本地 metastore。

### hdfs_site_path [string]

`hdfs-site.xml` 的路径，用于加载 Namenode 的高可用配置

### hive_site_path [string]

`hive-site.xml` 的路径

### hive.hadoop.conf [map]

Hadoop 配置中的属性（`core-site.xml`、`hdfs-site.xml`、`hive-site.xml`）

### hive.hadoop.conf-path [string]

指定加载 `core-site.xml`、`hdfs-site.xml`、`hive-site.xml` 文件的路径

### remote_user [string]

未使用 Kerberos 凭据连接 HDFS/Hive 存储时使用的 Hadoop 远端用户名。

### krb5_path [string]

`krb5.conf` 的路径，用于 Kerberos 认证

### kerberos_principal [string]

Kerberos 的主体

### kerberos_keytab_path [string]

Kerberos 的 keytab 文件路径

### abort_drop_partition_metadata [boolean]

在中止操作期间是否从 Hive Metastore 中删除分区元数据的标志。注意：这只影响元存储中的元数据，分区中的数据将始终被删除（同步过程中生成的数据）。

默认值为 `false`。

### parquet_avro_write_timestamp_as_int96 [boolean]

支持从时间戳写入 Parquet INT96，仅对 parquet 文件有效。

### overwrite [boolean]

是否以覆盖写入（Overwrite）方式写入 Hive。

- 批模式（BATCH）：在提交前删除目标路径中已有数据（非分区表删除表目录；分区表删除本次提交涉及的分区目录），再写入新数据。
- 流模式（STREAMING）：在启用 checkpoint 的流式运行时，commit 会在每个 checkpoint 完成后触发一次。为避免每个 checkpoint 都重复删除导致数据丢失，SeaTunnel 会对每个目标目录（表目录/分区目录）最多删除一次（空提交会跳过删除）。恢复（recovery）场景下为避免误删已提交数据，删除行为为 best-effort，可能会被跳过，因此不保证严格的“全量覆盖”语义。

在 Flink 1.20 中，批处理写入器可以并行运行，由单个全局提交器协调覆盖清理和文件发布。重放部分已提交的批次时，会保留已经发布到目标目录的文件，并继续完成剩余文件的移动。分区表和非分区表均采用此行为。

### data_save_mode [enum]

在写入数据前，选择如何处理目标端已有数据：

- APPEND_DATA（默认）：保留既有数据并追加写入
- DROP_DATA：与 overwrite=true 等价。在提交前删除目标路径中已有数据（非分区表删除表目录；分区表删除相关分区目录），再写入新数据
- CUSTOM_PROCESSING / ERROR_WHEN_DATA_EXISTS：如无特殊需求，不建议在 Hive sink 下使用

注意：overwrite=true 与 data_save_mode=DROP_DATA 行为等价，二者择一配置即可，勿同时设置。

批处理作业中，如果希望本次运行替换目标 Hive 表里的已有数据，可以使用 `overwrite = true` 或 `data_save_mode = "DROP_DATA"`。普通追加写入场景保持默认的 `data_save_mode = "APPEND_DATA"` 即可。

### schema_save_mode [枚举]

在开始同步任务之前，针对目标端已存在的表结构选择不同的处理方案。

**默认值**: `CREATE_SCHEMA_WHEN_NOT_EXIST`

选项值：
- `RECREATE_SCHEMA`: 表不存在时会创建，表存在时会删除并重建
- `CREATE_SCHEMA_WHEN_NOT_EXIST`: 表不存在时会创建，表存在时会跳过
- `ERROR_WHEN_SCHEMA_NOT_EXIST`: 表不存在时会报错
- `IGNORE`: 忽略对表的处理



### save_mode_create_template [字符串]

我们使用模板来自动创建 Hive 表，它将根据上游数据类型和模式类型创建相应的建表语句，默认模板可以根据情况进行修改。可用的模板变量：${database}, ${table}, ${rowtype_fields}, ${rowtype_partition_fields}, ${table_location}, ${current_timestamp}。

**默认值**: 当未指定时，建表通过 Hive metastore 客户端完成，生成 PARQUET 非分区托管表。等价的默认模板如下（metastore 路径写入的表属性为 `seatunnel.creation.mode = default_template`，因此下方模板保持相同取值；`${current_timestamp}` 会被替换为建表时的毫秒时间戳）：
```sql
CREATE TABLE IF NOT EXISTS `${database}`.`${table}` (
  ${rowtype_fields}
)
STORED AS PARQUET
LOCATION '${table_location}'
TBLPROPERTIES (
  'seatunnel.creation.mode' = 'default_template',
  'seatunnel.created.time' = '${current_timestamp}'
)
```

### 通用选项

Sink 插件的通用参数，请参阅 [Sink Common Options](../common-options/sink-common-options.md) 了解详细信息。

## 示例

```bash
  Hive {
    table_name = "default.seatunnel_orc"
    metastore_uri = "thrift://namenode001:9083"
  }
```

metastore_uri 故障切换示例（多 URI）：

```bash
  Hive {
    table_name = "default.seatunnel_orc"
    metastore_uri = "thrift://metastore-1:9083,thrift://metastore-2:9083"
  }
```

### 示例 1

我们有一个源表如下：

```bash
create table test_hive_source(
     test_tinyint                          TINYINT,
     test_smallint                       SMALLINT,
     test_int                                INT,
     test_bigint                           BIGINT,
     test_boolean                       BOOLEAN,
     test_float                             FLOAT,
     test_double                         DOUBLE,
     test_string                           STRING,
     test_binary                          BINARY,
     test_timestamp                  TIMESTAMP,
     test_decimal                       DECIMAL(8,2),
     test_char                             CHAR(64),
     test_varchar                        VARCHAR(64),
     test_date                             DATE,
     test_array                            ARRAY<INT>,
     test_map                              MAP<STRING, FLOAT>,
     test_struct                           STRUCT<street:STRING, city:STRING, state:STRING, zip:INT>
     )
PARTITIONED BY (test_par1 STRING, test_par2 STRING);
```

我们需要从源表读取数据并写入另一个表：

```bash
create table test_hive_sink_text_simple(
     test_tinyint                          TINYINT,
     test_smallint                       SMALLINT,
     test_int                                INT,
     test_bigint                           BIGINT,
     test_boolean                       BOOLEAN,
     test_float                             FLOAT,
     test_double                         DOUBLE,
     test_string                           STRING,
     test_binary                          BINARY,
     test_timestamp                  TIMESTAMP,
     test_decimal                       DECIMAL(8,2),
     test_char                             CHAR(64),
     test_varchar                        VARCHAR(64),
     test_date                             DATE
     )
PARTITIONED BY (test_par1 STRING, test_par2 STRING);
```

作业配置文件可以如下：

```
env {
  parallelism = 3
  job.name="test_hive_source_to_hive"
}

source {
  Hive {
    table_name = "test_hive.test_hive_source"
    metastore_uri = "thrift://ctyun7:9083"
  }
}

sink {
  # 选择 stdout 输出插件将数据输出到控制台

  Hive {
    table_name = "test_hive.test_hive_sink_text_simple"
    metastore_uri = "thrift://ctyun7:9083"
    hive.hadoop.conf = {
      bucket = "s3a://mybucket"
      fs.s3a.aws.credentials.provider="com.amazonaws.auth.InstanceProfileCredentialsProvider"
    }
  }
}
```

### 示例 2：Kerberos

```bash
sink {
  Hive {
    table_name = "default.test_hive_sink_on_hdfs_with_kerberos"
    metastore_uri = "thrift://metastore:9083"
    hive_site_path = "/tmp/hive-site.xml"
    kerberos_principal = "hive/metastore.seatunnel@EXAMPLE.COM"
    kerberos_keytab_path = "/tmp/hive.keytab"
    krb5_path = "/tmp/krb5.conf"
  }
}
```

描述：

- `hive_site_path`：`hive-site.xml` 文件的路径。
- `kerberos_principal`：Kerberos 认证的主体。
- `kerberos_keytab_path`：Kerberos 认证的 keytab 文件路径。
- `krb5_path`：用于 Kerberos 认证的 `krb5.conf` 文件路径。

运行案例：

```bash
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
      }
    ]
  }
}

sink {
  Hive {
    table_name = "default.test_hive_sink_on_hdfs_with_kerberos"
    metastore_uri = "thrift://metastore:9083"
    hive_site_path = "/tmp/hive-site.xml"
    kerberos_principal = "hive/metastore.seatunnel@EXAMPLE.COM"
    kerberos_keytab_path = "/tmp/hive.keytab"
    krb5_path = "/tmp/krb5.conf"
  }
}
```

## Hive on s3

### 步骤 1

为 EMR 的 Hive 创建 lib 目录。

```shell
mkdir -p ${SEATUNNEL_HOME}/plugins/Hive/lib
```

### 步骤 2

从 Maven 中心获取 jar 文件到 lib。

```shell
cd ${SEATUNNEL_HOME}/plugins/Hive/lib
wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/2.6.5/hadoop-aws-2.6.5.jar
wget https://repo1.maven.org/maven2/org/apache/hive/hive-exec/2.3.9/hive-exec-2.3.9.jar
```

### 步骤 3

从您的 EMR 环境中复制 jar 文件到 lib 目录。

```shell
cp /usr/share/aws/emr/emrfs/lib/emrfs-hadoop-assembly-2.60.0.jar ${SEATUNNEL_HOME}/plugins/Hive/lib
cp /usr/share/aws/emr/hadoop-state-pusher/lib/hadoop-common-3.3.6-amzn-1.jar ${SEATUNNEL_HOME}/plugins/Hive/lib
cp /usr/share/aws/emr/hadoop-state-pusher/lib/javax.inject-1.jar ${SEATUNNEL_HOME}/plugins/Hive/lib
cp /usr/share/aws/emr/hadoop-state-pusher/lib/aopalliance-1.0.jar ${SEATUNNEL_HOME}/plugins/Hive/lib
```

### 步骤 4

运行案例。

```shell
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
      }
    ]
  }
}

sink {
  Hive {
    table_name = "test_hive.test_hive_sink_on_s3"
    metastore_uri = "thrift://ip-192-168-0-202.cn-north-1.compute.internal:9083"
    hive.hadoop.conf-path = "/home/ec2-user/hadoop-conf"
    hive.hadoop.conf = {
       bucket="s3://ws-package"
       fs.s3a.aws.credentials.provider="com.amazonaws.auth.InstanceProfileCredentialsProvider"
    }
  }
}
```

## Hive on oss

### 步骤 1

为 EMR 的 Hive 创建 lib 目录。

```shell
mkdir -p ${SEATUNNEL_HOME}/plugins/Hive/lib
```

### 步骤 2

从 Maven 中心获取 jar 文件到 lib。

```shell
cd ${SEATUNNEL_HOME}/plugins/Hive/lib
wget https://repo1.maven.org/maven2/org/apache/hive/hive-exec/2.3.9/hive-exec-2.3.9.jar
```

### 步骤 3

从您的 EMR 环境中复制 jar 文件到 lib 目录并删除冲突的 jar。

```shell
cp -r /opt/apps/JINDOSDK/jindosdk-current/lib/jindo-*.jar ${SEATUNNEL_HOME}/plugins/Hive/lib
rm -f ${SEATUNNEL_HOME}/lib/hadoop-aliyun-*.jar
```

### 步骤 4

运行案例。

```shell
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
      }
    ]
  }
}

sink {
  Hive {
    table_name = "test_hive.test_hive_sink_on_oss"
    metastore_uri = "thrift://master-1-1.c-1009b01725b501f2.cn-wulanchabu.emr.aliyuncs.com:9083"
    hive.hadoop.conf-path = "/tmp/hadoop"
    hive.hadoop.conf = {
        bucket="oss://emr-osshdfs.cn-wulanchabu.oss-dls.aliyuncs.com"
    }
  }
}
```

### 示例 3

我们有多个源表如下：

```bash
create table test_1(
)
PARTITIONED BY (xx);

create table test_2(
)
PARTITIONED BY (xx);
...
```

我们需要从这些源表读取数据并写入其他表：

作业配置文件可以如下：

```
env {
  # 您可以在此处设置 Flink 配置
  parallelism = 3
  job.name="test_hive_source_to_hive"
}

source {
  Hive {
    tables_configs = [
      {
        table_name = "test_hive.test_1"
        metastore_uri = "thrift://ctyun6:9083"
      },
      {
        table_name = "test_hive.test_2"
        metastore_uri = "thrift://ctyun7:9083"
      }
    ]
  }
}

sink {
  # 选择 stdout 输出插件将数据输出到控制台
  Hive {
    table_name = "${database_name}.${table_name}"
    metastore_uri = "thrift://ctyun7:9083"
  }
}
```

## 自动建表示例

### 示例 1：基础自动建表

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    schema = {
      fields {
        id = bigint
        name = string
        department = string
        salary = decimal(10,2)
        hire_date = date
      }
    }
    rows = [
      {
        kind = INSERT
        fields = [1, "张三", "工程部", 75000.50, "2022-01-15"]
      }
    ]
  }
}

sink {
  Hive {
    table_name = "warehouse.employees"
    metastore_uri = "thrift://metastore:9083"
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    save_mode_create_template = """
      CREATE TABLE IF NOT EXISTS `${database}`.`${table}` (
        ${rowtype_fields}
      )
      PARTITIONED BY (
        department string COMMENT '部门分区'
      )
      STORED AS PARQUET
      LOCATION '${table_location}'
    """
  }
}
```
## 常见问题

### Hive Sink 支持哪些文件格式？

Hive Sink 支持 `TEXT`、`PARQUET` 和 `ORC` 三种存储格式的表。文件格式会根据 Hive 表的 `STORED AS` 子句自动识别（自动建表时则根据 `save_mode_create_template` 中的 `STORED AS` 识别），连接器没有用于覆盖文件格式的选项。其他存储格式的表会被拒绝，并报错 `Hive connector only support [text parquet orc] table now`。

### Hive Sink 是否支持分区表？

支持。分区字段从 Hive Metastore 中的表定义读取（自动建表时则从 `save_mode_create_template` 的 `PARTITIONED BY` 子句中解析），SeaTunnel 会自动将数据写入正确的分区目录。Hive Sink 没有 `partition_by` 选项，分区键始终来自表定义：

```hocon
sink {
  Hive {
    table_name = "mydb.sales"
    metastore_uri = "thrift://hive-metastore:9083"
  }
}
```

### 如何连接已启用 Kerberos 的 Hadoop 集群？

在连接器配置中提供 Kerberos keytab 和 principal：

```hocon
sink {
  Hive {
    table_name = "mydb.events"
    metastore_uri = "thrift://hive-metastore:9083"
    kerberos_principal = "hive/host@REALM.COM"
    kerberos_keytab_path = "/etc/security/keytabs/hive.keytab"
    krb5_path = "/etc/krb5.conf"
  }
}
```

### 为什么 Hive 表中产生了大量小文件？

当任务并行度较高或批次较小时会产生大量小文件。减少小文件的方法：

- 降低 `env` 块中的 `parallelism`。
- 增大 `batch_size`，使每个 task 写入更大的文件。
- 定期运行 `ALTER TABLE ... CONCATENATE` 或使用 Spark merge 任务合并小文件。

### Hive Sink 是否支持 Schema 演变？

Hive Sink 从 Hive Metastore 读取当前表 schema。若上游新增了列，需先手动执行 `ALTER TABLE` 更新 Hive 表结构，SeaTunnel 不会自动修改 Hive schema。

## 变更日志

<ChangeLog />
