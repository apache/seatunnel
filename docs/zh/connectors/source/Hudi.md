import ChangeLog from '../changelog/connector-hudi.md';

# Hudi

> Hudi 源连接器

## 引擎支持

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

Hudi 源连接器读取 `COPY_ON_WRITE` 类型的 Apache Hudi 表的最新快照，表可以存放在 HDFS、本地文件系统或兼容 S3
的文件系统上。

最新的已完成提交只在创建作业时确定一次。即使其他作业同时写入该表，所有 reader 读取的都是该提交对应的表数据。
读取完每个文件组的基础文件后，作业结束。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义分片](../../introduction/concepts/connector-v2-features.md)

## 支持的表

连接器使用 Hudi 0.15.0，可读取表版本不高于 6 的表，即由 Hudi 0.x 写入的表。如果表符合以下任一情况，创建作业时会报错：

- 类型为 `MERGE_ON_READ`；
- 基础文件格式不是 Parquet；
- 是通过 bootstrap 创建的表；
- 数据文件中不保存分区列（`hoodie.datasource.write.drop.partition.columns`）；
- 使用 schema-on-read 演进（`hoodie.schema.on.read.enable`）。

不支持增量查询、CDC 查询和时间旅行查询。

如果文件写入之后表新增了列，或列类型被放宽（例如从 `int` 改为 `long`），这些文件会按表的最新 schema 读取，
其中新增的列为 null。

## 检查点与恢复

检查点会等待当前基础文件读取完毕，因此 `checkpoint.timeout` 必须大于读取表中最大基础文件所需的时间。

从 savepoint 恢复的作业会继续读取原来的提交，即使表中已有更新的提交。在作业结束之前，Hudi cleaner 必须保留该提交。
如果作业创建之后表的 schema 发生了变化，恢复的作业会在继续读取数据之前报错。此时请不使用 savepoint 重新提交作业，以读取最新的提交。

## 数据类型映射

| Hudi 表 schema 中的 Avro 类型                         | SeaTunnel 数据类型 |
|-------------------------------------------------------|--------------------|
| boolean                                               | BOOLEAN            |
| int                                                   | INT                |
| long                                                  | BIGINT             |
| float                                                 | FLOAT              |
| double                                                | DOUBLE             |
| string、enum                                          | STRING             |
| bytes、fixed                                          | BYTES              |
| decimal                                               | DECIMAL            |
| date                                                  | DATE               |
| time-millis                                           | TIME               |
| timestamp-millis、timestamp-micros                    | TIMESTAMP（UTC）   |
| local-timestamp-millis、local-timestamp-micros        | TIMESTAMP          |
| 元素为 boolean、int、long、float、double 或 string 的 array | ARRAY         |
| map                                                   | MAP                |
| record                                                | ROW                |

输出中不包含 `_hoodie_record_key` 等 Hudi 元数据列。

## 选项

| 名称                 | 类型   | 是否必填 | 默认值   | 描述                                                         |
|----------------------|--------|----------|----------|--------------------------------------------------------------|
| table_path           | string | 是       | -        | Hudi 表的根路径，即包含 `.hoodie` 的目录。                   |
| query_type           | enum   | 否       | SNAPSHOT | 查询类型，仅支持 `SNAPSHOT`。                                |
| conf_files_path      | string | 否       | -        | HDFS 客户端配置文件的本地路径，多个路径用分号分隔。          |
| kerberos_principal   | string | 否       | -        | Kerberos 身份，须与 `kerberos_keytab_path` 一起设置。        |
| kerberos_keytab_path | string | 否       | -        | 创建作业的进程和每个 worker 都能读取的本地 keytab 路径。     |
| krb5_path            | string | 否       | -        | 可选的本地 Kerberos 配置文件，会修改 JVM 全局配置。          |
| common-options       | config | 否       | -        | [源插件通用参数](../common-options/source-common-options.md)。 |

### table_path [string]

单张表的根路径，例如 `hdfs://nameservice/data/hudi/default/orders`。对于由 [Hudi Sink](../sink/Hudi.md) 写入的表，
该路径为 `<table_dfs_path>/<database>/<table_name>`。

### query_type [enum]

`SNAPSHOT` 读取整张表最新的已提交状态。其他取值都会被拒绝。

### conf_files_path [string]

用于初始化 HDFS 客户端的配置文件的本地路径，例如 `/home/test/hdfs-site.xml;/home/test/core-site.xml`。
创建作业的进程和每个 worker 都必须能读取这些文件。

### Kerberos 认证

`kerberos_principal`、`kerberos_keytab_path` 和 `krb5_path` 的用法与
[Hudi Sink](../sink/Hudi.md#kerberos-认证) 相同。

### 通用选项

源插件的通用参数，详情请参考[源通用选项](../common-options/source-common-options.md)。

## Hudi 清理

长时间运行的作业读取的是创建作业时最新提交对应的文件。如果 Hudi 清理服务在此期间删除了这些文件，作业会失败，
而不会返回不完整的数据。此时请重新提交作业，或让写入端保留更多提交（`hoodie.cleaner.commits.retained`）。
Hudi Sink 没有提供该配置项，使用 Hudi 的默认值，即保留 10 个提交。

## 示例

### 读取表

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

### S3 存储

与 [Hudi Sink](../sink/Hudi.md#s3-存储) 相同，classpath 中需要有 `hadoop-aws` 和对应版本的 AWS SDK bundle，
并通过 `conf_files_path` 提供文件系统配置。

```hocon
source {
  Hudi {
    table_path = "s3a://bucket/hudi/default/orders"
    conf_files_path = "/etc/hadoop/core-site.xml"
  }
}
```

## 变更日志

<ChangeLog />
