import ChangeLog from '../changelog/connector-iceberg.md';

# Apache Iceberg

> Apache Iceberg sink连接器

## Iceberg 版本支持

- 1.10.2，支持写入表格式版本（format version）1、2 和 3 的表

## 引擎支持

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

Apache Iceberg 目标连接器支持 CDC 写入、自动建表、表结构变更以及多表写入。

## 主要特性

- [x] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)

## 支持的数据源信息

| 数据源     | 依赖项       | Maven依赖                                                             |
|---------|-----------|---------------------------------------------------------------------|
| Iceberg | hive-exec | [下载](https://mvnrepository.com/artifact/org.apache.hive/hive-exec)  |
| Iceberg | libfb303  | [下载](https://mvnrepository.com/artifact/org.apache.thrift/libfb303) |

## 数据库依赖

> 为了确保与不同版本的 Hadoop 和 Hive 兼容，项目 pom 文件中的 hive-exec 依赖范围被设置为 provided。因此，如果您使用 Flink 引擎，可能需要将以下 Jar 包添加到 <FLINK_HOME>/lib 目录中；如果您使用的是 Spark 引擎并且已经集成了 Hadoop，则无需添加以下 Jar 包。

```
hive-exec-xxx.jar
libfb303-xxx.jar
```

> 某些版本的 hive-exec 包中不包含 libfb303-xxx.jar，因此您还需要手动导入该 Jar 包。

## 数据类型映射

| SeaTunnel 数据类型 | Iceberg 数据类型     |
|----------------|------------------|
| BOOLEAN        | BOOLEAN          |
| TINYINT        | INTEGER          |
| SMALLINT       | INTEGER          |
| INT            | INTEGER          |
| BIGINT         | LONG             |
| FLOAT          | FLOAT            |
| DOUBLE         | DOUBLE           |
| DATE           | DATE             |
| TIME           | TIME             |
| TIMESTAMP      | TIMESTAMP        |
| TIMESTAMP_TZ   | TIMESTAMPTZ      |
| STRING         | STRING           |
| BYTES          | FIXED<br/>BINARY |
| DECIMAL        | DECIMAL          |
| ROW            | STRUCT           |
| ARRAY          | LIST             |
| MAP            | MAP              |

当 Sink 以 `format-version = 3` 创建表时，纳秒精度（列精度 scale 为 9，例如 Iceberg Source 读取的 `timestamp_ns` 列）的 `TIMESTAMP` 和 `TIMESTAMP_TZ` 列会被创建为 `TIMESTAMP_NS` 和 `TIMESTAMPTZ_NS`。这两种类型只能表示 1677 年到 2262 年之间的值，超出范围的值会导致写入失败。其他精度、嵌套字段、通过 schema evolution 新增的列以及格式版本 1 和 2 的表仍使用微秒精度的时间戳。在 Spark 引擎上，行数据中的 `TIMESTAMP` 为微秒精度、`TIMESTAMP_TZ` 为毫秒精度，多余的精度在到达 Sink 之前就已被截断。

写入已存在的格式版本 3 表时，同样支持 `TIMESTAMP_NS` 和 `TIMESTAMPTZ_NS` 列。`UNKNOWN` 列只接受 null 值。暂不支持 `VARIANT` 列：写入的数据中不能包含该列，且仅适用于 Parquet 数据文件。暂不支持写入包含 `GEOMETRY` 或 `GEOGRAPHY` 列的表。

## Sink 选项

| 名称                                     | 类型      | 是否必须 | 默认                           | 描述                                                                                                                                                                                                                |
|----------------------------------------|---------|------|------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| catalog_name                           | string  | 否   | default                      | 用户指定的目录名称，默认为`default`                                                                                                                                                                                            |
| namespace                              | string  | 否   | default                      | backend catalog（元数据存储的后端目录）中 Iceberg 数据库的名称，默认为 `default`                                                                                                                                                         |
| table                                  | string  | 否   | -                            | backend catalog（元数据存储的后端目录）中 Iceberg 表的名称。不配置时使用上游表的表名                                                                                                                                                                         |
| iceberg.catalog.config                 | map     | 是   | -                            | 用于指定初始化 Iceberg Catalog 的属性，这些属性可以参考此文件：[CatalogProperties.java](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/CatalogProperties.java)                                                                 |
| hadoop.config                          | map     | 否   | -                            | 传递给 Hadoop 配置的属性                                                                                                                                                                                                  |
| iceberg.hadoop-conf-path               | string  | 否   | -                            | 指定`core-site.xml`、`hdfs-site.xml`、`hive-site.xml` 文件的加载路径                                                                                                                                                         |
| case_sensitive                         | boolean | 否   | false                        | 列名匹配时是否区分大小写                                                                                                                                                                                                      |
| iceberg.table.write-props              | map     | 否   | -                            | 传递给 Iceberg 写入器初始化的属性，这些属性具有最高优先级，例如 `write.format.default`、`write.target-file-size-bytes` 等设置。具体参数可以参考：[TableProperties.java](https://github.com/apache/iceberg/blob/main/core/src/main/java/org/apache/iceberg/TableProperties.java)。 |
| iceberg.table.auto-create-props        | map     | 否   | -                            | Iceberg 自动建表时指定的配置                                                                                                                                                                                                |
| iceberg.table.schema-evolution-enabled | boolean | 否   | false                        | 设置为 true 时，Iceberg 表可以在同步过程中支持 schema 变更                                                                                                                                                                          |
| iceberg.table.primary-keys             | string  | 否   | -                            | 用于标识表中一行数据的主键列列表，默认情况下以逗号分隔                                                                                                                                                                                       |
| iceberg.table.partition-keys           | string  | 否   | -                            | 创建表时使用的分区字段列表，默认情况下以逗号分隔。多表场景可使用占位符 `${partition_keys}`                                                                                                                                                 |
| iceberg.table.upsert-mode-enabled      | boolean | 否   | false                        | 设置为 `true` 以启用 upsert 模式，默认值为 `false`                                                                                                                                                                             |
| iceberg.table.overwrite-mode-enabled   | boolean | 否   | false                        | 用批处理任务的输入数据原子替换目标表或分支的数据 |
| schema_save_mode                       | Enum    | 否   | CREATE_SCHEMA_WHEN_NOT_EXIST | schema 变更方式, 请参考下面的 `schema_save_mode`                                                                                                                                                                            |
| data_save_mode                         | Enum    | 否   | APPEND_DATA                  | 数据写入方式, 请参考下面的 `data_save_mode`                                                                                                                                                                                   |
| custom_sql                             | string  | 当 `data_save_mode` 为 `CUSTOM_PROCESSING` 时是 | -                            | `CUSTOM_PROCESSING` 数据写入方式使用的自定义 `delete` SQL，例如 `delete from ... where ...`。                                                                                                                                       |
| iceberg.table.commit-branch            | string  | 否   | -                            | 提交的默认分支                                                                                                                                                                                                           |
| multi_table_sink_replica               | int     | 否   | 1                            | 多表写入模式下每张表对应的 Sink 写入并发数。一个作业写入多张 Iceberg 表，并且每张表都需要多个写入器时使用。                                                                                                                                                                                                           |
| flush_row_size                         | long    | 否       | -                            | Sink 写入器处理这么多行后就轮换，不再一直保持到下一次 checkpoint，用来限制大批量 upsert 和 CDC 写入时的内存。必须大于 0。请参考下面的 `flush_row_size`。                                                                                                                                                       |
| krb5_path                              | string  | 否       | /etc/krb5.conf              | `krb5.conf` 文件的路径，用于 Kerberos 认证。                                                                                                                                                                                                                                                                |
| kerberos_principal                     | string  | 否       | -                            | Kerberos 认证的 principal。                                                                                                                                                                                                                                                                               |
| kerberos_keytab_path                   | string  | 否       | -                            | Kerberos 认证的 keytab 文件路径。                                                                                                                                                                                                                                                                         |

## Sink 选项说明

### iceberg.table.auto-create-props [map]

Sink 自动建表时使用的表属性。通过 `format-version` 选择 Iceberg 表格式版本，支持 `1`、`2` 和 `3`；未设置时 Iceberg 创建格式版本 2 的表。其他取值会在建表前使作业失败。该属性只作用于 Sink 新建的表：已存在的表保持原有格式版本，如需升级请使用 Iceberg 引擎执行，例如在 Spark 中执行 `ALTER TABLE ... SET TBLPROPERTIES ('format-version' = '3')`。

```hocon
iceberg.table.auto-create-props = {
  "format-version" = "3"
}
```

格式版本 3 的表支持追加、Upsert 和 CDC 写入。Sink 使用 equality delete 删除已提交的行，并使用 Puffin deletion vector 删除当前任务写入器新数据文件中已失效的行，例如同一个主键在检查点之前被多次更新。Sink 不会扫描已有数据文件来定位删除行，也不会重写这些文件已有的 deletion vector。数据文件支持 Parquet、ORC 和 Avro；deletion vector 始终使用 Puffin。格式版本 2 保持原有的 equality delete 和 position delete 写入方式，且仍然是新建表的默认版本。

### Upsert、CDC 写入与检查点重放

对于分区表的 Upsert，请按照 Iceberg equality delete 的要求，将所有分区源列包含在主键中。同一个主键的更新应按源顺序交给同一个 Sink 写入器。跨分区更新需要显式删除旧主键和旧分区中的行，并插入新行；与格式版本 2 一样，Upsert 模式会忽略 `UPDATE_BEFORE`。流式作业应启用检查点。

当检查点内的 Schema 变更或 `flush_row_size` 触发写入器轮换时，后续 equality delete 需要让此前写入器生成的数据位于更早的快照中。对于格式版本 2 和 3，Sink 按顺序发布这些提交组，并在各组的快照中记录该组负载的指纹。若在组间失败，外部读取方可以看到检查点已发布的前缀；普通提交或恢复重放会跳过已发布的结果并完成剩余提交组。此类检查点不具有跨组原子性。单个写入器生成的结果，以及不依赖上述删除顺序的仅追加结果，仍只使用一个快照。组编号仅用于诊断，不能证明复用的检查点 ID 对应的负载已发布。

普通提交和恢复提交都会检查检查点重放。Sink 在发布数据和删除文件的同一个 Iceberg 快照中记录不可变写入结果的版本化指纹。检查点 ID 仅用于诊断：不同作业复用同一个编号时，不会丢弃新文件。检查仅使用配置分支的快照历史。对于没有指纹的旧快照，必须确认全部文件已发布；部分匹配会失败，而不是静默丢失或重复数据。读取 manifest 失败也会向上传播。

未匹配指纹的提交（包括新作业的首次提交）会检查具有相同正检查点 ID 的旧快照，并可能读取历史 manifest。同一次有序提交中的各组可复用这些文件标识，但每组都会重新检查当前分支的祖先快照。对于没有正检查点 ID 且指纹未匹配的负载，如果快照祖先存在缺口，还需要扫描当前存活文件的 manifest；包括新批处理负载在内，这项兼容检查的开销可能随表的文件数增长。指纹已匹配的重放和新的正 ID 检查点提交不需要这项存活文件扫描。

对于仍可能恢复的检查点，必须保留其所需的快照祖先、manifest 和待提交的数据及删除文件。快照过期、分支回滚或孤立文件清理不能删除这些恢复证据；相关历史已经过期后的重放不在保证范围内。与引擎的单一聚合提交器一致，同一个检查点负载只能由一个活动尝试发布；不同文件的独立作业可以并发写入，但同一负载的重叠尝试需要引擎进行 fencing。v3 delta 写入器在可处理的失败或取消时清理尚未交给提交阶段的自有文件。成功 prepare 返回的文件保留给提交或恢复。无需修改检查点序列化或配置。

快照属性 `seatunnel.checkpoint-id`、`seatunnel.commit-group` 和 `seatunnel.commit-group-count` 用于检查点和分组诊断。`seatunnel.commit-ids` 存储发布指纹；每个非空写入结果约增加 65 个字符。

### iceberg.table.upsert-mode-enabled [boolean]

当该选项为 `true` 时，必须显式配置 `iceberg.table.primary-keys`。Sink 不会再自动继承 Source 表的主键。

### iceberg.table.partition-keys [string]

使用英文逗号分隔多个分区字段，例如 `dt,region`，也可以使用 Iceberg transform，例如 `days(ts)`。多表写入场景可以使用 `${partition_keys}` 占位符，从上游表元信息中取分区字段。

### iceberg.table.overwrite-mode-enabled [boolean]

设置为 `true` 时，在一个 Iceberg 快照中替换目标表或分支的全部数据。输入为空时，保留现有数据，且不会创建数据快照。

此模式要求使用 `job.mode = BATCH` 并关闭周期性检查点，输入只能包含 `INSERT` 行。请保持 `data_save_mode = APPEND_DATA` 和 `iceberg.table.upsert-mode-enabled = false`。请选择其他 schema 保存模式，因为 `RECREATE_SCHEMA` 会在写入前删除已有表。

任务运行期间，目标表或分支必须由该任务独占使用：替换操作会以提交时看到的分支快照为基准进行校验，若其他写入者在替换发布前向同一分支追加了数据或删除了数据，任务将以并发提交冲突失败。冲突方的数据会被保留，请在其他写入者停止后重新运行任务。

### iceberg.table.commit-branch [string]

将提交写入指定的 Iceberg 分支。不配置时写入表的默认分支。

### flush_row_size [long]

默认情况下，Sink 写入器会把当前的 task writer 一直保持到下一次 checkpoint。表有主键时（配置了 `iceberg.table.primary-keys`、开启 upsert 模式或上游是 CDC 源），task writer 会记住写过的每个主键，以便同一行后续的变更可以写成 position delete 或 deletion vector，这些主键要等 task writer 完成时才释放。因此 checkpoint 间隔很长的大批量导入，或者只在结束时做 checkpoint 的批作业，可能会内存溢出。

设置 `flush_row_size` 后，task writer 每处理这么多行就完成一次并新建一个。这样会提前关闭当前文件并释放记住的主键，单个 task writer 处理的行数有上限。已完成各代生成的文件仍会在 checkpoint 前累积。不设置时仍在 checkpoint 或 schema 变更时轮换。

写入器轮换可能让一个 checkpoint 按顺序提交为多个快照，详见上文“Upsert、CDC 写入与检查点重放”。Zeta 通过 Sink 的恢复路径提交。Flink 1.20 将恢复的 committable 交给普通提交路径，该路径执行相同的发布检查。Flink 1.13 和 1.15 会丢弃恢复的全局 committable，无法补交已部分发布的 checkpoint。需要恢复拆分快照的作业应使用能够转交恢复 committable 的引擎版本。各组依次提交，`flush_row_size` 过小会延长 checkpoint 时间。

取值越小内存占用越低，但文件更多更小。分区表轮换时会完成所有已打开分区的文件，而不只是当前分区。带有 equality delete 的后续写入代可能产生新快照，实际数量取决于操作类型和轮换次数。因此取值过小会让表元数据膨胀、查询规划变慢；请取较大的值，例如几十万到几百万行，并只清理不再用于检查点恢复的快照。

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

在 Sink 开始写入之前，控制如何处理目标表的结构。
- `RECREATE_SCHEMA` ：如果目标表存在，则先删除该表然后重新创建；如果不存在则直接创建。
- `CREATE_SCHEMA_WHEN_NOT_EXIST` ：如果目标表不存在则创建它；如果已存在则跳过创建。
- `ERROR_WHEN_SCHEMA_NOT_EXIST` ：如果目标表不存在，则抛出异常并报错。
- `IGNORE` ：忽略目标表结构的处理，不执行任何与结构相关的检查或 DDL 动作。

### data_save_mode [Enum]

在 Sink 开始写入之前，控制如何处理目标表中的已有数据。
- `DROP_DATA` ：删除目标表中的已有数据。
- `APPEND_DATA` ：保留目标表中的已有数据，并将新数据追加写入。
- `CUSTOM_PROCESSING` ：执行用户自定义的处理。此选项需要配合 `custom_sql` 参数。
- `ERROR_WHEN_DATA_EXISTS` ：如果目标表已包含数据，则抛出异常并报错。

### custom_sql [string]

当 `data_save_mode = CUSTOM_PROCESSING` 时，配置在 Sink 写入前删除目标数据的 `delete` SQL。该模式下必须配置此选项。

对于 Iceberg `timestamptz` 列，比较以及 `IN`/`NOT IN` 条件支持带偏移量的时间戳字面量，例如 `event_time >= '2026-09-12 10:00:00.123456+05:30'`。偏移量会转换为对应的 UTC 时间点，精度为微秒。不带偏移量的字面量保持现有的 UTC 解释方式。不带时区的 Iceberg `timestamp` 列仍要求使用不带偏移量的字面量。

现有的文件级删除限制仍然适用：如果数据文件中只有部分行匹配条件，Iceberg 会拒绝删除。

### krb5_path [string]

`krb5.conf` 文件的路径，用于 Kerberos 认证。

### kerberos_principal [string]

Kerberos 认证的 principal。

### kerberos_keytab_path [string]

Kerberos 认证的 keytab 文件路径。

## 任务示例

### 简单示例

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
    catalog_name="seatunnel_test"
    iceberg.catalog.config={
      type = "hive"
      uri = "thrift://localhost:9083"
      warehouse = "hdfs://your_cluster//tmp/seatunnel/iceberg/"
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

> Hive metastore 兼容性：Hive catalog 支持的 Hive 版本为 2.3.9 和 3.1.2。暂不支持独立的 Hive Metastore 4.x。针对独立 HMS 4.2.1 实测，表级别的 thrift 调用会报错 `TApplicationException: Invalid method name: 'get_table'`（Iceberg 会将其包装为 `Failed to get table info from metastore <db>.<table>`），根因是 `get_table` 方法已从 HMS 4 的 Thrift IDL 中移除，而连接器依赖的 Iceberg HiveCatalog 仍在使用 Hive 2.3.x 客户端协议。该问题在 [apache/iceberg#12878](https://github.com/apache/iceberg/issues/12878) 中跟踪，待 Iceberg 发布支持 HMS 4 的 metastore 客户端后，连接器将跟进支持。部分 HMS 发行版把移除的方法打回了 thrift 接口，这类环境可能可以正常工作，但不属于本文档覆盖的支持范围。

### Hadoop catalog

```hocon
sink {
  Iceberg {
    catalog_name="seatunnel_test"
    iceberg.catalog.config={
      type = "hadoop"
      warehouse = "hdfs://your_cluster/tmp/seatunnel/iceberg/"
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

### 提交到 Iceberg 分支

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

Amazon S3 表类数据存储服务提供针对分析工作负载进行优化的 S3 存储，其功能旨在持续提高查询性能并降低表的存储成本。S3 表类数据存储服务专为存储表数据而设计，例如每日购买交易、流传感器数据或广告展示次数。表数据以列和行表示数据，就像在数据库表中一样。

您可以将 Iceberg REST 客户端连接到 Amazon S3 表类数据存储服务 Iceberg REST 端点，然后进行 REST API 调用来创建、更新或查询 S3 表存储桶中的表。该端点实现了 Apache Iceberg REST Catalog Open API specification 中指定的一组标准化 Iceberg REST API。该端点的工作原理是将 Iceberg REST API 操作转换为相应的 S3 表类数据存储服务操作。

S3 表类数据存储服务中的数据存储在新的存储桶类型中：表存储桶，它将表存储为子资源。表存储桶支持以 Apache Iceberg 格式存储表。使用标准 SQL 语句，您可以通过支持 Iceberg 的查询引擎来查询表，例如 Amazon Athena、Amazon Redshift 和 Apache Spark。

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

### Kerberos 认证

以下示例演示了在使用 Hadoop Catalog 和 HDFS 时如何配置 Iceberg Sink 的 Kerberos 认证：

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

说明：

- `krb5_path`：用于 Kerberos 认证的 `krb5.conf` 文件路径。
- `kerberos_principal`：Kerberos 认证的 principal，格式为 `primary/instance@REALM`。
- `kerberos_keytab_path`：Kerberos 认证的 keytab 文件路径。

### Multiple table（多表写入）

#### 示例1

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

#### 示例2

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

### 使用自定义端点和静态凭据的 Glue 兼容 Catalog

下面的凭据提供器为 Glue 提供凭据，也是 S3 未显式配置凭据时的默认回退。
如需为 S3 使用不同的凭据，请显式配置 `s3.access-key-id` 和 `s3.secret-access-key`
（使用临时会话凭据时可额外配置 `s3.session-token`）；这些显式配置的 S3 凭据优先于该凭据提供器。
生产凭据应通过[配置加密](../../introduction/configuration/config-encryption-decryption.md)保护，
并限制对作业配置的访问；以下值均为占位符。

```hocon
sink {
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
    table = "iceberg_sink_table"
  }
}
```

## 变更日志

<ChangeLog />
