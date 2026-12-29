import ChangeLog from '../changelog/connector-hudi.md';

# Hudi

> Hudi 接收器连接器

## 描述

Hudi Sink 连接器把 SeaTunnel 的行写入到 Apache Hudi 表中，表可以放在 HDFS 或兼容 S3 的文件系统上。
它既支持单表作业，也支持多表作业，并提供 CDC 变更日志持久化、可配置的 commit 清理策略以及
可插拔的索引。

当需要把 SeaTunnel 的 CDC 输入（例如 MySQL-CDC、PostgreSQL-CDC）或批处理源落到 copy-on-write 或
merge-on-read 的 Hudi 表时，可以使用该连接器。它会写入 Hudi 数据文件以及 `.hoodie` 元数据，并允许通过
`op_type` 在 `INSERT`、`UPSERT`、`BULK_INSERT` 三种写入模式之间选择。

## 主要特性

- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [变更数据捕获](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [x] [定时刷新](../../introduction/concepts/connector-v2-features.md)

:::tip 精确一次语义

精确一次是可选能力，设置 `semantics = EXACTLY_ONCE` 并开启 checkpoint 后生效。默认的 `AT_LEAST_ONCE`
语义下，作业重试可能重复提交失败尝试的记录，详见[精确一次语义](#精确一次语义)。

:::

:::caution Hive Metastore 同步

SeaTunnel Hudi sink 会写入 Hudi 数据文件和 `.hoodie` 元数据，但不会在 Hive Metastore 中注册表或将表同步到 Hive Metastore。`hoodie.datasource.hive_sync.*` 配置不是受支持的 sink 选项，也不会传递给 Hudi 写入客户端。需要注册到 Hive Metastore 时，请单独运行 Apache Hudi `HiveSyncTool` 或其他表注册流程。

:::

## 选项

基础配置:

| 名称                       | 类型   | 是否必填 | 默认值                       | 描述                                                                            |
|----------------------------|--------|----------|------------------------------|---------------------------------------------------------------------------------|
| table_dfs_path             | string | 是        | -                            | Hudi 表数据和元数据的根路径。 |
| conf_files_path            | string | 否        | -                            | HDFS 客户端配置文件的本地路径，多个路径用分号分隔。 |
| kerberos_principal         | string | 否        | -                            | Kerberos 身份，须与 kerberos_keytab_path 一起设置。 |
| kerberos_keytab_path       | string | 否        | -                            | catalog 和各 writer 进程可读取的本地 keytab 路径。 |
| krb5_path                  | string | 否        | -                            | 可选的本地 Kerberos 配置文件，会修改 JVM 全局配置。 |
| table_list                 | Array  | 否        | -                            | 多表作业中每张表的配置。 |
| schema_save_mode           | enum   | 否        | CREATE_SCHEMA_WHEN_NOT_EXIST | 作业启动前如何处理目标 schema。 |
| data_save_mode             | enum   | 否        | APPEND_DATA                  | 作业启动前如何处理已存在的表数据。 |
| multi_table_sink_replica   | int    | 否        | 1                            | 多表写入模式下每张表写入器的副本数。 |
| semantics                  | enum   | 否        | AT_LEAST_ONCE                | 写入语义，`AT_LEAST_ONCE` 或 `EXACTLY_ONCE`，详见[精确一次语义](#精确一次语义)。 |
| common-options             | config | 否        | -                            | [Sink 插件通用参数](../common-options/sink-common-options.md)。 |

表清单配置:

| 名称                       | 类型    | 是否必填 | 默认值         | 描述                                                                            |
|----------------------------|---------|----------|----------------|----------------------------------------------------------------------------------|
| table_name                 | string  | 是        | -              | 目标 Hudi 表名。 |
| database                   | string  | 否        | default        | 目标 Hudi 数据库名。 |
| table_type                 | enum    | 否        | COPY_ON_WRITE  | Hudi 表类型：`COPY_ON_WRITE` 或 `MERGE_ON_READ`。 |
| op_type                    | enum    | 否        | INSERT         | 写入操作类型：`INSERT`、`UPSERT` 或 `BULK_INSERT`。 |
| record_key_fields          | string  | 否        | -              | 用于构建 Hudi record key 的字段；`UPSERT` 时必填。 |
| partition_fields           | string  | 否        | -              | 用于构建分区路径的字段。 |
| precombine_field           | string  | 否        | -              | 用于合并同一记录多次更新的字段。 |
| batch_interval_ms          | Int     | 否        | 1000           | 当前未使用；刷写仅由 `batch_size` 或 checkpoint 触发。 |
| batch_size                 | Int     | 否        | 1000           | 刷写前最多缓存的行数。 |
| insert_shuffle_parallelism | Int     | 否        | 2              | insert 操作的 shuffle 并行度。 |
| upsert_shuffle_parallelism | Int     | 否        | 2              | upsert 操作的 shuffle 并行度。 |
| min_commits_to_keep        | Int     | 否        | 20             | 清理期间保留的最小提交数。 |
| max_commits_to_keep        | Int     | 否        | 30             | 清理期间保留的最大提交数。 |
| index_type                 | enum    | 否        | BLOOM          | Hudi 索引类型：`BLOOM`、`SIMPLE` 或 `GLOBAL_BLOOM`。 |
| index_class_name           | string  | 否        | -              | 自定义 Hudi 索引类的全限定名。 |
| record_byte_size           | Int     | 否        | 1024           | 以字节为单位的平均记录大小估计值。 |
| cdc_enabled                | boolean | 否        | false          | 启用后持久化 Hudi CDC 变更日志数据。 |

注意：写入单表时，可以把 `table_list` 中的表配置项平铺到外层。多表作业中，表级配置需放在各自的 `table_list` 条目内；`table_dfs_path`、`conf_files_path`、`schema_save_mode` 和 `data_save_mode` 保持在 sink 层级。

`record_key_fields` 在 `UPSERT` 模式下必填（启动时校验）。在 `INSERT` 和 `BULK_INSERT` 模式下可以省略，未配置时每行使用随机 UUID 作为 record key。对于 CDC 输入，上游记录必须包含 `record_key_fields` 引用的字段；仅当需要 Hudi CDC 变更日志时才设置 `cdc_enabled = true`。

### Kerberos 认证

在 sink 层同时设置非空的 `kerberos_principal` 和 `kerberos_keytab_path`，
多表作业也使用此层级。两者均未设置时保持原有认证行为；只设置其中一项或设置空白值会报错。
JDBC 风格的 `use.kerberos`、`kerberos.principal`、`kerberos.principal.file`
不是 Hudi 配置项。

登录和票据续期失败会报告为认证错误。Catalog 操作保留缺库、缺表、对象已存在等
异常类型；其他认证后的 I/O 错误保留操作及异常类别，不保留可能含有凭据的原始消息或原因链。
每个 catalog/write-client provider 独立持有身份及延迟创建的线程池。关闭前必须等待所有
操作结束。等待线程被中断时，provider 会等已经接收的操作结束后再报告中断；关闭时也会先等待操作和客户端清理完成，再释放文件系统和身份。失败或中断的 writer 批次不会在关闭时重试。
这些保证不会撤销已经生效的提交，取消也可能需要等待底层文件系统操作返回。请为部署配置合理的 HDFS 和网络超时；线程中断本身不是强制 I/O 截止时间。

`conf_files_path` 加载的配置必须包含 `hadoop.security.authentication=kerberos`
以及目标 HDFS 配置。加载 XML 本身不会登录；连接器会通过 keytab 登录，无需在 worker
启动前额外执行 keytab 登录。执行保存模式/catalog 初始化的进程及每个 writer worker
都必须能读取 keytab 和 XML 文件。不要将 keytab 内容写入作业配置。

```hocon
kerberos_principal = "seatunnel@EXAMPLE.COM"
kerberos_keytab_path = "/etc/security/keytabs/seatunnel.keytab"
krb5_path = "/etc/krb5.conf"
conf_files_path = "/etc/hadoop/core-site.xml;/etc/hadoop/hdfs-site.xml"
```

每个 catalog 和普通/缓存写入客户端分别持有登录返回的 UGI，文件系统及客户端初始化、
写入、删除、自动提交和清理均使用该身份，操作前检查票据续期。认证后的 Java 引擎并行流
使用隔离的身份线程池，避免进入已初始化的公共线程池后丢失身份。连接器不会替换 Hadoop
全局登录用户。Hadoop 安全模式初始化和 `java.security.krb5.conf` 仍是 JVM 全局配置，
共享 worker 的作业应使用兼容的 Hadoop 安全及 realm 配置。

无凭据测试覆盖身份传递和错误/清理路径，不代表已验证真实 KDC 登录或票据过期。
部署验证时，应在未预登录的进程中对开启 Kerberos 的 HDFS 分别执行 INSERT、
UPSERT/删除 CDC 作业，再覆盖多表模式、保存模式的 catalog 建表和作业关闭。
长时间运行流作业以验证票据续期，并确认并发的另一身份不受影响；还应检查 keytab
缺失/不可读及 KDC 不可达时的失败行为，确保日志不泄露凭据。

### table_name [string]

`table_name` Hudi 表的名称。

### database [string]

`database` Hudi 表所属的数据库。

### table_dfs_path [string]

`table_dfs_path` Hudi 表的 DFS 根路径，例如 "hdfs://nameservice/data/hudi/"。

### table_type [enum]

`table_type` Hudi 表的类型，可选值为 `COPY_ON_WRITE` 和 `MERGE_ON_READ`。

### record_key_fields [string]

`record_key_fields` Hudi 表的记录键字段。当 `op_type` 为 `UPSERT` 时，必须配置该项；在 `INSERT` 或 `BULK_INSERT` 下省略时，每行使用随机 UUID 作为记录键。

### partition_fields [string]

`partition_fields` Hudi 表的分区字段.

### precombine_field [string]

`precombine_field` Hudi 表的预合并字段,它用于在写入前进行预合并.

### index_type [enum]

`index_type` Hudi 表的索引类型。当前支持 `BLOOM`、`SIMPLE`、`GLOBAL_BLOOM`。

### index_class_name [string]

`index_class_name` Hudi 表自定义索引名称，例如: `org.apache.seatunnel.connectors.seatunnel.hudi.index.CustomHudiIndex`.

### record_byte_size [Int]

`record_byte_size` Hudi 表单行记录的大小, 该值可用于预估每个hudi数据文件中记录的大致数量。调整此参数与`batch_size`可以有效减少hudi数据文件写放大次数.

### conf_files_path [string]

`conf_files_path` 环境配置文件路径列表（本地路径），用于初始化 HDFS 客户端以读取 Hudi 表文件。示例："/home/test/hdfs-site.xml;/home/test/core-site.xml;/home/test/yarn-site.xml"。

### op_type [enum]

`op_type` Hudi 表的操作类型。值可以是 `INSERT`、`UPSERT` 或 `BULK_INSERT`。

### batch_interval_ms [Int]

`batch_interval_ms` 为兼容性保留。在 Zeta 上需要定时刷新时，请在作业 `env` 中配置
`sink.flush.interval`。

### batch_size [Int]

`batch_size` 单次刷新到 Hudi 前最多缓存的记录数。

### insert_shuffle_parallelism [Int]

`insert_shuffle_parallelism` 插入数据到 Hudi 表的并行度。

### upsert_shuffle_parallelism [Int]

`upsert_shuffle_parallelism` 更新插入数据到 Hudi 表的并行度。

### min_commits_to_keep [Int]

`min_commits_to_keep` Hudi 表保留的最少提交数。

### max_commits_to_keep [Int]

`max_commits_to_keep` Hudi 表保留的最多提交数。

### cdc_enabled [boolean]

`cdc_enabled` 是否持久化Hudi表的CDC变更日志。启用后，在必要时持久化更改数据，表可以作为CDC模式进行查询.

### schema_save_mode [Enum]

在启动同步任务之前，针对目标侧已有的表结构选择不同的处理方案<br/>
选项介绍：<br/>
`RECREATE_SCHEMA`：当表不存在时会创建，当表已存在时会删除并重建<br/>
`CREATE_SCHEMA_WHEN_NOT_EXIST`：当表不存在时会创建，当表已存在时则跳过创建<br/>
`ERROR_WHEN_SCHEMA_NOT_EXIST`：当表不存在时将抛出错误<br/>
`IGNORE` ：忽略对表的处理<br/>

### data_save_mode [Enum]

在启动同步任务之前，针对目标端已有数据选择不同的处理方案：<br/>
`DROP_DATA`：保留表结构并删除已有数据<br/>
`APPEND_DATA`：保留表结构和已有数据<br/>
`ERROR_WHEN_DATA_EXISTS`：当已有数据存在时报错<br/>

### 通用选项

Sink插件通用参数，请参考 [Sink Common Options](../common-options/sink-common-options.md) 了解详细信息。

## 定时刷新

定时刷新是仅由 Zeta 支持的引擎级能力。在作业的 `env` 中配置 `sink.flush.interval` 后，即使尚未达到
`batch_size`，Hudi Sink 也会写出待处理的记录。Spark 和 Flink 不会注入 `FlushSignal`，因此不会触发这种
定时刷新。

```hocon
env {
  sink.flush.interval = 5000
}
```

Hudi 定时刷新复用连接器现有的同步批量刷新。默认的 `AT_LEAST_ONCE` 语义下，Hudi 客户端会立即提交每个刷新的
批次，因此定时刷新提供的是至少一次语义，重试可能产生额外的 commit。当 `semantics = EXACTLY_ONCE` 时，定时刷新
只会把记录写入当前 checkpoint 对应的 instant，等该 checkpoint 完成后才对读取方可见。
在至少一次语义下，使用 `INSERT` 或 `BULK_INSERT` 时，自动生成的 record key 可能在恢复后产生重复行；使用具有稳定 `record_key_fields` 的 `UPSERT` 可以减少逻辑记录重复。

## 精确一次语义

设置 `semantics = EXACTLY_ONCE` 后，Sink 会使用引擎的两阶段提交协议写入：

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

工作流程：

1. 作业运行期间，写入器只把记录写入一个 Hudi instant，不会提交它；同一个 checkpoint 的所有批次共用同一个 instant。
2. checkpoint 完成后，聚合提交器（aggregated committer）才提交该 checkpoint 对应的 instant。提交之后文件才对读取方可见。
3. checkpoint 的提交信息会作为 checkpoint 状态保存。如果提交丢失（例如作业在 checkpoint 完成之后、提交之前失败），
   作业从该 checkpoint 恢复后会重新提交同一个 instant；已经提交过的 instant 会被跳过，因此记录不会重复发布。
4. 未完成的 checkpoint 的记录不会被提交：流水线重启后由 source 重放这些记录，失败尝试留下的 instant 由连接器自己回滚
   （写入器关闭时回滚；在调用 `abort` 的引擎上由聚合提交器回滚；从 checkpoint 恢复时，表上所有未被恢复状态引用的
   commit instant 都会在提交恢复的 instant 之前被回滚）。

`EXACTLY_ONCE` 会把 Hudi 客户端的失败写入清理策略设置为 `NEVER`：Hudi 既不会回滚等待 checkpoint 的 instant，也不会启动
`LAZY` 策略依赖的“每个 instant 一个写入器心跳”。这样做有两个关键效果：

* 已 checkpoint 的 instant 的提交不再依赖产生它的写入器心跳，因此无论流水线停机多久，恢复提交都能成功。若使用 `LAZY`
  策略，写入器消失超过 `hoodie.client.heartbeat.interval_in_ms * hoodie.client.heartbeat.tolerable.misses`（默认
  60s * 2）后，提交会抛出 `Heartbeat ... has expired`，或者表的清理动作会把这个 instant 回滚掉。
* 长时间运行的作业不会每个 checkpoint 累积一个心跳定时器线程和一个心跳文件，因为根本不会创建心跳。

`NEVER` 策略下 Hudi 不会自动清理失败写入，连接器会在三个位置回收失败尝试的 instant：写入器关闭时回滚仍由它持有的
instant；在调用 `abort` 的引擎上由聚合提交器回滚被中止 checkpoint 的 instant；从 checkpoint 恢复时，表上所有未被恢复状态
引用的 commit instant 都会在提交恢复的 instant 之前被回滚。最后一种情况可以避免频繁重启的作业不断累积孤儿 instant 及其
文件，包括那些已经把记录交给提交器、但 checkpoint 从未完成的 instant。

有两种情况仍需人工处理：作业从未完成过任何 checkpoint，因而没有恢复状态可供比对；以及流水线不是从 checkpoint 恢复，
而是从头启动。这些 instant 会一直留在 active timeline 上，需要手动回滚（例如使用 Hudi 的
`HoodieWriteClient#rollback` 或 `hoodie-cli`）。由于该回收逻辑假定恢复后的作业是表的唯一写入者，请不要让两个
`EXACTLY_ONCE` 作业同时写入同一张表。

约束与取舍：

* 必须开启 checkpoint，否则不会提交任何 instant，数据也不会可见。没有 checkpoint 的批处理作业或需要“刷新即可见”的
  作业请使用 `AT_LEAST_ONCE`。
* 数据只在 checkpoint 完成后可见，因此可见性延迟至少是一个 checkpoint 间隔。
* 被 Hudi 拒绝的记录（例如 payload 或 schema 转换失败）会让本次 checkpoint 失败，而不是被静默丢弃——因为已完成的
  checkpoint 不会再被重放。
* 待提交的 instant 会在聚合提交器的 checkpoint 状态与内存中保留到对应 checkpoint 完成，因此 checkpoint 间隔很长时，
  这段时间的 write status 会占用堆内存。
* 不要在运行中把 `EXACTLY_ONCE` 改回 `AT_LEAST_ONCE`：该模式下聚合提交器的 checkpoint 状态会被丢弃，最近几个 checkpoint
  的待提交 instant 将永远不会被提交。请用一次 `EXACTLY_ONCE` 运行把它们提交完，或手动回滚。
* instant 由聚合提交器在引擎完成 checkpoint（Zeta、Flink）或微批（Spark）后提交，因此需要使用会提交成功
  checkpoint 对应 commit info 的引擎。
* 并行写入仍然遵循 Hudi 的单写入者并发控制，两个作业（或两个写入器）更新同一个 file group 时可能互相覆盖。请保证
  同一张表只有一个写入者，或让写入器处理互不相交的 key 和分区。
* 如果提交时 instant 已经不在 active timeline 上（例如被运维人员或同一张表的其他写入器回滚），作业会以明确的错误
  失败，而不是静默发布不完整的数据。

## 示例

### 单表 UPSERT

当 `op_type` 为 `UPSERT` 时，必须配置 `record_key_fields`。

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

### 最小单表配置

追加写入时，通常只需要配置 `table_dfs_path` 和 `table_name`。

```hocon
sink {
  Hudi {
    table_dfs_path = "/tmp/seatunnel_mnt/hudi"
    table_name = "st_test"
  }
}
```

### 多表

当上游 source 产出多张表时，使用 `table_list`。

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

### CDC 写入 Hudi

当 Hudi 表需要保存 CDC 变更日志信息时，可以开启 `cdc_enabled`。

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

### S3 存储

sink 可以写入 S3 兼容路径。`connector-hudi` 模块不依赖 `hadoop-aws`/`aws-java-sdk`，因此要解析 `s3a://` 协议，需要先将 `hadoop-aws` 和匹配的 AWS SDK 包（或 SeaTunnel 的 `seatunnel-hadoop-aws` jar）放入 `$SEATUNNEL_HOME/lib`（或连接器的插件 lib 目录），下面的示例才能运行。之后通过 `conf_files_path`（或运行时 classpath）提供所需的 Hadoop 文件系统配置，再使用 `s3a://` 表路径。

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

## 变更日志

<ChangeLog />
