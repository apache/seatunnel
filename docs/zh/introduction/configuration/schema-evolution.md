# 模式演进
模式演进是指数据表的Schema可以改变，数据同步任务可以自动适应新的表结构的变化而无需其他操作。

Schema restoration events replay metadata that was already accepted before recovery. They continue downstream under `STRICT`, `EVOLVE`, and `IGNORE`, including when the source advertises no live schema-change capabilities; the behavior policy applies to new DDL events. Comment-only column-event batches are ignored only when every child is metadata-only; mixed layout changes remain fatal. Sinks without an advertised capability trait retain their deprecated callback/no-op compatibility window for one release, while an explicitly empty capability list still rejects layout changes.

## 已支持的引擎

- Zeta
- Flink（受下述路由与连接器条件限制）

`schema-changes.behavior` 目前仅在 Flink 上生效。Zeta 仍沿用该选项引入之前的模式演进行为，
不执行该策略；Spark 完全不支持 schema evolution。Spark 作业请勿开启 `schema-changes.enabled`。
## 已支持的模式变更事件类型

- `ADD COLUMN`
- `DROP COLUMN`
- `RENAME COLUMN`
- `MODIFY COLUMN`

## 已支持的连接器

### 源
[Mysql-CDC](../../connectors/source/MySQL-CDC.md)
[Oracle-CDC](../../connectors/source/Oracle-CDC.md)

### 目标
[Jdbc-Mysql](../../connectors/sink/Jdbc.md)
[Jdbc-Oracle](../../connectors/sink/Jdbc.md)
[Jdbc-Postgres](../../connectors/sink/Jdbc.md)
[Jdbc-Dameng](../../connectors/sink/Jdbc.md)
[Jdbc-SqlServer](../../connectors/sink/Jdbc.md)
[StarRocks](../../connectors/sink/StarRocks.md)
[Doris](../../connectors/sink/Doris.md)
[Paimon](../../connectors/sink/Paimon.md#模式演变)
[Elasticsearch](../../connectors/sink/Elasticsearch.md#模式演变)
[BigQuery](../../connectors/sink/BigQuery.md#schema-演进)（仅支持 `ADD COLUMN`）
[Redis](../../connectors/sink/Redis.md#模式演变)

### Transform

| 状态 | Transform | 原因 |
|------|-----------|------|
| 支持，事件会被翻译 | [Sql](../../transforms/sql.md)、FieldRename、TableRename | 它们会把事件改写成描述自身输出的事件。 |
| 支持，事件透传 | FilterRowKind、Replace、FieldEncrypt、DataValidator | 列集合、顺序和类型都不变，因此上游事件即可描述其输出。限制：当这类 transform 位于同一条链路中另一个 transform 之后时，列重命名会失败。 |
| 不支持 | Filter、FieldMapper、Copy、Split、JsonPath、Metadata、RowKindExtractor、RegexExtract、Embedding、LLM、DynamicCompile、Python、TextChunk、Calcite、TableFilter、TableMerge、DefineSinkType | 它们会新增、删除或重排列、改变表标识或持有过期的表结构，却原样转发上游事件。在 `schema-changes.enabled = true` 时使用它们会导致 sink 表结构与数据行不一致。放在 Metadata 或 RowKindExtractor 之后的 Sql transform 会采用它们产出的列布局并发出正确的事件，见 [Sql transform](../../transforms/sql.md)。 |

注意: 
* 不同类型数据库(Oracle-CDC -> Jdbc-Mysql)的模式演进目前不支持ddl中列的默认值。

* 当你使用Oracle-CDC时，你不能使用用户名`SYS`或`SYSTEM`来修改表结构，否则ddl事件将被过滤，这可能导致模式演进不起作用；
另外，如果你的表名以`ORA_TEMP_`开头，也会有相同的问题。

* 早期版本的`达梦`数据库不支持将`Varchar`类型字段更改为`Text`类型字段。

## 启用Schema evolution功能
在CDC源连接器中模式演进默认是关闭的。你需要在CDC连接器中配置`schema-changes.enabled = true`来启用它。

在 Flink 上启用模式演进时，`incremental.parallelism` 必须为 `1`（默认值），且必须开启 Flink checkpointing。如果配置了多个增量读取器或关闭了 checkpointing，Flink 会在任务启动阶段直接拒绝该任务。

### Flink 路由与故障恢复

Flink 将每张源表的数据发送到一个 Sink 子任务，不同表可以分布到不同子任务。
提高 Sink 并行度不会提高单表的子任务并行度，哈希碰撞也可能让多张表落到同一个子任务。
连接器内部的 writer 副本与 Flink 子任务并行度不同，仍需连接器自身同步 schema 变更。
此 Flink 路由模式要求不同源表使用不同物理目标表；多张源表合并写入一张物理表时，
不同 Flink 子任务之间没有共同的 DDL 切换屏障。

Schema 控制消息与数据走同一个按表分区的通道。`SchemaOperator` 按表缓存等待行并按表维护
schema 序号，每条入队 DDL 均需在被后续 checkpoint 快照捕获后再等待两次 checkpoint 完成通知
才会下发。未被过滤且目标表匹配已配置 Sink 表的控制消息会以 O(1) 直接路由到对应目标表；
被 transform 过滤的控制消息，或表路径未匹配到 Sink 表（例如经过表重命名或表过滤 transform）
的控制消息会兜底广播到全部已配置的目标表，避免下游出现序号缺口（注意兜底广播会在每张 Sink 表的
keyed state 中为受影响的源表记录序号条目）。每张表的 schema 进度、最新结构和等待行保存在
keyed state 中，在 Flink 支持的扩缩容恢复中一起迁移。开启模式演进链路中的 Transform 算子同样
运行在该按表分区的协议内，按表持久化已提交的输入 schema，确保故障或 Savepoint 恢复后在处理
依赖数据行之前先还原运行时 schema；当 Transform 拒绝不兼容的 schema 变更时，作业会以不可重启
异常明确快速失败。等待缓冲上限默认为 `100000` 条、`67108864` 字节（64 MiB）——在
`SchemaOperator` 中按算子子任务限制，在 `BroadcastSchemaSinkOperator` 中按表限制——可通过
`schema-changes.buffer.max-records` 和 `schema-changes.buffer.max-bytes` 配置（可在 `env`
中统一配置，或在 `source`/`sink` 中单独覆盖）；仍需按子任务承载的全部表配置状态后端和内存，
缩容时尤其需要注意。

恢复后，翻译层在转发该表的数据前，通过 writer 的 `applySchemaChange` 发送
`RestoreTableSchemaEvent`。连接器必须仅重建运行时 schema，不对此事件执行物理 DDL。
其他 schema 变更可能在故障后重放：DDL 为至少一次投递，连接器必须同步应用变更、
向上传播失败，并在变更已经执行过时安全收敛。

Source 仅在输出生效的 schema 变更时（被策略直接忽略的仅注释类变更不会触发暂停），以及恢复带有
剩余暂停计数的 Split（或旧版 v0 Split）时暂停整个增量读取器的轮询，对单次拉取中同一张表
堆叠的每条 DDL 均等待后续两次 checkpoint 完成通知后再恢复（不同表的 DDL 可在同一轮并行推进）；
普通 Split 分配不再触发暂停。由于单表堆叠 `N` 条 DDL 时整个读取器会暂停 `2 * N` 个 checkpoint
周期，在 DDL 较频繁的场景建议将 checkpoint 间隔控制在较短范围（例如 10s–60s）。Flink 流式
schema evolution 要求 checkpointing 处于开启状态（关闭时会在构图启动阶段直接报错）并持续正常
推进。这个流控不等于外部事务提交确认，连接器的 flush、commit 和 DDL 顺序仍需满足要求，特别是
XA prepare 不等于 commit。

Flink 在 schema evolution 算子和 Source Reader 上暴露了以下指标用于监控告警：

- `schemaEvolutionPendingSchemaChanges`：`SchemaOperator` 中等待 checkpoint 屏障的 DDL 数量
- `schemaEvolutionPendingRecords`：`SchemaOperator` 中当前缓冲的总记录数（含 DDL 与数据行）
- `schemaEvolutionPendingBytes`：`SchemaOperator` 中当前估算缓冲字节数
- `schemaEvolutionLastApplyLatencyMs`：最近一次下发的 DDL 从入队到发出的耗时（毫秒，未发生前为 `-1`）
- `schemaEvolutionPendingCheckpoints`：`FlinkSourceReader` 恢复轮询前还需等待的 checkpoint 次数
- `schemaEvolutionSinkPendingRows`：`BroadcastSchemaSinkOperator` 当前子任务各表缓冲的待下发数据行数

旧版 Flink schema evolution 的 checkpoint 与 savepoint（包括此前以无状态算子运行、现升级为按表 keyed
有状态算子的 Transform 链路）不会自动迁移到新的 keyed 协议。
升级已有任务前请阅读[不兼容变更](../concepts/incompatible-changes.md)。

## 多库多表路由

只要每张上游表都能稳定映射到一个明确的物理下游表，模式演进就可以和多库多表任务一起工作。SeaTunnel 会在连接器启动前完成 Sink 占位符替换，因此你可以结合 [Sink 参数占位符](./sink-options-placeholders.md) 中的 `${database_name}`、`${schema_name}`、`${table_name}` 做路由。

推荐做法：

- 如果希望不同上游库的表彼此隔离，请把它们路由到不同的物理下游表。
- `multi_table_sink_replica` 控制连接器内部 writer，不能解除上述 Flink 单表单子任务的限制。
- 在上述 Flink 路由模式之外，如果你有意把多张上游表写入同一张物理下游表，请自行保证这些表的 schema 兼容，并确保主键不会冲突。

### 示例：不同源库中的同名表 -> 不同下游库中的同名表

```hocon
source {
  MySQL-CDC {
    database-names = ["shop_a", "shop_b"]
    table-names = ["shop_a.products", "shop_b.products"]
    url = "jdbc:mysql://mysql-host:3306"
    schema-changes.enabled = true
  }
}

sink {
  jdbc {
    url = "jdbc:mysql://mysql-host:3306"
    driver = "com.mysql.cj.jdbc.Driver"
    user = "root"
    password = "123456"
    generate_sink_sql = true
    database = "${database_name}_sink"
    table = "${table_name}"
    primary_keys = ["id"]
    multi_table_sink_replica = 2
  }
}
```

在这个例子里，`shop_a.products` 会写入 `shop_a_sink.products`，`shop_b.products` 会写入 `shop_b_sink.products`。

如果两张源表之后都执行了 `ALTER TABLE products ADD COLUMN add_column1 VARCHAR(64), ADD COLUMN add_column2 INT` 这类 DDL，SeaTunnel 会分别把 schema 变更应用到 `shop_a_sink.products` 和 `shop_b_sink.products`，并继续保证每张下游表只接收自己所属源库的数据。

### 示例：写入同一个下游库，但拆成不同下游表

```hocon
sink {
  jdbc {
    url = "jdbc:mysql://mysql-host:3306"
    driver = "com.mysql.cj.jdbc.Driver"
    user = "root"
    password = "123456"
    generate_sink_sql = true
    database = "ods"
    table = "${database_name}_${table_name}"
    primary_keys = ["id"]
  }
}
```

在这个例子里，`shop_a.products` 会写入 `ods.shop_a_products`，`shop_b.products` 会写入 `ods.shop_b_products`。

### 示例：用通配符捕获多库多表

```hocon
source {
  MySQL-CDC {
    table-pattern = "sales_.*\\..*"
    url = "jdbc:mysql://mysql-host:3306"
    schema-changes.enabled = true
  }
}

sink {
  jdbc {
    url = "jdbc:mysql://mysql-host:3306"
    driver = "com.mysql.cj.jdbc.Driver"
    user = "root"
    password = "123456"
    generate_sink_sql = true
    database = "ods"
    table = "${database_name}_${table_name}"
    primary_keys = ["${primary_key}"]
  }
}
```

## Schema 变更行为策略

CDC Source 在配置 `schema-changes.enabled = true` 时，可以继续配置 `schema-changes.behavior`。
默认值是 `evolve`，因此已有作业只配置 `schema-changes.enabled = true` 时，会保持最接近现有语义的行为。
当 `schema-changes.enabled = false` 时，schema change event 不会发送到下游，该选项不会改变当前行为。
配置值不区分大小写；下面使用的小写形式是配置示例中的规范写法。

CDC 反序列化器会先应用 `schema-changes.include` 和 `schema-changes.exclude`，再执行 behavior
策略。完全被过滤的事件既不会更新 Source 输出行结构，也不会进入 behavior 策略。因此，例如
`strict` 不会因为一个已排除的事件而失败。

| 值 | 运行时契约 |
| --- | --- |
| `strict` | 一旦观察到 schema change event，立即让作业失败，并且不会尝试下游 schema 协调或 Sink 侧 schema 变更。 |
| `evolve` | 将受支持的 schema change event 转发到正常的 schema 协调路径。不支持的行结构变更和 Sink 侧 apply 失败都会让作业失败；不受支持的纯注释事件会在各 Sink 路径记录日志并丢弃，因为它们不影响行编码。 |
| `ignore` | 只在下游 schema 协调和 Sink 侧 schema evolution 之前丢弃 `ALTER_TABLE_COMMENT` 和 `ALTER_COLUMN_COMMENT`。ADD、DROP、RENAME、MODIFY COLUMN 会改变运行时行结构，因此会失败而不是被忽略。 |

行为矩阵：

| 场景 | `strict` | `evolve` | `ignore` |
| --- | --- | --- | --- |
| Source 发出受支持的 schema change 类型 | 在下游传播前失败 | 通过 Sink 协调并应用 | 仅在可以安全忽略时，在下游传播前丢弃 |
| Source 发出不支持的 schema change 类型 | 在下游传播前失败 | Flink 在协调前的策略门禁记录并丢弃纯注释事件；其他事件在 Sink 侧 apply 前失败 | 在协调前丢弃 `ALTER_TABLE_COMMENT` 和 `ALTER_COLUMN_COMMENT`；行结构变更失败 |
| Sink 支持 schema evolution | 不会到达 Sink | 通过 `SupportSchemaEvolutionSinkWriter` 应用 | 不会到达 Sink |
| Sink 不支持 schema evolution | 不会到达 Sink | 纯注释事件记录日志后丢弃；在一个版本的兼容窗口内，调用显式覆写的 deprecated 方法，继承默认 no-op 时记录告警并丢弃 | 不会到达 Sink |
| Sink apply 在运行时抛出异常 | 不会到达 Sink | 使用 Sink apply 错误让作业失败 | 不会到达 Sink |

升级说明：在 `evolve` 模式下，Sink writer 应实现 `SupportSchemaEvolutionSinkWriter` 来接收并应用
schema change event。在 deprecated 兼容窗口内，两个 Flink sink 路径仍会调用 Sink writer 显式覆写的
`SinkWriter.applySchemaChange`，并记录迁移告警。为避免升级后直接破坏已有作业，在一个版本的兼容窗口内，
继承的默认 no-op 也会记录告警并丢弃事件；该兜底将在下一个版本移除。请将 Sink writer 迁移到
`SupportSchemaEvolutionSinkWriter`、关闭 `schema-changes.enabled`，或排除 Sink 不应接收的事件类型。
`schema-changes.behavior = ignore` 只适用于纯注释变更。

策略拒绝是确定性失败。Flink 会用 `SuppressRestartsException` 包装，
因此从同一 checkpoint 恢复时不会反复重放同一条被拒绝的 DDL。请修改为 `evolve` 并使用兼容的
Sink、关闭 `schema-changes.enabled`，或调整过滤规则后重新提交作业。

在 `evolve` 模式下，如果外部 DDL 已成功但随后的 checkpoint 未完成，恢复后 schema change event
可能再次投递。因此 `SupportSchemaEvolutionSinkWriter` 实现必须幂等应用事件。JDBC 实现会在重放
ADD、DROP、RENAME COLUMN 前检查当前 Sink schema；其他 Sink 必须为其声明支持的事件类型提供等价保证。

### Zeta 引擎中 schema-change checkpoint 的超时时间

在 Zeta 引擎上，schema change 会伴随一个专门的 schema-change checkpoint 一起生效。
该 checkpoint 使用独立的超时时间，而不是通用的 `checkpoint.timeout`：

```yaml
seatunnel:
  engine:
    checkpoint:
      # schema-change checkpoint 的超时时间（毫秒），默认 30000
      schema-change-timeout: 30000
```

如果 pipeline 的任务在该窗口内没有完整确认 schema-change checkpoint，该 checkpoint 将像普通
checkpoint 超时一样失败。当 Sink 应用较慢的 DDL（例如对繁忙表执行大 `ALTER TABLE` 操作）需要更长时间时，
可以调大该值。

## 示例

### Mysql-CDC -> Jdbc-Mysql
```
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
    schema-changes.behavior = evolve
  }
}

sink {
  jdbc {
    url = "jdbc:mysql://mysql_cdc_e2e:3306/shop"
    driver = "com.mysql.cj.jdbc.Driver"
    user = "st_user_sink"
    password = "mysqlpw"
    generate_sink_sql = true
    database = shop
    table = mysql_cdc_e2e_sink_table_with_schema_change_exactly_once
    primary_keys = ["id"]
    is_exactly_once = true
    xa_data_source_class_name = "com.mysql.cj.jdbc.MysqlXADataSource"
  }
}
```

### Oracle-cdc -> Jdbc-Oracle
```
env {
  # You can set engine configuration here
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  # This is a example source plugin **only for test and demonstrate the feature source plugin**
  Oracle-CDC {
    plugin_output = "customers"
    username = "dbzuser"
    password = "dbz"
    database-names = ["ORCLCDB"]
    schema-names = ["DEBEZIUM"]
    table-names = ["ORCLCDB.DEBEZIUM.FULL_TYPES"]
    url = "jdbc:oracle:thin:@oracle-host:1521/ORCLCDB"
    source.reader.close.timeout = 120000
    connection.pool.size = 1
    
    schema-changes.enabled = true
  }
}

sink {
    Jdbc {
      plugin_input = "customers"
      driver = "oracle.jdbc.driver.OracleDriver"
      url = "jdbc:oracle:thin:@oracle-host:1521/ORCLCDB"
      user = "dbzuser"
      password = "dbz"
      generate_sink_sql = true
      database = "ORCLCDB"
      table = "DEBEZIUM.FULL_TYPES_SINK"
      batch_size = 1
      primary_keys = ["ID"]
      connection.pool.size = 1
    }
}
```

### Oracle-cdc -> Jdbc-Mysql
```
env {
  # You can set engine configuration here
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  # This is a example source plugin **only for test and demonstrate the feature source plugin**
  Oracle-CDC {
    plugin_output = "customers"
    username = "dbzuser"
    password = "dbz"
    database-names = ["ORCLCDB"]
    schema-names = ["DEBEZIUM"]
    table-names = ["ORCLCDB.DEBEZIUM.FULL_TYPES"]
    url = "jdbc:oracle:thin:@oracle-host:1521/ORCLCDB"
    source.reader.close.timeout = 120000
    connection.pool.size = 1
    
    schema-changes.enabled = true
  }
}

sink {
  jdbc {
    plugin_input = "customers"
    url = "jdbc:mysql://oracle-host:3306/oracle_sink"
    driver = "com.mysql.cj.jdbc.Driver"
    user = "st_user_sink"
    password = "mysqlpw"
    generate_sink_sql = true
    # You need to configure both database and table
    database = oracle_sink
    table = oracle_cdc_2_mysql_sink_table
    primary_keys = ["ID"]
  }
}
```

### Mysql-cdc -> StarRocks
```
env {
  # You can set engine configuration here
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  MySQL-CDC {
    username = "st_user_source"
    password = "mysqlpw"
    table-names = ["shop.products"]
    url = "jdbc:mysql://mysql_cdc_e2e:3306/shop"
    
    schema-changes.enabled = true
  }
}

sink {
  StarRocks {
    nodeUrls = ["starrocks_cdc_e2e:8030"]
    username = "root"
    password = ""
    database = "shop"
    table = "${table_name}"
    base-url = "jdbc:mysql://starrocks_cdc_e2e:9030/shop"
    max_retries = 3
    enable_upsert_delete = true
    schema_save_mode="RECREATE_SCHEMA"
    data_save_mode="DROP_DATA"
    save_mode_create_template = """
    CREATE TABLE IF NOT EXISTS shop.`${table_name}` (
        ${rowtype_primary_key},
        ${rowtype_fields}
        ) ENGINE=OLAP
        PRIMARY KEY (${rowtype_primary_key})
        DISTRIBUTED BY HASH (${rowtype_primary_key})
        PROPERTIES (
                "replication_num" = "1",
                "in_memory" = "false",
                "enable_persistent_index" = "true",
                "replicated_storage" = "true",
                "compression" = "LZ4"
          )
    """
  }
}
```

> **注意（schema 演进 + 批量写入）：** 在应用 DDL 之前，StarRocks sink 会先把按旧 schema 缓冲的数据（`batch_max_rows` / `batch_max_bytes`）加载到 StarRocks，因此 schema 变更不会丢弃未写完的批次。如果这次加载失败，DDL 不会执行并抛出错误：引擎会从上一次 checkpoint 重放数据，多表重试则会用同一个 label 重新发送该批次。

### Mysql-CDC -> Doris
```
env {
  # You can set engine configuration here
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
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
  Doris {
    fenodes = "doris_e2e:8030"
    username = "root"
    password = ""
    database = "shop"
    table = "products"
    sink.label-prefix = "test-cdc"
    sink.enable-2pc = "true"
    sink.enable-delete = "true"
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

> **注意（schema 演进 + 2PC）：** 当 `sink.enable-2pc = "true"` 时，Doris schema 演进仅支持 `format = "json"`，因为 JSON load 会按列名匹配。CSV 等位置敏感格式在启用 2PC 的 schema 演进场景下会被运行时拒绝。请使用 `format = "json"`，或设置 `sink.enable-2pc = "false"`，让 sink 可以在应用 DDL 前先 flush 已缓冲的数据。

### Mysql-CDC -> Jdbc-Postgres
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
  jdbc {
    url = "jdbc:postgresql://postgresql:5432/shop"
    driver = "org.postgresql.Driver"
    user = "postgres"
    password = "postgres"
    generate_sink_sql = true
    database = shop
    table = "public.sink_table_with_schema_change"
    primary_keys = ["id"]

    # Validate ddl update for sink writer multi replica
    multi_table_sink_replica = 2
  }
}
```

### Mysql-CDC -> Jdbc-Dameng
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
  jdbc {
    url = "jdbc:dm://e2e_dmdb:5236"
    driver = "dm.jdbc.driver.DmDriver"
    connection_check_timeout_sec = 1000
    user = "SYSDBA"
    password = "SYSDBA"
    generate_sink_sql = true
    database = "DAMENG"
    table = "SYSDBA.sink_table_with_schema_change"
    primary_keys = ["id"]

    # Validate ddl update for sink writer multi replica
    multi_table_sink_replica = 2
  }
}
```

### Mysql-CDC -> Jdbc-SqlServer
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
  jdbc {
    url = "jdbc:sqlserver://e2e_sqlserver:1433"
    driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    user = "sa"
    password = "paanssy1234$"
    generate_sink_sql = true
    database = master
    table = "dbo.sink_table_with_schema_change"
    primary_keys = ["id"]

    # Validate ddl update for sink writer multi replica
    multi_table_sink_replica = 2
  }
}
```
