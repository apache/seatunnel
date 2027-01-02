import ChangeLog from '../changelog/connector-cdc-opengauss.md';

# Opengauss CDC

> Opengauss CDC源连接器

## 支持这些引擎

> SeaTunnel Zeta<br/>
> Flink <br/>

## 主要功能

- [ ] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [x] [支持用户定义的拆分](../../introduction/concepts/connector-v2-features.md)

## 描述

Opengauss CDC 连接器允许从 Opengauss 数据库读取快照数据和增量数据。本文档介绍如何配置 Opengauss CDC 连接器。

## 使用步骤

> 这里是启用Opengauss CDC的步骤:

1. 确保wal_level被设置为logical, 你可以直接使用SQL命令来修改这个配置:

```sql
ALTER SYSTEM SET wal_level TO 'logical';
SELECT pg_reload_conf();
```

2. 改变指定表的REPLICA策略为FULL，除非 `require-replica-identity-full` 设置为 `false`。读取未设置 `REPLICA IDENTITY FULL` 的表时，任务会在提交（以及从 checkpoint 恢复）时失败，除非完成上述两项之一。

```sql
ALTER TABLE your_table_name REPLICA IDENTITY FULL;
```

如果你有很多表，你可以使用下面SQL的结果集来改变所有表的REPLICA策略

```sql
select 'ALTER TABLE ' || schemaname || '.' || tablename || ' REPLICA IDENTITY FULL;' from pg_tables where schemaname = 'YourTableSchema'
```

3. 当 `startup.mode = initial` 时，连接器会在开始增量读取之前先读取表快照。快照阶段使用与增量阶段相同的拆分规则并行执行，快照完成后从增量 LSN 继续读取。

## 数据类型映射

|                                   Opengauss Data type                                   |                                                              SeaTunnel Data type                                                               |
|-----------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------|
| BOOL<br/>                                                                               | BOOLEAN                                                                                                                                        |
| BYTEA<br/>                                                                              | BYTES                                                                                                                                          |
| INT2<br/>SMALLSERIAL<br/>INT4<br/>SERIAL<br/>                                           | INT                                                                                                                                            |
| INT8<br/>BIGSERIAL<br/>                                                                 | BIGINT                                                                                                                                         |
| FLOAT4<br/>                                                                             | FLOAT                                                                                                                                          |
| FLOAT8<br/>                                                                             | DOUBLE                                                                                                                                         |
| NUMERIC(Get the designated column's specified column size>0)                            | DECIMAL(Get the designated column's specified column size,Gets the number of digits in the specified column to the right of the decimal point) |
| NUMERIC(Get the designated column's specified column size<0)                            | DECIMAL(38, 18)                                                                                                                                |
| BPCHAR<br/>CHARACTER<br/>VARCHAR<br/>TEXT<br/>GEOMETRY<br/>GEOGRAPHY<br/>JSON<br/>JSONB | STRING                                                                                                                                         |
| TIMESTAMP<br/>                                                                          | TIMESTAMP                                                                                                                                      |
| TIME<br/>                                                                               | TIME                                                                                                                                           |
| DATE<br/>                                                                               | DATE                                                                                                                                           |
| OTHER DATA TYPES                                                                        | NOT SUPPORTED YET                                                                                                                              |

## 源端可选项

|                      Name                 | Type | Required | Default  | Description                                                                                                                                                                                                        |
|-------------------------------------------|------|----------|----------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                                       | String | 是        | -        | JDBC连接的URL. 参考: `jdbc:postgresql://localhost:5432/postgres_cdc?loggerLevel=OFF`.                                                                                                                                   |
| username                                  | String | 是        | -        | 连接数据库的用户名                                                                                                                                                                                                          |
| password                                  | String | 是        | -        | 连接数据库的密码                                                                                                                                                                                                           |
| database-names                            | List | 否        | -        | 需要监控的数据库名称。                                                                                                                                                                                                           |
| schema-name                               | 列表   | 否        | -        | 需要监控的数据库 Schema 名称，例如：`["inventory"]`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| table-names                               | List | 二选一 | -        | 需要监控的表。请使用完整的 `database.schema.table` 格式，例如：`opengauss_cdc.inventory.orders`。                                                                                                                                                              |
| table-pattern                             | String | 二选一 | -        | 需要监控的表名正则表达式。正则需要匹配完整表名，例如：`opengauss_cdc\\.inventory\\..*`。`table-names` 和 `table-pattern` 互斥。                                                                                                                                                              |
| table-names-config                        | List | 否        | -        | 表级配置列表。例如：`[{"table": "db1.schema1.table1","primaryKeys": ["key1"],"snapshotSplitColumn": "key2"}]`。无物理主键表可通过 `primaryKeys` 指定唯一键。`snapshotSplitColumn` 必须是唯一键，否则 SeaTunnel 会忽略该配置并自动选择拆分列。                                                                                                                                             |
| startup.mode                              | Enum | 否        | INITIAL  | Opengauss CDC消费者的可选启动模式，有效枚举为 `initial`、`snapshot-only`、`earliest` 和 `latest`。<br/> `initial`: 启动时同步历史数据，然后同步增量数据。<br/> `snapshot-only`: 仅同步启动时的历史数据，然后以有界任务结束，不进入 WAL 流读取。从 checkpoint 恢复时只读取 checkpoint 中记录的表，与 [PostgreSQL CDC](PostgreSQL-CDC.md#仅运行一次性快照) 相同。<br/> `earliest`: 从可能的最早偏移量启动。<br/> `latest`: 从最新偏移量启动。<br/> `committed-offset` 仅 PostgreSQL 支持（它读取 OpenGauss 不提供的 `pg_replication_slots` 列），该连接器会在配置校验阶段拒绝此值。                                                        |
| stop.mode                                 | Enum | 否        | NEVER    | Opengauss CDC 消费者的可选停止模式。唯一有效的枚举值是 `never`：一旦进入增量阶段，数据源会持续读取 WAL 变更，不会自行停止。                                                                                                                                                                                                                                                                                                                             |
| snapshot.split.size                       | Integer | 否        | 8096     | 表快照的分割大小（行数），在读取表的快照时，捕获的表被分割成多个split                                                                                                                                                                              |
| snapshot.fetch.size                       | Integer | 否        | 1024     | 读取表快照时，每次轮询的最大读取大小                                                                                                                                                                                                 |
| incremental.parallelism                   | Integer | 否        | 1        | 增量阶段并行读取器的数量                                                                                                                                             |
| enable_concurrent_read                    | Boolean | 否        | true     | 快照阶段是否启用分片并发读取。设置为 false 时，源会以单个分片读取表，不做分片分析，适用于没有索引的表                                                                  |
| slot.name                                 | String | 否        | seatunnel | Opengauss 逻辑解码槽名称。同一个 Opengauss 实例上如果有多个 CDC 任务，请为每个任务配置不同的 `slot.name`。                                                                                                                               |
| decoding.plugin.name                      | String | 否        | pgoutput | 安装在服务器上的Postgres逻辑解码插件的名称，支持的值是decoderbufs、wal2json、wal2json_rds、wal2json_streaming、wal2json_rds_streaming和pgoutput                                                                                                |
| require-replica-identity-full             | Boolean | 否        | true     | 要求表设置 REPLICA IDENTITY FULL。设置为 false 时允许其他 replica identity 的表，但 UPDATE/DELETE 事件可能不包含变更前的数据，仅建议用于只追加写入的表（例如 outbox 模式）。默认值 true 以保持向后兼容。                                                              |
| server-time-zone                          | String | 否        | JVM 系统时区 | 数据库服务器中的会话时区。如果没有设置，则使用ZoneId.systemDefault()来确定服务器的时区                                                                                                                                                             |
| connect.timeout.ms                        | Long     | 否        | 30000    | 在尝试连接数据库服务器之后，连接器在超时之前应该等待的最大时间                                                                                                                                                                                    |
| connect.max-retries                       | Integer   | 否        | 3        | 连接器在建立数据库服务器连接时应该重试的最大次数                                                                                                                                                                                           |
| connection.pool.size                      | Integer   | 否        | 20       | jdbc连接池的大小                                                                                                                                                                                                         |
| chunk-key.even-distribution.factor.upper-bound | Double | 否        | 100      | chunk的key分布因子的上界。该因子用于确定表数据是否均匀分布。如果分布因子被计算为小于或等于这个上界(即(MAX(id) - MIN(id) + 1) /行数)，表的所有chunk将被优化以达到均匀分布。否则，如果分布因子更大，则认为表分布不均匀，如果估计的分片数量超过`sample-sharding.threshold`指定的值，则将使用基于采样的分片策略。默认值为100.0。                 |
| chunk-key.even-distribution.factor.lower-bound | Double | 否        | 0.05     | chunk的key分布因子的下界。该因子用于确定表数据是否均匀分布。如果分布因子的计算结果大于或等于这个下界(即(MAX(id) - MIN(id) + 1) /行数)，那么表的所有块将被优化以达到均匀分布。否则，如果分布因子较小，则认为表分布不均匀，如果估计的分片数量超过`sample-sharding.threshold`指定的值，则使用基于采样的分片策略。缺省值为0.05。                    |
| sample-sharding.threshold                 | Integer   | 否        | 1000     | 此配置指定了用于触发采样分片策略的估计分片数的阈值。当分布因子超出了由`chunk-key.even-distribution.factor.upper-bound `和`chunk-key.even-distribution.factor.lower-bound`，并且估计的分片计数(以近似的行数/块大小计算)超过此阈值，则将使用样本分片策略。这有助于更有效地处理大型数据集。默认值为1000个分片。         |
| inverse-sampling.rate                     | Integer   | 否        | 1000     | 采样分片策略中使用的采样率的倒数。例如，如果该值设置为1000，则意味着在采样过程中应用了1/1000的采样率。该选项提供了控制采样粒度的灵活性，从而影响最终的分片数量。当处理非常大的数据集时，它特别有用，其中首选较低的采样率。缺省值为1000。                                                                                        |
| split.allow-sampling                      | Boolean   | 否        | true     | 是否允许使用基于采样的分片策略。当设置为 false 时，无论预估分片数是否超过阈值，系统都会回退到非均匀分片方式（迭代查询方式）。默认值为 true。                                                                 |
| exactly_once                              | Boolean   | 否        | false    | 在快照阶段启用精确一次语义。仅当 `startup.mode` 为 `initial` 或 `snapshot-only` 时可用。                                                                                                                                                                                                   |
| format                                    | Enum   | 否        | DEFAULT  | Opengauss CDC可选的输出格式, 有效的枚举是`DEFAULT`, `COMPATIBLE_DEBEZIUM_JSON`.                                                                                                                                                 |
| debezium                                  | Config   | 否        | -        | 将 [Debezium的属性](https://github.com/debezium/debezium/blob/v1.9.8.Final/documentation/modules/ROOT/pages/connectors/postgresql.adoc#connector-configuration-properties) 传递到Debezium嵌入式引擎，该引擎用于捕获来自Opengauss服务的数据更改  |
| common-options                            |      | 否        | -        | 源码插件通用参数, 请参考[Source Common Options](../common-options/source-common-options.md)获取详情                                                                                                                                              |

## 任务示例

### 简单

> 支持多表读

```

env {
  # You can set engine configuration here
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
  read_limit.bytes_per_second=7000000
  read_limit.rows_per_second=400
}

source {
  Opengauss-CDC {
    plugin_output = "customers_opengauss_cdc"
    username = "gaussdb"
    password = "openGauss@123"
    database-names = ["opengauss_cdc"]
    table-names = ["opengauss_cdc.inventory.opengauss_cdc_table_1","opengauss_cdc.inventory.opengauss_cdc_table_2"]
    url = "jdbc:postgresql://opengauss_cdc_e2e:5432/opengauss_cdc"
    decoding.plugin.name = "pgoutput"
    slot.name = "seatunnel_opengauss_cdc"
  }
}

transform {

}

sink {
  jdbc {
    plugin_input = "customers_opengauss_cdc"
    url = "jdbc:postgresql://opengauss_cdc_e2e:5432/opengauss_cdc"
    driver = "org.postgresql.Driver"
    user = "dailai"
    password = "openGauss@123"

    compatible_mode="postgresLow"
    generate_sink_sql = true
    # You need to configure both database and table
    database = "opengauss_cdc"
    schema = "inventory"
    tablePrefix = "sink_"
    primary_keys = ["id"]
  }
}

```

### 支持自定义主键

```
source {
  Opengauss-CDC {
    plugin_output = "customers_opengauss_cdc"
    username = "gaussdb"
    password = "openGauss@123"
    database-names = ["opengauss_cdc"]
    table-names = ["opengauss_cdc.inventory.full_types_no_primary_key"]
    url = "jdbc:postgresql://opengauss_cdc_e2e:5432/opengauss_cdc?loggerLevel=OFF"
    decoding.plugin.name = "pgoutput"
    exactly_once = true
    slot.name = "seatunnel_opengauss_cdc"
    table-names-config = [
      {
        table = "opengauss_cdc.inventory.full_types_no_primary_key"
        primaryKeys = ["id"]
      }
    ]
  }
}
```

## CDC 元数据字段

Opengauss CDC 会提供以下元数据字段，可配合 `Metadata` 转换使用：

| 字段 | 类型 | 说明 |
|------|------|------|
| Database | STRING | 源数据库名称。 |
| Table | STRING | 源表名称。 |
| RowKind | STRING | 变更类型，输出为 RowKind 短代码：`+I`（插入）、`-U`（更新前）、`+U`（更新后）、`-D`（删除）。 |
| EventTime | LONG | 连接器读取并处理该事件的时间，单位为毫秒。 |
| Delay | LONG | 事件时间和处理时间之间的延迟，单位为毫秒。 |

元数据字段的键名区分大小写，必须按照上表原样书写。

示例：

```hocon
transform {
  Metadata {
    metadata_fields {
      Database = database
      Table = table
      RowKind = rowKind
      EventTime = ts_ms
      Delay = delay
    }
  }
}
```

## FAQ

### 复制槽如何管理？

SeaTunnel 在任务启动时会创建或复用 `slot.name` 指定的复制槽。未使用的复制槽会持续占用
磁盘上的 WAL 段，导致 WAL 持续增长。当 CDC 任务永久下线时，应在 Opengauss 侧手动删除
不再使用的复制槽。

当 `exactly_once = true` 且 `startup.mode = initial` 时，SeaTunnel 会在任何快照 reader
记录低水位线之前先准备好 `slot.name` 指定的流式复制槽。每个快照 reader 随后会使用一个
由 `slot.name` 和 reader subtask id 派生出来的短生命周期 backfill 复制槽，读取快照低水位线
到高水位线之间的有界 WAL。生成的 backfill 复制槽名称会控制在 PostgreSQL 兼容的 63 字节
标识符限制内。快照 reader 会在正常完成或已捕获的失败路径中显式删除 backfill 复制槽。该
复制槽在 reader 运行期间是服务端持久复制槽，因此进程崩溃或节点丢失可能遗留未激活的
`*_st_backfill_*` 复制槽。确认没有存活 reader 持有后，应手动删除此类孤儿复制槽以释放其
保留的 WAL。

严格一致性初始快照切换到增量阶段或从 checkpoint 恢复时，应保留原流式复制槽及其 WAL。
如果复制槽缺失，或其报告的位点已超过所需回放起点，任务会停止。重建同名复制槽无法
找回已丢弃的 WAL。请恢复原复制槽状态，或不带旧 checkpoint 重新执行初始快照，并核对
和修正目标端数据。

快照枚举器不会删除配置的流式复制槽，因为 initial 任务的增量阶段会继续使用它。如需让
Debezium 增量 reader 在正常关闭时尝试删除配置的复制槽，请使用以下 SeaTunnel 透传配置。
进程或节点异常退出时，该配置无法保证复制槽一定被删除。

```hocon
debezium {
  slot.drop.on.stop = true
}
```

快照启动期间，运维人员可能会在 `pg_replication_slots` 中同时看到配置的 `slot.name` 和生成的
`*_st_backfill_*` 复制槽。

由于每个快照 reader 都会创建自己的 backfill 复制槽，当 source 并行度为 N 时，exactly-once
initial snapshot 任务会瞬时占用至少 N+1 个复制槽（1 个配置的流式复制槽加上 N 个 backfill
复制槽）。请确保 `max_replication_slots` 至少能容纳 `并行度 + 1` 个复制槽，并为同一服务器
上的其他复制槽使用方预留额外容量，否则快照启动阶段会报
`ERROR: all replication slots are in use`。

## 变更日志

<ChangeLog />
