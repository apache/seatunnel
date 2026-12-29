---
sidebar_position: 3
title: 多表同步
---

# 多表同步架构

## 1. 概述

### 1.1 问题背景

数据库迁移和 CDC 场景通常需要同步数百张表:

- **资源效率**: 如何避免为每张表创建一个作业?
- **一致快照**: 如何确保所有表从同一时间点开始?
- **模式路由**: 如何将数据路由到正确的目标表?
- **独立模式**: 如何处理每张表的不同模式?
- **并行写入**: 如何最大化多表的吞吐量?

### 1.2 设计目标

SeaTunnel 的多表同步旨在:

1. **单作业,多表**: 在一个作业中同步数百张表
2. **资源效率**: 跨表共享资源
3. **模式独立**: 每张表维护自己的模式
4. **动态路由**: 根据表标识将记录路由到正确的目标端
5. **水平扩展**: 支持副本写入器以实现高吞吐量

### 1.3 用例

**数据库迁移**:
```hocon
source {
  MySQL-CDC {
    # 捕获数据库中的所有表
    database-name = "my_db"
    table-name = ".*" # 正则表达式: 所有表
  }
}

sink {
  Jdbc {
    # 写入 PostgreSQL
    url = "jdbc:postgresql://..."
  }
}
```

**多表 CDC**:
```hocon
source {
  MySQL-CDC {
    table-name = "order_.*|user_.*|product_.*" # 多个表模式
  }
}

sink {
  Elasticsearch {
    # 每张表对应不同的索引
  }
}
```

## 2. 核心抽象

### 2.1 TablePath

用于将记录路由到表的唯一标识符。

TablePath 由三段信息组成:
- **databaseName**: 数据库名
- **schemaName**: schema 名(对无 schema 的系统可为空或使用默认值)
- **tableName**: 表名

它需要满足两个要求:
- **可稳定序列化**: 能被序列化为唯一字符串(例如 `db.schema.table`)并在链路上传播
- **可逆**: 能从字符串/结构化字段反解析回 TablePath

**示例**:

- my_db.public.orders
- my_db.public.users

### 2.2 SeaTunnelRow 带 TableId

记录携带表标识用于路由。

多表场景中，一条记录除了字段本身，还必须携带:
- **tableId**: 表标识(通常是 TablePath 的序列化形式)
- **rowKind**: 变更类型(INSERT/UPDATE/DELETE 等)

路由侧通过 tableId 还原出 TablePath，再决定写入到哪个目标表/索引。

### 2.3 SinkIdentifier

目标端写入器的唯一标识符(表 + 副本索引)。

SinkIdentifier 的作用是把“写入目标”精确到:
- **表标识**: TablePath/TableIdentifier
- **副本索引**: index(用于同一张表的多 writer 副本并行写入)

示例:
- (orders, 0), (orders, 1)
- (users, 0), (users, 1)

## 3. MultiTableSource 架构

多表 Source 的具体实现取决于 connector（例如 CDC connector 往往以“库/表”为维度产出变更）。

为了让下游能按表路由，核心要求是：
- 输出的每条 `SeaTunnelRow` 必须携带 `tableId`（通常为 `TablePath` 的序列化字符串）
- 变更流场景还需要携带 `rowKind`（INSERT/UPDATE/DELETE 等），便于下游做正确语义处理

至于“内部是否维护 TablePath→Reader/Enumerator 映射、如何做多表公平调度、是否共享底层连接”等，属于 connector 自身的实现选择，文档不做强绑定描述。

## 4. MultiTableSink 架构

### 4.1 结构

MultiTableSink 是一个“按表路由 + 可多副本并行写入”的 Sink:
- 内部维护 **TablePath → SeaTunnelSink** 的映射(每张表一个底层 sink)
- 通过 **replicaNum** 为每张表创建多个 writer 副本以提升写入吞吐
- 依赖 catalogTables 提供各表 schema 信息(用于写入/类型转换/DDL 处理)
- 运行时要求底层 `SinkWriter` 支持多表能力（例如实现 `SupportMultiTableSinkWriter`），以提供主键路由信息与多表资源管理能力；不满足该能力的 sink 不适用于 `MultiTableSink`

### 4.2 写入器: 带副本的多表写入

写入器的关键流程:
1. 从输入记录中读取 tableId（`SeaTunnelRow.getTableId()`）
2. 依据该表 writer 声明的副本模式选择一个队列下标（即副本下标 replicaIndex）
3. 将记录投递到对应的 `blockingQueues`，由 `MultiTableWriterRunnable` 工作线程消费并调用底层 writer 写入

注意：记录并非在 `write()` 中同步写入底层 writer，而是先入队、再由工作线程异步写出。队列下标即副本下标。

副本选择需要兼顾两类诉求:
- **顺序性/一致落点**: 对同一主键（或唯一键）相关的记录尽量路由到同一副本，降低乱序与写入冲突风险
- **吞吐量**: 在不破坏顺序性要求的前提下，尽量分散写入压力

在当前 MultiTableSinkWriter 的实现中，先确定目标表，再选择一个队列下标，每条记录只投递一次：
- **只有一个副本**：使用队列 0
- **KEYED**：对 `primaryKey()` 指定的字段值做哈希，稳定映射到某个队列
- **RANDOM**：使用随机策略（`Random.nextInt`）在队列间分配，即使 writer 同时提供了主键
- **该表未登记 writer**：按 `MultiTableFailurePolicy` 处理——或隔离该表并继续写入其他表，或直接抛出异常终止作业

只服务一张表的 writer 中，没有 tableId（或 tableId 未登记）的记录归属唯一那张表，并按该表的模式和键路由，不会因此被随机分配。

这意味着“是否按 rowKind（INSERT/UPDATE/DELETE）切换策略”不是该实现的默认行为；如果需要按 rowKind 细分策略，应以 connector/实现代码为准。

在 checkpoint 边界（两者都先调用 `checkQueueRemain()` 排空队列）:
- prepareCommit: 汇总所有表/所有副本的 CommitInfo，并打包为多表级提交信息
- snapshotState: 快照所有 writer 状态；恢复时必须能通过 SinkIdentifier 将状态路由回正确的(表,副本)

### 4.3 提交器: 多表提交协调

提交器的核心责任是把多表提交信息“拆回每张表”，并委托给对应表的底层 committer:
1. 解析 commitInfos，将其按 TablePath 分组
2. 对每个表调用对应的 SinkCommitter.commit(tableCommitInfos)
3. 汇总失败列表并按框架约定触发重试/回滚

注意事项:
- commit 必须幂等(可能被重试)
- 单表提交失败的处理策略需要明确：是整体失败(保守)还是允许部分表推进(取决于端到端一致性要求)
 - abort/回滚相关的触发点与语义在不同执行引擎中可能不同，不能在文档层面假设一定会对每个子 sink 执行 abort；务必保证整体可重试、commit 幂等

## 5. 副本机制

### 5.1 为什么需要副本?

**问题**: 每张表的单个写入器成为高吞吐量表的瓶颈。

**解决方案**: 每张表多个副本写入器用于并行写入。

| 模式 | 写入形态 | 结果 |
|------|----------|------|
| 无副本 | `orders` 表 `1000` 写入/秒全部落到单个写入器 | 单点写入器成为瓶颈 |
| `replicaNum = 4` | `orders` 表流量平均分散到 `4` 个写入器，每个约 `250` 写入/秒 | 吞吐更平稳，可横向扩展 |

### 5.2 副本配置

```hocon
sink {
  Jdbc {
    url = "..."

    # 多表配置
    multi_table_sink_replica = 4 # 写入器副本数（对所有表生效）
    # Jdbc 按主键路由副本，因此每张表都需要主键（来自表结构或 primary_keys）
  }
}
```

只有当每张表的 writer 都通过 `SupportMultiTableSinkWriter.replicaMode()` 声明了记录如何在副本间分配时，
才允许大于 1 的取值；否则作业会在写入任何记录之前失败，但不早于 Sink 的 save mode（见下文）：

| 副本模式 | 多个副本时的路由 |
|----------|------------------|
| `KEYED` | 按 `primaryKey()` 指定的字段哈希，同一键的所有变更按顺序到达同一副本；没有键时拒绝。`BYTES` 类型的键按数组对象的标识而不是内容哈希，键列为二进制类型的表请只使用一个副本 |
| `RANDOM` | 记录随机分配到副本，只适用于写入结果与写入顺序无关的 writer |
| `UNSUPPORTED`（默认） | 创建或恢复 writer 时拒绝该作业 |

错误信息会给出该选项、取值，以及每张被拒绝的表及其连接器和 writer 类。此类 sink 请设置
`multi_table_sink_replica = 1`。只有一个副本（默认值）时，所有记录都进入队列 0，不需要副本模式。
`multi_table_sink_replica` 的恢复检查对任何取值都会执行：修改该值后，如果会丢失 writer 状态，恢复会失败（见 Sink 通用选项中的该选项）。

该检查在创建或恢复 writer 时执行。全新启动时它在 Sink 的 save mode 之后运行，因此如果使用
`data_save_mode = DROP_DATA` 或 `schema_save_mode = RECREATE_SCHEMA` 这类破坏性的 save mode，作业失败时目标表已经被清空或重建。
提交这类作业之前请先将该选项设置为 1。

### 5.3 副本选择策略

两种策略都在 `[0, blockingQueues.size())` 范围内选择队列下标，完整分支结构参见
`MultiTableSinkWriter.write(SeaTunnelRow)`。

**基于键哈希（`KEYED`，稳定路由）**:

要点:
- 以主键（或业务唯一键）做哈希，将同一键稳定映射到同一副本。对于 `BYTES` 列的 `byte[]` 这类数组键，`hashCode()` 是对象标识哈希，内容相同的两行也可能进入不同队列
- 当前实现: $replica = (hash(pk) \mathbin{\&} \mathrm{Integer.MAX\_VALUE}) \bmod replicaNum$

:::note

这里用 `& Integer.MAX_VALUE` 清除符号位，而不是用 `Math.abs`：`Math.abs(Integer.MIN_VALUE)`
仍返回 `Integer.MIN_VALUE`（负数）。否则当主键哈希恰好为 `Integer.MIN_VALUE` 且副本数不是
2 的幂时会得到负的下标，随后的 `blockingQueues.get(index)` 会抛出
`IndexOutOfBoundsException`。掩码写法无分支，且对任意输入都成立。相关记录见
[#11720](https://github.com/apache/seatunnel/issues/11720)。

:::

**随机（`RANDOM`）**:

要点:
- 只用于声明了 `RANDOM` 的 writer，无法提供稳定落点；只有一个副本时直接使用队列 0
- 使用 `Random.nextInt(blockingQueues.size())` 在副本间扩散压力，但不保证同一键的顺序性
- 不使用 `System.nanoTime() % replicaNum` 之类的写法：`nanoTime()` 可能为负，会产生负下标，原因与上面哈希需要掩码相同

## 6. 多表中的模式管理

### 6.1 独立模式


每张表维护自己的 CatalogTable/Schema:
- 运行时根据 TablePath 查询对应的 schema，用于类型转换与写入
- 不同表之间 schema 互不影响，避免“全局 schema”导致的兼容性冲突

### 6.2 模式演化路由

模式演化需要被路由到“正确的表”，并应用到该表的所有 writer 副本:
1. 从 SchemaChangeEvent 中解析出 TablePath
2. 若当前 writer 不服务该表（`hasSourceMatchedWriter` 返回 false），直接返回，不唤醒队列工作线程
3. 将变更以**屏障（`SchemaChangeBarrier`）**的形式投递到所有 `blockingQueues`
4. 每个工作线程在各自行流的同一位置应用该变更，保证不会有记录跨越 schema 变更乱序写出

注意：模式变更并非直接遍历各副本 writer 同步调用，而是与普通行记录共用同一条队列路径，
以此保证变更与行记录之间的相对顺序。

## 7. 数据流示例

### 7.1 完整流水线

```mermaid
flowchart TD
    source["MySQL CDC 数据源<br/>从 100 张表捕获变更<br/>每行携带 TablePath"]
    row["SeaTunnelRow<br/>tableId = my_db.public.orders<br/>fields = [1, order-001, 99.99]"]
    writer["MultiTableSinkWriter<br/>提取 TablePath<br/>选择副本（主键哈希或随机）<br/>路由到正确写入器"]

    subgraph tables["按表拆分的写入器副本"]
        direction LR
        orders["orders<br/>写入器 0 / 1 / 2 / 3"]
        users["users<br/>写入器 0 / 1"]
        products["products<br/>写入器 0 / 1"]
    end

    sink["PostgreSQL 目标表<br/>orders / users / products"]

    source --> row --> writer
    writer --> orders
    writer --> users
    writer --> products
    orders --> sink
    users --> sink
    products --> sink

    classDef layerBlue fill:#0f1d33,stroke:#5db8e2,stroke-width:2px,color:#f8fbff;
    classDef layerCyan fill:#0c2530,stroke:#2dd4bf,stroke-width:2px,color:#f8fbff;
    classDef layerPurple fill:#1f1a34,stroke:#8d7cf6,stroke-width:2px,color:#f8fbff;

    class source,row layerBlue;
    class writer layerCyan;
    class orders,users,products,sink layerPurple;
    style tables fill:#081425,stroke:#5db8e2,stroke-width:1.5px,color:#f8fbff;
    linkStyle default stroke:#5db8e2,stroke-width:2px;
```

### 7.2 写入流程

```mermaid
sequenceDiagram
    participant Source as MySQL CDC
    participant Writer as MultiTableSinkWriter
    participant OrderWriter as Order 写入器 (副本 0)
    participant UserWriter as User 写入器 (副本 0)
    participant PG as PostgreSQL

    Source->>Writer: Row(tableId="orders", data=[...])
    Writer->>Writer: Extract TablePath("orders")
    Writer->>Writer: Select replica (pk-hash / random) → 0
    Writer->>OrderWriter: write(row)
    OrderWriter->>PG: write

    Source->>Writer: Row(tableId="users", data=[...])
    Writer->>Writer: Extract TablePath("users")
    Writer->>Writer: Select replica (pk-hash / random) → 0
    Writer->>UserWriter: write(row)
    UserWriter->>PG: write
```

### 7.3 检查点流程

```mermaid
sequenceDiagram
    participant CP as CheckpointCoordinator
    participant Writer as MultiTableSinkWriter
    participant W1 as Order 写入器 0
    participant W2 as Order 写入器 1
    participant W3 as User 写入器 0

    CP->>Writer: triggerBarrier(checkpointId)

    Writer->>W1: prepareCommit()
    W1-->>Writer: CommitInfo(orders, replica=0)

    Writer->>W2: prepareCommit()
    W2-->>Writer: CommitInfo(orders, replica=1)

    Writer->>W3: prepareCommit()
    W3-->>Writer: CommitInfo(users, replica=0)

    Writer->>CP: ACK([CommitInfo1, CommitInfo2, CommitInfo3])
```

## 8. 性能优化

### 8.1 副本大小设置

**经验法则**:
```
replicaNum = ceil(表写入速率 / 单个写入器吞吐量)

示例:
  orders: 10,000 写入/秒
  单个写入器: 2,500 写入/秒
  replicaNum = ceil(10,000 / 2,500) = 4
```

### 8.2 表特定副本

优化思路:
- 不同表的写入速率差异很大时，理想情况下应允许按表配置不同的副本数
- 但在当前实现中，`multi_table_sink_replica` 是对所有表生效的全局配置；如果需要“按表覆盖”，需要 connector/框架层提供额外能力

### 8.3 批量写入

优化思路:
- 为每个 (TablePath, replicaIndex) 维护独立缓冲区，避免不同表/不同副本相互干扰
- 达到 batch-size 或超时阈值时触发 flush，将外部系统交互开销摊薄
- 需要关注内存上限：多表 × 多副本 × 批次缓存会放大峰值占用

## 9. 监控和可观测性

### 9.1 关键指标

多表场景下建议至少具备以下维度的可观测性（具体指标命名以 connector/引擎实现为准）：

- 按 `tableId` 维度的写入条数/字节数/延迟
- 按（表，副本）维度的写入分布与队列堆积情况（用于判断是否存在热点）
- 全局维度的表数量、writer 数量、整体吞吐与失败重试次数

### 9.2 监控仪表板

```
多表作业: mysql-to-postgres

表: 100
写入器: 250 (平均每张表 2.5 个副本)
吞吐量: 50,000 记录/秒

按吞吐量排名的表:
  1. orders: 15,000 记录/秒 (4 个副本)
  2. events: 10,000 记录/秒 (4 个副本)
  3. users: 5,000 记录/秒 (2 个副本)
  ...

副本分布:
  orders:
    副本 0: 3,750 记录/秒 (25%)
    副本 1: 3,800 记录/秒 (25.3%)
    副本 2: 3,700 记录/秒 (24.7%)
    副本 3: 3,750 记录/秒 (25%)
```

## 10. 最佳实践

### 10.1 表选择

**使用正则表达式模式**:
```hocon
source {
  MySQL-CDC {
    # 包含特定模式
    table-name = "order_.*|user_.*"
  }
}
```

### 10.2 副本配置

**保守开始**:
```hocon
sink {
  Jdbc {
    # 从 1 个副本开始,如果出现瓶颈则增加
    multi_table_sink_replica = 1
  }
}
```

**监控和调优**:

如果单副本写入成为瓶颈（例如写入延迟持续升高、队列堆积明显），可逐步增加 `multi_table_sink_replica` 并结合目标端能力评估收益。只有 writer 声明了副本模式的 Sink 才接受大于 1 的取值，目前即每张表都有主键（来自表结构或 `primary_keys`）、且未开启 `is_exactly_once` 的 Jdbc；其他 Sink 请保持为 1。

### 10.3 模式管理

**预创建目标表**:
```sql
-- 更好: 预创建所有目标表
CREATE TABLE orders (...);
CREATE TABLE users (...);
CREATE TABLE products (...);
```

**谨慎启用自动创建**:
```hocon
sink {
  Jdbc {
    # 作业启动阶段：若表不存在则创建（用于首次建表）
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"

    # 说明：运行时 schema 变更由 CDC source 的 `schema-changes.enabled` 控制；
    # 是否能自动应用新增/删除列等变更取决于 JDBC 方言与目标端能力。
  }
}
```

### 10.4 异常表隔离

对于多表任务，可以在 `env` 中开启框架级异常表隔离：

```hocon
env {
  multi_table {
    failure_policy = "CONTINUE_OTHER_TABLES"
  }
}
```

启用后：

- 启动阶段的表发现、sink 初始化、save mode 处理，以及 `MultiTableSink` 运行期写入失败，会按表打印 `table`、`phase`、`plugin`、`exception`、`reason`
- 健康表继续运行，异常表被隔离，不再拖垮其余表
- Batch 作业只要出现失败表，最终状态仍为 `FAILED`
- Streaming 作业只要还有健康表，会继续保持运行

该配置不处理共享故障，例如 source 连接中断、checkpoint 协调失败、插件加载失败或 OOM；这类异常仍会导致整个作业失败。

## 11. 限制与注意事项

### 11.1 当前限制

**并行度共享**：
- 所有表共享同一并行度
- 无法为每张表单独设置并行度

**副本数固定**：
- 所有表使用相同的副本数
- 高吞吐表和低吞吐表被同等对待

**内存开销**：
- 每个写入器维护独立的缓冲区
- 100 张表 × 4 个副本 = 内存中 400 个写入器

### 11.2 应对方法

**高吞吐表**：
```hocon
# 方案一：为热点表拆分独立作业
job-1 { source { table-name = "orders" } } # 独立作业

job-2 { source { table-name = "user_.*|product_.*" } } # 其余表
```

**内存优化**：
```hocon
# 减小每个写入器的缓冲区
sink {
  JDBC {
    batch-size = 500 # 更小的批次
  }
}
```

## 12. 后续增强

### 12.1 动态副本

当前的 `multi_table_sink_replica` 参数不支持按表覆盖副本数（它对所有表生效）。如果需要按表设置副本数，
还需要额外的 connector/框架能力支持。

### 12.2 自适应副本

```java
// 根据吞吐量自动调整副本数
if (table.getWriteRate() > threshold) {
    increaseReplicas(table);
} else if (table.getWriteRate() < lowThreshold) {
    decreaseReplicas(table);
}
```

## 13. 相关资源

- [CatalogTable 和元数据](../api-design/catalog-table.md)
- [目标端架构](../api-design/sink-architecture.md)
- [DAG 执行](../engine/dag-execution.md)
- [模式演化](../../introduction/configuration/schema-evolution.md)

## 14. 参考资料

### 关键源码文件

- [MultiTableSink.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/multitablesink/MultiTableSink.java)
- [SinkIdentifier.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/multitablesink/SinkIdentifier.java)
- [TablePath.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/table/catalog/TablePath.java)

### 示例实现

- MySQL CDC Source：`seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/`
- JDBC Sink：`seatunnel-connectors-v2/connector-jdbc/`

如需进一步了解 Schema、Sink 语义与 DAG 执行，请从“相关资源”章节继续阅读。
