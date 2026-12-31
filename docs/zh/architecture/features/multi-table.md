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
    # Capture all tables in database
    database-name = "my_db"
    table-name = ".*" # Regex: all tables
  }
}

sink {
  JDBC {
    # Write to PostgreSQL
    url = "jdbc:postgresql://..."
  }
}
```

**多表 CDC**:
```hocon
source {
  MySQL-CDC {
    table-name = "order_.*|user_.*|product_.*" # Multiple table patterns
  }
}

sink {
  Elasticsearch {
    # Different indices per table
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

```java
public class TablePath implements Serializable {
    private final String databaseName;
    private final String schemaName;
    private final String tableName;

    // Unique string representation
    public String getFullName() {
        return String.join(".", databaseName, schemaName, tableName);
    }
}
```

**示例**:

```java
TablePath orderTable = TablePath.of("my_db", "public", "orders");
TablePath userTable = TablePath.of("my_db", "public", "users");
```

对应的表路径:

- my_db.public.orders
- my_db.public.users

### 2.2 SeaTunnelRow 带 TableId

记录携带表标识用于路由。

多表场景中，一条记录除了字段本身，还必须携带:
- **tableId**: 表标识(通常是 TablePath 的序列化形式)
- **rowKind**: 变更类型(INSERT/UPDATE/DELETE 等)

路由侧通过 tableId 还原出 TablePath，再决定写入到哪个目标表/索引。

```java
public class SeaTunnelRow {
    private final String tableId; // TablePath serialized
    private final SeaTunnelRowKind rowKind; // INSERT, UPDATE, DELETE
    private final Object[] fields;

    public TablePath getTablePath() {
        return TablePath.deserialize(tableId);
    }
}
```

### 2.3 SinkIdentifier

目标端写入器的唯一标识符(表 + 副本索引)。

SinkIdentifier 的作用是把“写入目标”精确到:
- **表标识**: TablePath/TableIdentifier
- **副本索引**: index(用于同一张表的多 writer 副本并行写入)

```java
public class SinkIdentifier implements Serializable {
    private final TableIdentifier tableIdentifier;
    private final int index; // Replica index

    // For multi-table: one identifier per table per replica
    // Example: (orders, 0), (orders, 1), (users, 0), (users, 1)
}
```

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

```java
public class MultiTableSink<IN, StateT, CommitInfoT, AggregatedCommitInfoT>
    implements SeaTunnelSink<IN, StateT, CommitInfoT, AggregatedCommitInfoT> {

    // Underlying sinks (one per table)
    private final Map<TablePath, SeaTunnelSink> sinks;

    // Number of writer replicas per table
    private final int replicaNum;

    // Input catalog tables
    private final List<CatalogTable> catalogTables;
}
```

- 内部维护 **TablePath → SeaTunnelSink** 的映射(每张表一个底层 sink)
- 通过 **replicaNum** 为每张表创建多个 writer 副本以提升写入吞吐
- 依赖 catalogTables 提供各表 schema 信息(用于写入/类型转换/DDL 处理)
- 运行时要求底层 `SinkWriter` 支持多表能力（例如实现 `SupportMultiTableSinkWriter`），以提供主键路由信息与多表资源管理能力；不满足该能力的 sink 不适用于 `MultiTableSink`

### 4.2 写入器: 带副本的多表写入

写入器的关键流程:
1. 从输入记录中读取 tableId（`SeaTunnelRow.getTableId()`）
2. 依据该表登记的主键字段信息选择一个队列下标（即副本下标 replicaIndex）
3. 将记录投递到对应的 `blockingQueues`，由 `MultiTableWriterRunnable` 工作线程消费并调用底层 writer 写入

注意：记录并非在 `write()` 中同步写入底层 writer，而是先入队、再由工作线程异步写出。队列下标即副本下标。

下面的代码保留了真实的类名、字段名和方法名，便于与
`seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/multitablesink/MultiTableSinkWriter.java`
对照阅读。它做了**简化**：schema 变更短路、隔离检查、重试与异常包装等逻辑均已省略，并非源码的完整拷贝。

```java
public class MultiTableSinkWriter
        implements SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState>,
                SupportSchemaEvolutionSinkWriter {

    // Sub-writers, keyed by (table identifier, replica index)
    private final Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters;

    // Primary-key field index per table id. An empty Optional means "table has no
    // primary key"; a missing key means "no sub-writer is registered for this table".
    private final ConcurrentMap<String, Optional<Integer>> sinkPrimaryKeys;

    // One queue per writer thread. The queue index is the replica index.
    private final List<BlockingQueue<MultiTableWriterRunnable.QueueElement>> blockingQueues;

    // Sub-writers grouped by queue index; each runnable owns exactly one group
    private final List<ConcurrentMap<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>>>
            sinkWritersWithIndex;

    private final List<MultiTableWriterRunnable> runnable;
    private final Random random = new Random();
    private final MultiTableFailurePolicy failurePolicy;

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        ensureQueueWorkersSubmitted();
        subSinkErrorCheck();

        // 1. Rows carry the table id, not a TablePath
        String tableId = element.getTableId();
        Optional<Integer> primaryKey = tableId == null ? null : sinkPrimaryKeys.get(tableId);

        if ((primaryKey == null && sinkPrimaryKeys.size() == 1)
                || (primaryKey != null && !primaryKey.isPresent())) {
            // 2a. No primary key to route on: spread rows across queues.
            //     No per-key ordering guarantee.
            int index = random.nextInt(blockingQueues.size());
            offerRowElement(index, element);

        } else if (primaryKey == null) {
            // 2b. No sub-writer registered for this table. Quarantine it and keep the
            //     other tables running, or fail the job, per the failure policy.
            if (failurePolicy.continueOtherTables()) {
                handleTableFailure(tableId, MultiTableFailurePhase.RUNTIME_WRITE, ...);
                return;
            }
            throw new RuntimeException("multi table sink can not write table: " + tableId);

        } else {
            // 2c. Primary key present: route by its hash so equal keys always reach the
            //     same queue, which is what preserves per-key ordering.
            Object object = element.getField(primaryKey.get());
            int index = 0;
            if (object != null) {
                // Clear the sign bit rather than using Math.abs: Math.abs(Integer.MIN_VALUE)
                // returns Integer.MIN_VALUE unchanged, which would yield a negative index.
                index = (object.hashCode() & Integer.MAX_VALUE) % blockingQueues.size();
            }
            offerRowElement(index, element);
        }
    }
}
```

副本选择需要兼顾两类诉求:
- **顺序性/一致落点**: 对同一主键（或唯一键）相关的记录尽量路由到同一副本，降低乱序与写入冲突风险
- **吞吐量**: 在不破坏顺序性要求的前提下，尽量分散写入压力

在当前 MultiTableSinkWriter 的实现中，副本选择分为三个分支：
- **有主键**：对主键字段值做哈希，稳定映射到某个队列
- **无主键**：使用随机策略（`Random.nextInt`）在队列间分配
- **该表未登记 writer**：按 `MultiTableFailurePolicy` 处理——或隔离该表并继续写入其他表，或直接抛出异常终止作业

这意味着“是否按 rowKind（INSERT/UPDATE/DELETE）切换策略”不是该实现的默认行为；如果需要按 rowKind 细分策略，应以 connector/实现代码为准。

因为记录是先入队再异步写出，checkpoint 相关方法必须先排空队列：`prepareCommit(long)` 与 `snapshotState(long)` 都以 `checkQueueRemain()` 开头，随后在持有对应 `MultiTableWriterRunnable` 锁的情况下对每个子 writer 调用相应方法；两者真实的方法体以并行任务提交、按表重试与失败策略处理为主，此处不再完整展示。

- prepareCommit: 汇总所有表/所有副本的 CommitInfo，并打包为多表级提交信息
- snapshotState: 快照所有 writer 状态；恢复时必须能通过 SinkIdentifier 将状态路由回正确的(表,副本)

### 4.3 提交器: 多表提交协调

提交器的核心责任是把多表提交信息“拆回每张表”，并委托给对应表的底层 committer:
1. 解析 commitInfos，将其按 TablePath 分组
2. 对每个表调用对应的 SinkCommitter.commit(tableCommitInfos)
3. 汇总失败列表并按框架约定触发重试/回滚

```java
public class MultiTableSinkCommitter<CommitInfoT>
    implements SinkCommitter<CommitInfoT> {

    // Committers per table
    private final Map<TablePath, SinkCommitter<CommitInfoT>> committers;

    @Override
    public List<CommitInfoT> commit(List<CommitInfoT> commitInfos) throws IOException {
        List<CommitInfoT> failed = new ArrayList<>();

        // Group commit infos by table
        Map<TablePath, List<CommitInfoT>> groupedInfos = groupByTable(commitInfos);

        // Commit per table
        for (Map.Entry<TablePath, List<CommitInfoT>> entry : groupedInfos.entrySet()) {
            TablePath tablePath = entry.getKey();
            List<CommitInfoT> tableCommitInfos = entry.getValue();

            SinkCommitter<CommitInfoT> committer = committers.get(tablePath);

            // Commit for this table
            List<CommitInfoT> tableFailed = committer.commit(tableCommitInfos);
            failed.addAll(tableFailed);
        }

        return failed;
    }

    private Map<TablePath, List<CommitInfoT>> groupByTable(List<CommitInfoT> commitInfos) {
        Map<TablePath, List<CommitInfoT>> grouped = new HashMap<>();

        for (CommitInfoT commitInfo : commitInfos) {
            TablePath tablePath = extractTablePath(commitInfo);
            grouped.computeIfAbsent(tablePath, k -> new ArrayList<>()).add(commitInfo);
        }

        return grouped;
    }
}
```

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
  JDBC {
    url = "..."

    # Multi-table configuration
    multi_table_sink_replica = 4 # replicas per table (applies to all tables)
  }
}
```

### 5.3 副本选择策略

两种策略都在 `[0, blockingQueues.size())` 范围内选择队列下标，完整分支结构参见
`MultiTableSinkWriter.write(SeaTunnelRow)`。

**基于主键哈希（稳定路由）** — 同一个键始终落到同一个队列，这正是为该键保序的关键:

```java
int index = (object.hashCode() & Integer.MAX_VALUE) % blockingQueues.size();
```

要点:
- 以主键（或业务唯一键）做哈希，将同一键稳定映射到同一副本

:::note

这里用 `& Integer.MAX_VALUE` 清除符号位，而不是用 `Math.abs`：`Math.abs(Integer.MIN_VALUE)`
仍返回 `Integer.MIN_VALUE`（负数）。否则当主键哈希恰好为 `Integer.MIN_VALUE` 且副本数不是
2 的幂时会得到负的下标，随后的 `blockingQueues.get(index)` 会抛出
`IndexOutOfBoundsException`。掩码写法无分支，且对任意输入都成立。相关记录见
[#11720](https://github.com/apache/seatunnel/issues/11720)。

:::

**随机（无主键兜底）** — 分散负载，但不提供稳定的路由保证:

```java
int index = random.nextInt(blockingQueues.size());
```

要点:
- 当记录缺少主键字段信息时，无法提供稳定落点
- 使用 `random.nextInt(bound)` 在副本间扩散压力，但不使用 `System.nanoTime() % n` 之类由时间推导的写法：`System.nanoTime()` 可能为负，会产生负下标，原因与上面哈希需要掩码相同

## 6. 多表中的模式管理

### 6.1 独立模式

每张表维护自己的 CatalogTable/Schema:

```java
public class MultiTableSink {
    // Schema per table
    private final Map<TablePath, CatalogTable> catalogTables;

    public CatalogTable getCatalogTable(TablePath tablePath) {
        return catalogTables.get(tablePath);
    }
}
```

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

下面的代码保留了真实的类名与方法名（做了简化，省略失败收集与入队后的错误复查）:

```java
public class MultiTableSinkWriter implements SupportSchemaEvolutionSinkWriter {

    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        subSinkErrorCheck();

        // Events for tables this writer does not serve return immediately,
        // without waking the queue workers.
        if (!hasSourceMatchedWriter(event)) {
            return;
        }

        ensureQueueWorkersSubmitted();
        subSinkErrorCheck();
        enqueueSchemaChangeBarrier(event);
    }

    private void enqueueSchemaChangeBarrier(SchemaChangeEvent event) throws IOException {
        // One barrier shared by all workers; it releases once every worker has arrived.
        SchemaChangeBarrier barrier =
                new SchemaChangeBarrier(
                        event,
                        runnable.size(),
                        e -> dispatchSchemaChangeToTargets(e, schemaChangeFailures));

        for (BlockingQueue<MultiTableWriterRunnable.QueueElement> queue : blockingQueues) {
            offerQueueElement(queue, MultiTableWriterRunnable.schemaChangeRequest(barrier));
        }
    }
}
```

## 7. 数据流示例

### 7.1 完整流水线

```mermaid
flowchart TD
    source["MySQL CDC Source<br/>Capture changes from many tables<br/>Tag each row with TablePath"]
    row["SeaTunnelRow<br/>tableId = my_db.public.orders<br/>fields = [1, order-001, 99.99]"]
    writer["MultiTableSinkWriter<br/>Extract TablePath<br/>Select replica by hash or random<br/>Route to the correct writer"]
    orders["orders writers<br/>Writer 0 / 1 / 2 / 3"]
    users["users writers<br/>Writer 0 / 1"]
    products["products writers<br/>Writer 0 / 1"]
    pgOrders["PostgreSQL orders"]
    pgUsers["PostgreSQL users"]
    pgProducts["PostgreSQL products"]

    source --> row --> writer
    writer --> orders --> pgOrders
    writer --> users --> pgUsers
    writer --> products --> pgProducts

    classDef layerBlue fill:#0f1d33,stroke:#5db8e2,stroke-width:2px,color:#f8fbff;
    classDef layerCyan fill:#0c2530,stroke:#2dd4bf,stroke-width:2px,color:#f8fbff;
    classDef layerPurple fill:#1f1a34,stroke:#8d7cf6,stroke-width:2px,color:#f8fbff;

    class source,row layerBlue;
    class writer,orders,users,products layerCyan;
    class pgOrders,pgUsers,pgProducts layerPurple;
    linkStyle default stroke:#5db8e2,stroke-width:2px;
```

### 7.2 写入流程

```mermaid
sequenceDiagram
    participant Source as MySQL CDC
    participant Writer as MultiTableSinkWriter
    participant OrderWriter as Order Writer (Replica 0)
    participant UserWriter as User Writer (Replica 0)
    participant PG as PostgreSQL

    Source->>Writer: Row(tableId="orders", data=[...])
    Writer->>Writer: Extract TablePath("orders")
    Writer->>Writer: Select replica (hash) → 0
    Writer->>OrderWriter: write(row)
    OrderWriter->>PG: INSERT INTO orders ...

    Source->>Writer: Row(tableId="users", data=[...])
    Writer->>Writer: Extract TablePath("users")
    Writer->>Writer: Select replica (hash) → 0
    Writer->>UserWriter: write(row)
    UserWriter->>PG: INSERT INTO users ...
```

### 7.3 检查点流程

```mermaid
sequenceDiagram
    participant CP as CheckpointCoordinator
    participant Writer as MultiTableSinkWriter
    participant W1 as Order Writer 0
    participant W2 as Order Writer 1
    participant W3 as User Writer 0

    CP->>Writer: triggerBarrier(checkpointId)

    Writer->>W1: prepareCommit(checkpointId)
    W1-->>Writer: CommitInfo(orders, replica=0)

    Writer->>W2: prepareCommit(checkpointId)
    W2-->>Writer: CommitInfo(orders, replica=1)

    Writer->>W3: prepareCommit(checkpointId)
    W3-->>Writer: CommitInfo(users, replica=0)

    Writer->>CP: ACK([CommitInfo1, CommitInfo2, CommitInfo3])
```

## 8. 性能优化

### 8.1 副本大小设置

**经验法则**:
使用以下容量估算方法:

- `replicaNum = ceil(表写入速率 / 单个写入器吞吐量)`
- 示例: 若 `orders` 的写入速率为 `10,000 写入/秒`，单个写入器可承受 `2,500 写入/秒`，则选择 `replicaNum = 4`

### 8.2 表特定副本

```java
// Future enhancement: different replicas per table
Map<TablePath, Integer> replicaConfig = Map.of(
    TablePath.of("orders"), 4,      // High-throughput table
    TablePath.of("users"), 2,       // Medium-throughput
    TablePath.of("config"), 1       // Low-throughput
);
```

优化思路:
- 不同表的写入速率差异很大时，理想情况下应允许按表配置不同的副本数
- 但在当前实现中，`multi_table_sink_replica` 是对所有表生效的全局配置；如果需要“按表覆盖”，需要 connector/框架层提供额外能力

### 8.3 批量写入

```java
public class MultiTableSinkWriter {
    private final Map<SinkIdentifier, List<SeaTunnelRow>> buffers;
    private static final int BATCH_SIZE = 1000;

    @Override
    public void write(SeaTunnelRow row) {
        SinkIdentifier identifier = selectWriter(row);

        List<SeaTunnelRow> buffer = buffers.computeIfAbsent(
            identifier,
            k -> new ArrayList<>()
        );

        buffer.add(row);

        if (buffer.size() >= BATCH_SIZE) {
            flushBuffer(identifier, buffer);
        }
    }
}
```

优化思路:
- 为每个 (TablePath, replicaIndex) 维护独立缓冲区，避免不同表/不同副本相互干扰
- 达到 batch-size 或超时阈值时触发 flush，将外部系统交互开销摊薄
- 需要关注内存上限：多表 × 多副本 × 批次缓存会放大峰值占用

## 9. 监控和可观测性

### 9.1 关键指标

**按表指标**:
- `table.{tableName}.records_written`: 每张表写入的记录数
- `table.{tableName}.bytes_written`: 每张表写入的字节数
- `table.{tableName}.write_latency`: 每张表的写入延迟

**按副本指标**:
- `table.{tableName}.replica.{index}.records`: 每个副本写入的记录数
- `table.{tableName}.replica.{index}.utilization`: 副本利用率

**全局指标**:
- `multitable.tables.total`: 表总数
- `multitable.writers.total`: writer 总数（表数 × 副本数）
- `multitable.throughput`: 聚合吞吐量

### 9.2 监控仪表板

```
Multi-Table Job: mysql-to-postgres

Tables: 100
Writers: 250 (avg 2.5 replicas per table)
Throughput: 50,000 records/sec

Top Tables by Throughput:
  1. orders: 15,000 rec/sec (4 replicas)
  2. events: 10,000 rec/sec (4 replicas)
  3. users: 5,000 rec/sec (2 replicas)
  ...

Replica Distribution:
  orders:
    Replica 0: 3,750 rec/sec (25%)
    Replica 1: 3,800 rec/sec (25.3%)
    Replica 2: 3,700 rec/sec (24.7%)
    Replica 3: 3,750 rec/sec (25%)
```

## 10. 最佳实践

### 10.1 表选择

表的包含/排除模式由具体 connector 决定，支持的配置项名称与格式请参考对应 Source connector 的文档。

### 10.2 副本配置

**保守开始**:
```hocon
sink {
  JDBC {
    # Start with 1 replica, increase if bottleneck
    multi_table_sink_replica = 1
  }
}
```

**监控和调优**:
```bash
# Check if single replica is bottleneck
# If write latency high → increase replicas
multi_table_sink_replica = 2  # Double capacity
```

如果单副本写入成为瓶颈（例如写入延迟持续升高、队列堆积明显），可逐步增加 `multi_table_sink_replica` 并结合目标端能力评估收益。

### 10.3 模式管理

**预创建目标表**:
```sql
-- Better: pre-create all target tables
CREATE TABLE orders (...);
CREATE TABLE users (...);
CREATE TABLE products (...);
```

**谨慎启用自动创建**:
```hocon
sink {
  JDBC {
    # Auto-create missing tables
    schema-evolution {
      enabled = true
      auto-create-table = true
    }
  }
}
```

### 10.4 异常表隔离

错误容忍与重试策略通常由具体 connector 决定。除非相关配置项由你所使用的 connector 定义，否则请不要依赖未经文档说明的 `multi-table.*` 配置项。

SeaTunnel 同时为多表作业提供了框架级的失败策略，可在 `env` 中开启:

```hocon
env {
  multi_table {
    failure_policy = "CONTINUE_OTHER_TABLES"
  }
}
```

当 `failure_policy` 设置为 `CONTINUE_OTHER_TABLES` 时:

- 启动阶段的表发现、sink 初始化、save mode 处理，以及 `MultiTableSink` 运行期写入失败，会按表记录并打印 `table`、`phase`、`plugin`、`exception` 与汇总后的 `reason`
- 健康表继续运行，异常表被隔离，不再拖垮其余表
- Batch 作业只要有表被隔离，最终状态仍为 `FAILED`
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
# Option 1: Separate job for hot tables
job-1 { source { table-name = "orders" } } # Dedicated job

job-2 { source { table-name = "user_.*|product_.*" } } # Rest
```

**内存优化**：
```hocon
# Reduce buffer size per writer
sink {
  JDBC {
    batch-size = 500 # Smaller batches
  }
}
```

## 12. 后续增强

### 12.1 动态副本

当前的 `multi_table_sink_replica` 参数不支持按表覆盖副本数（它对所有表生效）。如果需要按表设置副本数，
还需要额外的 connector/框架能力支持。

### 12.2 自适应副本

```java
// Auto-adjust replicas based on throughput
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
