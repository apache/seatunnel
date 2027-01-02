---
sidebar_position: 3
title: 数据写入 Sink 架构
---

# 数据写入 Sink 架构

## 1. 概述

### 1.1 问题背景

在分布式环境中向外部系统写入数据面临关键挑战：

- **精确一次保证**：如何确保每条记录精确写入一次，而不是零次或多次？
- **事务一致性**：如何在多个并行写入器之间原子性地提交写入操作？
- **容错**：如何从失败中恢复而不丢失数据或产生重复？
- **反压**：如何处理慢速数据 Sink 而不使系统过载？
- **幂等性**：如何使重试操作安全？

### 1.2 设计目标

SeaTunnel 的 Sink API 旨在：

1. **提供可验证的一致性语义**：在外部 Sink 支持事务/幂等提交的前提下，通过检查点边界 + 两阶段提交（2PC）实现 exactly-once
2. **支持并行写入**：通过多个写入器实例扩展吞吐量
3. **启用全局协调**：协调分布式写入器之间的提交
4. **确保容错**：从失败中恢复而不产生数据不一致
5. **提供灵活性**：支持多种提交策略（单 Writer 提交、聚合提交、无提交器）

### 1.3 适用场景

- 事务性数据库（JDBC 与 XA 事务）
- 消息队列（Kafka 事务）
- 文件系统（原子文件重命名）
- 数据湖（Iceberg、Hudi、Delta Lake 与表事务）
- 搜索引擎（Elasticsearch 与版本控制）

## 2. 架构设计

### 2.1 整体架构

```mermaid
flowchart LR
    subgraph worker["TaskExecutionService (Worker Side)"]
        writer["SinkWriter&lt;IN, CommitInfoT, StateT&gt;<br/>Receive upstream records<br/>Buffer and write data<br/>Emit CommitInfo at checkpoint boundary<br/>Snapshot writer state"]
        committer["SinkCommitter&lt;CommitInfoT&gt; (Optional)<br/>Created by createCommitter()<br/>Triggered after checkpoint success<br/>Commit each writer change independently"]
    end

    subgraph coordinator["Coordinator Side (aggregated commit only)"]
        aggregatedTask["SinkAggregatedCommitterTask (Optional)<br/>Collect commit infos from writers<br/>Run single coordinator-side commit"]
        aggregated["SinkAggregatedCommitter&lt;CommitInfoT, AggregatedCommitInfoT&gt; (Optional)<br/>Aggregate writer commit infos<br/>Perform one global commit"]
    end

    sink["External Data Sink<br/>Database / File / Message Queue"]

    writer -- "worker-local commit path" --> committer
    committer --> sink
    writer -. "aggregated commit path" .-> aggregatedTask
    aggregatedTask --> aggregated
    aggregated --> sink

    classDef layerBlue fill:#0f1d33,stroke:#5db8e2,stroke-width:2px,color:#f8fbff;
    classDef layerCyan fill:#0c2530,stroke:#2dd4bf,stroke-width:2px,color:#f8fbff;
    classDef layerPurple fill:#1f1a34,stroke:#8d7cf6,stroke-width:2px,color:#f8fbff;

    class worker,coordinator layerBlue;
    class writer,committer layerCyan;
    class aggregatedTask,aggregated,sink layerPurple;
    linkStyle default stroke:#5db8e2,stroke-width:2px;
```

### 2.2 核心组件

#### SeaTunnelSink（工厂接口）

作为创建写入器和提交器的工厂的顶层接口。

```java
public interface SeaTunnelSink<IN, StateT, CommitInfoT, AggregatedCommitInfoT>
    extends Serializable,
        PluginIdentifierInterface, // requires String getPluginName()
        SeaTunnelPluginLifeCycle,
        SeaTunnelJobAware {

    /**
     * Create SinkWriter (called on worker)
     */
    SinkWriter<IN, CommitInfoT, StateT> createWriter(SinkWriter.Context context)
        throws IOException;

    /**
     * Restore SinkWriter from checkpoint (called on worker)
     */
    default SinkWriter<IN, CommitInfoT, StateT> restoreWriter(
        SinkWriter.Context context,
        List<StateT> states) throws IOException {
        return createWriter(context);
    }

    /**
     * Serializer for writer state (optional).
     */
    default Optional<Serializer<StateT>> getWriterStateSerializer() {
        return Optional.empty();
    }

    /**
     * Create SinkCommitter (optional, trigger location depends on execution engine)
     */
    default Optional<SinkCommitter<CommitInfoT>> createCommitter() throws IOException {
        return Optional.empty();
    }

    /**
     * Serializer for commit info (optional).
     */
    default Optional<Serializer<CommitInfoT>> getCommitInfoSerializer() {
        return Optional.empty();
    }

    /**
     * Create SinkAggregatedCommitter (optional).
     */
    default Optional<SinkAggregatedCommitter<CommitInfoT, AggregatedCommitInfoT>>
        createAggregatedCommitter() throws IOException {
        return Optional.empty();
    }

    /**
     * Serializer for aggregated commit info (optional).
     */
    default Optional<Serializer<AggregatedCommitInfoT>> getAggregatedCommitInfoSerializer() {
        return Optional.empty();
    }

    /**
     * Get input schema.
     */
    default Optional<CatalogTable> getWriteCatalogTable() {
        return Optional.empty();
    }
}
```

**契约要点（概念级）**：
- 创建 writer：在工作节点（Task）侧创建 `SinkWriter`，负责接收记录并写入
- 恢复 writer：在 failover 后用 checkpoint 中的 writerState 恢复未完成写入
- 创建 committer（可选）：当数据 Sink 需要两阶段提交时使用。它负责在 checkpoint 成功后提交 `prepareCommit(checkpointId)` 产生的提交信息；运行位置取决于执行引擎实现（例如在 SeaTunnel Engine 中由 Sink 任务在 `notifyCheckpointComplete` 回调中触发）
- 创建 aggregated committer（可选）：当外部系统需要“全局单点提交”（如表级提交/单次元数据提交）时使用。该提交器按单线程语义执行，通常与 committer 二选一；如果同时提供两者，需要确保语义不会重复提交/发生冲突
- 描述写入 schema：通过 `CatalogTable` 明确输入字段、投影与类型约束

这组工厂方法的核心目的是把“写入（数据面）”与“提交（控制面）”解耦，使得 checkpoint 成为全局一致性边界。

**关键设计点**：
- 写入器始终是必需的（执行实际的数据写入）
- SinkCommitter 与 SinkAggregatedCommitter 是两种可选的提交策略
- 在 SeaTunnel Engine 中，SinkCommitter 运行在 Worker 侧，而聚合提交则使用协调侧的 `SinkAggregatedCommitterTask`
- 两阶段提交扩展点：写入器（必需）+（committer 或 aggregated committer，按需求选择）
- committer 与 aggregated committer 在很多场景下应视为互斥选项：前者提交每个 writer 的变更，后者先聚合再做一次全局提交

### 2.3 交互流程

#### 正常写入流程（带两阶段提交）

```mermaid
sequenceDiagram
    participant CP as CheckpointCoordinator
    participant Writer1 as SinkWriter 1
    participant Writer2 as SinkWriter 2
    participant Committer as SinkCommitter
    participant Sink as External Sink

    Writer1->>Writer1: write(record)
    Writer2->>Writer2: write(record)

    CP->>Writer1: triggerBarrier(checkpointId)
    CP->>Writer2: triggerBarrier(checkpointId)

    Writer1->>Writer1: prepareCommit(checkpointId)
    Writer1->>CP: ack(commitInfo1)
    Writer2->>Writer2: prepareCommit(checkpointId)
    Writer2->>CP: ack(commitInfo2)

    CP->>CP: All writers acked
    CP->>CP: Persist checkpoint

    CP->>Committer: commit([commitInfo1, commitInfo2])
    Committer->>Sink: Commit writer1 changes
    Committer->>Sink: Commit writer2 changes
    Committer->>CP: ack()

    Note over Writer1,Writer2: Framework may notify checkpoint completion for cleanup (engine-dependent)
```

#### 失败和重试流程

```mermaid
sequenceDiagram
    participant CP as CheckpointCoordinator
    participant Writer as SinkWriter
    participant Committer as SinkCommitter
    participant Sink as External Sink

    Writer->>Writer: prepareCommit(checkpointId)
    Writer->>CP: ack(commitInfo)

    CP->>Writer: [Failure - writer crashes]

    CP->>CP: Checkpoint fails
    CP->>CP: Restore from previous checkpoint

    CP->>Writer: restoreWriter(previousState)
    Writer->>Writer: Replay records from checkpoint

    Writer->>Writer: prepareCommit(checkpointId)
    Writer->>CP: ack(commitInfo)

    CP->>Committer: commit([commitInfo])
    Committer->>Sink: Commit (idempotent)
    Committer-->>Sink: [Commit fails due to network]
    Committer->>Committer: Retry
    Committer->>Sink: Commit (idempotent)
    Sink-->>Committer: Success

    Note over Writer,Committer: Framework may notify checkpoint completion for cleanup (engine-dependent)
```

## 3. 关键实现

### 3.1 SinkWriter 接口

写入器（SinkWriter）运行在 Worker 侧，执行实际的数据写入。

**核心职责**：
- `write(element)`：接收上游记录并写入外部系统的“临时/事务内”区域（避免对外可见）
- `prepareCommit(checkpointId)`：在 checkpoint 边界生成提交信息（commitInfo），要求“无副作用”（不让数据对外可见）
- `snapshotState(checkpointId)`：把“已写入但未提交”的可恢复状态写入 checkpoint（事务句柄、文件清单、位点等）
- `abortPrepare()`：在 `prepareCommit` 阶段抛出异常失败时被调用，用于回滚该阶段产生的副作用（Spark 会调用它，SeaTunnel Engine 也会在 Sink 任务重新抛出失败之前调用它）
- `notifyCheckpointAborted()`：checkpoint 失败/中止回调（若 writer 或运行时实现了 CheckpointListener，可在此做清理）
- `notifyCheckpointComplete()`：checkpoint 成功且提交完成后做清理（释放事务、删除临时文件/状态等）

```java
public interface SinkWriter<IN, CommitInfoT, StateT> {

    /**
     * Write single record
     */
    void write(IN element) throws IOException;

    /**
     * Prepare commit info during checkpoint (deprecated, but still the abstract method
     * every writer must implement).
     *
     * Guideline: do not make data externally visible in this phase.
     */
    @Deprecated
    Optional<CommitInfoT> prepareCommit() throws IOException;

    /**
     * Checkpoint-aware variant called by the engine. Delegates to prepareCommit() by default.
     */
    default Optional<CommitInfoT> prepareCommit(long checkpointId) throws IOException {
        return prepareCommit();
    }

    /**
     * Abort prepared commit if prepareCommit fails
     */
    void abortPrepare();

    /**
     * Snapshot writer state for checkpoint. Stateless writers can keep the default.
     */
    default List<StateT> snapshotState(long checkpointId) throws IOException {
        return Collections.emptyList();
    }

    /**
     * Close writer
     */
    void close() throws IOException;

    /**
     * Context for interacting with framework
     */
    interface Context {
        int getIndexOfSubtask();
        MetricsContext getMetricsContext();
    }
}
```

**关键要求**：
- `prepareCommit(checkpointId)` 不应让数据对外可见（真正的提交由 `SinkCommitter` / `SinkAggregatedCommitter` 完成）
- `prepareCommit(checkpointId)` 返回的提交信息（commitInfo）会被传递给提交器
- 无参的 `prepareCommit()` 仍然是抽象方法，因此重写了 `prepareCommit(checkpointId)` 的 writer 也必须实现它（下文示例为简洁起见省略了它）
- `snapshotState()` 返回的状态必须覆盖所有未提交的写入
- `abortPrepare()` 在 `prepareCommit(...)` 抛出异常失败时被调用。Spark 会调用它，SeaTunnel Engine 也会在 Sink 任务重新抛出失败之前调用它
- 清理路径必须可重试且幂等：同一 checkpoint 的 abort/cleanup 可能被调用多次

**典型实现形态（不绑定具体源码）**：
- 事务型数据 Sink：writer 在事务内写入，prepare 阶段产出事务句柄/提交 token，commit 阶段统一提交
- 文件型数据 Sink：writer 写临时文件并产出“文件清单/元数据”，commit 阶段做原子 rename/元数据提交

**实现示例（JDBC 与 XA 事务）**：

```java
public class JdbcExactlyOnceSinkWriter implements SinkWriter<SeaTunnelRow, XidInfo, Void> {

    private final XAConnection xaConnection;
    private final XAResource xaResource;
    private final Connection connection;
    private final PreparedStatement statement;
    private final List<Xid> pendingXids = new ArrayList<>();

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        try {
            // Start XA transaction if needed
            if (currentXid == null) {
                currentXid = generateXid();
                xaResource.start(currentXid, XAResource.TMNOFLAGS);
            }

            // Execute INSERT (buffered in transaction)
            setParameters(statement, element);
            statement.executeUpdate();

        } catch (SQLException e) {
            throw new IOException("Failed to write record", e);
        }
    }

    @Override
    public Optional<XidInfo> prepareCommit(long checkpointId) throws IOException {
        if (currentXid == null) {
            return Optional.empty(); // No data written
        }

        try {
            // End XA transaction
            xaResource.end(currentXid, XAResource.TMSUCCESS);

            // Prepare XA transaction (FIRST PHASE - no side effects yet)
            xaResource.prepare(currentXid);

            // Return XID for committer
            XidInfo xidInfo = new XidInfo(currentXid);
            pendingXids.add(currentXid);
            currentXid = null;

            return Optional.of(xidInfo);

        } catch (XAException e) {
            throw new IOException("Failed to prepare XA transaction", e);
        }
    }

    @Override
    public void abortPrepare() {
        // Rollback prepared transaction
        if (currentXid != null) {
            try {
                xaResource.rollback(currentXid);
            } catch (XAException e) {
                LOG.error("Failed to rollback XA transaction", e);
            }
        }
    }

    @Override
    public List<Void> snapshotState(long checkpointId) {
        // For XA, state is managed by database
        return Collections.emptyList();
    }
}
```

**实现示例（文件 Sink 与原子重命名）**：

```java
public class FileSinkWriter implements SinkWriter<SeaTunnelRow, FileCommitInfo, FileWriterState> {

    private final String tempFilePath;
    private final String finalFilePath;
    private final OutputStream outputStream;
    private long bytesWritten = 0;

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        // Write to temporary file
        byte[] bytes = serialize(element);
        outputStream.write(bytes);
        bytesWritten += bytes.length;
    }

    @Override
    public Optional<FileCommitInfo> prepareCommit(long checkpointId) throws IOException {
        // Flush and close temp file (no rename yet!)
        outputStream.flush();
        outputStream.close();

        // Return commit info for committer to rename file
        return Optional.of(new FileCommitInfo(tempFilePath, finalFilePath));
    }

    @Override
    public void abortPrepare() {
        // Delete temporary file
        new File(tempFilePath).delete();
    }

    @Override
    public List<FileWriterState> snapshotState(long checkpointId) {
        // Save current write position
        return Collections.singletonList(new FileWriterState(bytesWritten));
    }
}
```

### 3.2 SinkCommitter 接口

提交器（SinkCommitter）负责对写入器产生的提交信息执行第二阶段的提交，使本次 checkpoint 对应的“准备写入”对外可见。它的运行位置取决于执行引擎：在 SeaTunnel Engine 中，每个 Sink 任务会在 Worker 侧创建自己的提交器，并在 `notifyCheckpointComplete` 回调中调用 `commit()`（参见 2.2 节）。

**契约要点**：
- `commit(commitInfos)`：对一批提交信息执行提交；必须支持重试，因此要求幂等
- 返回值语义：返回“仍需重试/未完成”的提交信息集合（框架会在后续 checkpoint 或恢复路径中重试）
- `abort(commitInfos)`：放弃提交并做资源清理（例如回滚事务、删除临时文件）。这是抽象方法，每个 committer 都必须实现；Spark 在写入任务中止时调用，SeaTunnel Engine 在 checkpoint 中止时调用

```java
public interface SinkCommitter<CommitInfoT> extends Serializable {

    /**
     * Commit multiple commit infos (from multiple writers or retries)
     * MUST be idempotent - may be called multiple times with same commitInfo
     * Returns the commit infos that need to be retried
     */
    List<CommitInfoT> commit(List<CommitInfoT> commitInfos) throws IOException;

    /**
     * Abort commit infos. Abstract: every committer must implement it.
     * Spark calls it when a write task is aborted; the SeaTunnel Engine calls it when a checkpoint is aborted.
     */
    void abort(List<CommitInfoT> commitInfos) throws IOException;
}
```

**关键要求**：
- `commit()` **必须**是幂等的（使用相同的 commitInfo 调用两次应该是安全的）
- 返回**失败的** commitInfos 列表（将被重试）
- 应优雅地处理部分失败

**实现提示**：
- 需要明确幂等键（例如事务 id、文件清单版本、外部系统的去重 key）
- 需要能区分“可重试失败”（网络抖动）与“不可重试失败”（权限/数据非法），避免无意义重试

**实现示例（JDBC XA 提交器）**：

```java
public class JdbcSinkCommitter implements SinkCommitter<XidInfo> {

    private final XADataSource xaDataSource;

    @Override
    public List<XidInfo> commit(List<XidInfo> commitInfos) throws IOException {
        List<XidInfo> failed = new ArrayList<>();

        for (XidInfo xidInfo : commitInfos) {
            try {
                XAConnection xaConn = xaDataSource.getXAConnection();
                XAResource xaResource = xaConn.getXAResource();

                // SECOND PHASE: Commit prepared transaction
                xaResource.commit(xidInfo.getXid(), false);

                xaConn.close();

            } catch (XAException e) {
                if (e.errorCode == XAException.XAER_NOTA) {
                    // Transaction already committed (idempotent)
                    LOG.info("XA transaction already committed: {}", xidInfo.getXid());
                } else {
                    // Commit failed, will retry
                    LOG.error("Failed to commit XA transaction: {}", xidInfo.getXid(), e);
                    failed.add(xidInfo);
                }
            }
        }

        return failed; // Framework will retry failed commits
    }

    @Override
    public void abort(List<XidInfo> commitInfos) {
        // Rollback prepared transactions
        for (XidInfo xidInfo : commitInfos) {
            try {
                XAConnection xaConn = xaDataSource.getXAConnection();
                xaConn.getXAResource().rollback(xidInfo.getXid());
                xaConn.close();
            } catch (Exception e) {
                LOG.error("Failed to rollback XA transaction", e);
            }
        }
    }
}
```

**实现示例（文件提交器与原子重命名）**：

```java
public class FileSinkCommitter implements SinkCommitter<FileCommitInfo> {

    private final FileSystem fileSystem;

    @Override
    public List<FileCommitInfo> commit(List<FileCommitInfo> commitInfos) {
        List<FileCommitInfo> failed = new ArrayList<>();

        for (FileCommitInfo commitInfo : commitInfos) {
            try {
                Path tempPath = new Path(commitInfo.getTempFilePath());
                Path finalPath = new Path(commitInfo.getFinalFilePath());

                // Atomic rename (commit)
                if (fileSystem.exists(finalPath)) {
                    // File already committed (idempotent)
                    LOG.info("File already exists, skipping: {}", finalPath);
                    fileSystem.delete(tempPath, false); // Clean up temp file
                } else {
                    boolean success = fileSystem.rename(tempPath, finalPath);
                    if (!success) {
                        failed.add(commitInfo);
                    }
                }

            } catch (IOException e) {
                LOG.error("Failed to commit file: {}", commitInfo, e);
                failed.add(commitInfo);
            }
        }

        return failed;
    }

    @Override
    public void abort(List<FileCommitInfo> commitInfos) throws IOException {
        // Remove the temporary files of the aborted commit
        for (FileCommitInfo commitInfo : commitInfos) {
            fileSystem.delete(new Path(commitInfo.getTempFilePath()), false);
        }
    }
}
```

### 3.3 SinkAggregatedCommitter 接口

聚合提交器为所有写入器执行单个全局提交。

**契约要点**：
- `combine(commitInfos)`：把多个 writer 的提交信息聚合成“全局一次提交”所需的元数据
- `commit(aggregatedCommitInfos)`：对聚合后的信息做全局提交；同样必须幂等，并返回仍需重试的信息集合
- `restoreCommit(...)`：failover 后对恢复出来的聚合提交信息重新提交；默认实现直接再次调用 `commit()`，因此 `commit()` 必须是幂等的
- `init()`：初始化提交器，每次（重新）启动时都会被调用，而不是只调用一次

```java
public interface SinkAggregatedCommitter<CommitInfoT, AggregatedCommitInfoT>
    extends Serializable {

    /**
     * Initialize the committer. Called on every (re)start, not only once.
     */
    default void init() {}

    /**
     * Re-commit restored aggregated commit infos after a failover.
     * The default simply calls commit() again, so commit() MUST be idempotent.
     */
    default List<AggregatedCommitInfoT> restoreCommit(
        List<AggregatedCommitInfoT> aggregatedCommitInfos) throws IOException {
        return commit(aggregatedCommitInfos);
    }

    /**
     * Commit aggregated info (single global operation)
     * MUST be idempotent. Returns the infos that need to be retried.
     */
    List<AggregatedCommitInfoT> commit(List<AggregatedCommitInfoT> aggregatedCommitInfos)
        throws IOException;

    /**
     * Combine commit infos from multiple writers into single aggregated info
     */
    AggregatedCommitInfoT combine(List<CommitInfoT> commitInfos);

    /**
     * Abort aggregated commit infos. Abstract: every aggregated committer must implement it.
     */
    void abort(List<AggregatedCommitInfoT> aggregatedCommitInfos) throws Exception;

    /**
     * Close committer
     */
    void close() throws IOException;
}
```

**使用场景**：
- Hive 表提交（所有分区的单个 COMMIT TRANSACTION）
- Iceberg 表提交（单个表快照）
- 全局索引更新（为所有写入更新一次索引）

**实现示例（语义级，以 Hive 为例）**：
- `combine`：汇总所有 writer 产生的文件/分区元数据，形成一次表级提交所需的“全量变更集”
- `commit`：对外部 metastore/表事务执行一次全局原子提交；失败后需要可重试且不重复（幂等）

**实现示例（Hive Sink）**：

```java
public class HiveAggregatedCommitter
    implements SinkAggregatedCommitter<HiveWriteInfo, HiveCommitInfo> {

    @Override
    public HiveCommitInfo combine(List<HiveWriteInfo> commitInfos) {
        // Collect all written files across all writers
        List<String> allFiles = new ArrayList<>();
        for (HiveWriteInfo writeInfo : commitInfos) {
            allFiles.addAll(writeInfo.getWrittenFiles());
        }
        return new HiveCommitInfo(allFiles);
    }

    @Override
    public List<HiveCommitInfo> commit(List<HiveCommitInfo> aggregatedCommitInfos) {
        List<HiveCommitInfo> failed = new ArrayList<>();

        for (HiveCommitInfo commitInfo : aggregatedCommitInfos) {
            try {
                // Single global commit for entire table
                hiveMetastore.beginTransaction();

                for (String file : commitInfo.getAllFiles()) {
                    hiveMetastore.addPartitionFile(tableName, file);
                }

                hiveMetastore.commitTransaction(); // Global atomic commit

            } catch (Exception e) {
                LOG.error("Failed to commit to Hive", e);
                hiveMetastore.rollbackTransaction();
                failed.add(commitInfo);
            }
        }

        return failed;
    }

    @Override
    public void abort(List<HiveCommitInfo> aggregatedCommitInfos) {
        // Clean up the files written for the aborted commit
    }

    @Override
    public void close() {}
}
```

### 3.4 代码参考

**API 接口**：
- [SeaTunnelSink.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/SeaTunnelSink.java)
- [SinkWriter.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/SinkWriter.java)
- [SinkCommitter.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/SinkCommitter.java)
- [SinkAggregatedCommitter.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/SinkAggregatedCommitter.java)

**示例实现**：
- JDBC Sink：`seatunnel-connectors-v2/connector-jdbc/src/main/java/org/apache/seatunnel/connectors/seatunnel/jdbc/sink/`
- Kafka Sink：`seatunnel-connectors-v2/connector-kafka/src/main/java/org/apache/seatunnel/connectors/seatunnel/kafka/sink/`
- File Sink：`seatunnel-connectors-v2/connector-file/connector-file-base/src/main/java/org/apache/seatunnel/connectors/seatunnel/file/sink/`

## 4. 设计考量

### 4.1 设计权衡

#### 两阶段提交

**优点**：
- 强一致性保证（精确一次）
- 自动失败恢复
- 准备和提交之间的清晰分离

**缺点**：
- 增加延迟（数据仅在提交后可见）
- 需要数据 Sink 中的事务支持
- 提交信息的额外状态
- 更复杂的实现

**何时使用**：
- 金融交易、计费、审计日志
- 外部系统支持事务/幂等提交，并且业务需要端到端 exactly-once 保证的场景

**何时不使用**：
- 至少一次可接受（日志、指标）
- 数据 Sink 不支持事务
- 需要超低延迟

#### 两层提交 vs 聚合提交

**两层提交（Writer + SinkCommitter）**：
- 每个写入器的提交独立处理
- 在 SeaTunnel Engine 中，提交回调运行在 Writer 侧
- 提交操作并行执行
- 适用于大多数数据 Sink

**聚合提交（Writer + SinkAggregatedCommitterTask）**：
- 各写入器转发提交信息，由协调侧执行单次提交
- 单一的全局提交点（单线程语义）
- 表级事务（Hive、Iceberg）必需：适用于需要“单点表级提交/元数据提交”的外部系统

### 4.2 性能考量

#### 批量写入

将多条记录合并为一次外部写入（JDBC batch / bulk API / multi-put）。

```java
public class BatchSinkWriter {
    private final List<SeaTunnelRow> batch = new ArrayList<>();
    private static final int BATCH_SIZE = 1000;

    @Override
    public void write(SeaTunnelRow element) {
        batch.add(element);
        if (batch.size() >= BATCH_SIZE) {
            flushBatch();
        }
    }

    private void flushBatch() {
        // Write entire batch in single operation
        statement.executeBatch();
        batch.clear();
    }
}
```

**好处**：
- 摊销每条记录的开销
- 减少网络往返
- 更好的吞吐量

#### 异步写入

将外部 I/O 下沉到后台线程/异步客户端，以降低 `write()` 的尾延迟。但需要明确：
- 如果采用异步写入，`prepareCommit(...)` 需要等待所有“已接收记录”的异步写入完成，才能生成可靠的 commitInfo
- 需要有背压/限流策略，避免异步积压导致 OOM

```java
public class AsyncSinkWriter {
    private final BlockingQueue<CompletableFuture<Void>> pendingWrites = new LinkedBlockingQueue<>();

    @Override
    public void write(SeaTunnelRow element) {
        CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
            // Async write operation
            actualWrite(element);
        }, executorService);

        pendingWrites.add(future);
    }

    @Override
    public Optional<CommitInfo> prepareCommit(long checkpointId) {
        // Wait for all pending writes to complete
        for (CompletableFuture<Void> future : pendingWrites) {
            future.join();
        }
        pendingWrites.clear();

        return Optional.of(createCommitInfo());
    }
}
```

#### 连接池

对 JDBC/HTTP 等短连接成本高的外部系统，优先使用连接池/长连接以减少握手与认证开销。

```java
public class JdbcSinkWriter {
    private final HikariDataSource dataSource;

    @Override
    public void write(SeaTunnelRow element) {
        try (Connection conn = dataSource.getConnection()) {
            // Reuse pooled connections
            PreparedStatement stmt = conn.prepareStatement(sql);
            stmt.executeUpdate();
        }
    }
}
```

### 4.3 幂等性模式

#### 1. 自然幂等性（Upsert）

利用外部系统提供的 Upsert/Merge 语义，使“重复提交同一业务键”不会产生重复数据。

```java
// INSERT ON DUPLICATE KEY UPDATE (MySQL)
String sql = "INSERT INTO table (id, name) VALUES (?, ?) " +
             "ON DUPLICATE KEY UPDATE name = VALUES(name)";

// MERGE INTO (Oracle, SQL Server)
String sql = "MERGE INTO table USING (SELECT ? as id, ? as name FROM dual) src " +
             "ON (table.id = src.id) " +
             "WHEN MATCHED THEN UPDATE SET table.name = src.name " +
             "WHEN NOT MATCHED THEN INSERT (id, name) VALUES (src.id, src.name)";
```

#### 2. 去重键

为每条写入生成可重复的幂等键（业务主键、事件 id、事务 id），并让外部系统/协议基于该键实现去重。

```java
public class KafkaSinkWriter {
    @Override
    public void write(SeaTunnelRow element) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
            topic,
            element.getField(0).toString(), // Key for deduplication
            element.toString()
        );

        // Kafka deduplicates based on (topic, partition, offset, idempotent producer)
        producer.send(record);
    }
}
```

#### 3. 外部去重表

在外部系统维护“已提交记录表/去重索引”，提交前先检查是否已提交；这种方式通用但会引入额外写放大与一致性成本。

```java
public class JdbcCommitter {
    @Override
    public List<XidInfo> commit(List<XidInfo> commitInfos) {
        for (XidInfo xidInfo : commitInfos) {
            String xidString = xidInfo.getXid().toString();

            // Check if already committed
            boolean exists = checkCommitTable(xidString);
            if (exists) {
                LOG.info("XID already committed: {}", xidString);
                continue; // Idempotent
            }

            // Commit transaction
            xaResource.commit(xidInfo.getXid(), false);

            // Record commit
            insertCommitTable(xidString, System.currentTimeMillis());
        }
    }
}
```

## 5. 最佳实践

### 5.1 使用建议

**1. 选择适当的提交级别**

- 仅 writer：适合至少一次（数据写入立即可见，恢复会重放，需外部幂等）
- writer + committer：适合两阶段提交（checkpoint 边界产出 commitInfo，并在 checkpoint 成功后触发 commit；触发位置取决于执行引擎实现）
- writer + aggregated committer：适合表级事务/全局单点提交（先聚合多个 writer 的 commitInfo，再执行一次全局提交）

```java
// Simple sink: Writer only (at-least-once)
public class SimpleSink implements SeaTunnelSink<...> {
    SinkWriter createWriter(...) { return new SimpleWriter(); }
    // No committer - data written directly
}

// Transactional sink: Writer + Committer (exactly-once)
public class TransactionalSink implements SeaTunnelSink<...> {
    SinkWriter createWriter(...) { return new TransactionalWriter(); }
    Optional<SinkCommitter> createCommitter() { return Optional.of(new Committer()); }
}

// Table sink: Writer + AggregatedCommitter (global commit)
public class TableSink implements SeaTunnelSink<...> {
    SinkWriter createWriter(...) { return new TableWriter(); }
    Optional<SinkAggregatedCommitter> createAggregatedCommitter() {
        return Optional.of(new AggregatedCommitter());
    }
}
```

**2. 正确的状态管理**

- 状态里只放“恢复必需信息”（事务句柄/临时文件清单/最后一致性偏移量等），避免把大批数据放进状态
- 恢复时要能把状态回放到 writer 内部，并确保 prepare/commit 的幂等性仍成立

```java
public class StatefulSinkWriter {
    private long recordsWritten = 0;
    private long bytesWritten = 0;

    @Override
    public List<WriterState> snapshotState(long checkpointId) {
        return Collections.singletonList(
            new WriterState(recordsWritten, bytesWritten)
        );
    }

    public StatefulSinkWriter restoreState(List<WriterState> states) {
        if (!states.isEmpty()) {
            WriterState state = states.get(0);
            this.recordsWritten = state.getRecordsWritten();
            this.bytesWritten = state.getBytesWritten();
        }
        return this;
    }
}
```

**3. 资源管理**

- 明确资源生命周期：writer/committer 的 `close()` 必须可重复调用且不抛出不可恢复异常
- 尽量做到“按创建逆序关闭”，并确保失败时也能释放外部资源（连接/事务/临时文件）

```java
@Override
public void close() throws IOException {
    // Close in reverse order of creation
    if (statement != null) statement.close();
    if (connection != null) connection.close();
    if (dataSource != null) dataSource.close();
}
```

### 5.2 常见陷阱

**1. prepareCommit(...) 中的副作用**

- `prepareCommit(...)` 只能生成“提交所需的凭据/元数据”，不能让数据对外可见
- 一旦在 prepare 阶段产生外部副作用，failover 重放会导致重复写入

```java
// ❌ BAD: Actual commit in prepareCommit(checkpointId)
public Optional<CommitInfo> prepareCommit(long checkpointId) {
    connection.commit(); // WRONG! This is a side effect!
    return Optional.of(new CommitInfo());
}

// ✅ GOOD: Only prepare, no side effects
public Optional<CommitInfo> prepareCommit(long checkpointId) {
    xaResource.end(xid, XAResource.TMSUCCESS);
    xaResource.prepare(xid); // Prepare only, no commit yet
    return Optional.of(new XidInfo(xid));
}
```

**2. 非幂等提交**

- `commit()` 需要支持相同 commitInfo 的重复调用（网络抖动/主节点重启会发生）
- 优先依赖外部系统的幂等语义（upsert/merge/幂等事务 id），否则需要自建去重机制

```java
// ❌ BAD: Direct INSERT (not idempotent)
public List<CommitInfo> commit(List<CommitInfo> commitInfos) {
    for (CommitInfo info : commitInfos) {
        executeInsert(info); // May fail if called twice!
    }
}

// ✅ GOOD: UPSERT (idempotent)
public List<CommitInfo> commit(List<CommitInfo> commitInfos) {
    for (CommitInfo info : commitInfos) {
        executeUpsert(info); // Safe to call multiple times
    }
}
```

**3. 大状态**

- 避免把大量缓冲记录放进 checkpoint 状态，状态越大越容易导致 checkpoint 超时与恢复变慢
- 把大数据留在外部系统（临时文件/事务日志），状态里只保留引用与必要元数据

```java
// ❌ BAD: Buffer all records in state
public class BadWriter {
    private List<SeaTunnelRow> bufferedRows = new ArrayList<>(); // May be huge!

    public List<State> snapshotState() {
        return Collections.singletonList(new State(bufferedRows));
    }
}

// ✅ GOOD: Flush before checkpoint, track metadata only
public class GoodWriter {
    private long lastCommittedOffset = 0;

    public Optional<CommitInfo> prepareCommit(long checkpointId) {
        flushBufferedRows(); // Write to external system
        return Optional.of(new CommitInfo(lastCommittedOffset));
    }
}
```

### 5.3 调试技巧

**1. 启用 XA 事务日志**

- 记录关键生命周期事件：事务开始/prepare/commit/rollback、checkpointId、writerIndex
- 避免记录敏感数据（凭据/明文 SQL/用户数据），以可追踪的事务 id 为主

```java
// Log XA operations for debugging
LOG.info("Starting XA transaction: {}", xid);
xaResource.start(xid, XAResource.TMNOFLAGS);

LOG.info("Preparing XA transaction: {}", xid);
xaResource.prepare(xid);

LOG.info("Committing XA transaction: {}", xid);
xaResource.commit(xid, false);
```

**2. 跟踪提交进度**

- 输出/采集提交指标：提交耗时、失败率、重试次数、单次提交大小
- 重点关注“提交堆积”与“commitInfo 重试风暴”，它们通常意味着幂等设计或外部系统稳定性问题

```java
public class MonitoredCommitter {
    private final Counter commitAttempts = metricGroup.counter("commit_attempts");
    private final Counter commitSuccesses = metricGroup.counter("commit_successes");
    private final Counter commitFailures = metricGroup.counter("commit_failures");

    public List<CommitInfo> commit(List<CommitInfo> commitInfos) {
        commitAttempts.inc(commitInfos.size());

        List<CommitInfo> failed = new ArrayList<>();
        for (CommitInfo info : commitInfos) {
            try {
                doCommit(info);
                commitSuccesses.inc();
            } catch (Exception e) {
                commitFailures.inc();
                failed.add(info);
            }
        }
        return failed;
    }
}
```

**3. 测试失败场景**

- 覆盖典型故障：writer 崩溃、committer 崩溃、commit 超时、重复提交、checkpoint 超时
- 验证点：不丢数据、不重复可见（或重复可见但幂等）、恢复后可继续推进 checkpoint

```java
@Test
public void testCheckpointFailureRecovery() {
    // Write data
    writer.write(row1);
    writer.write(row2);

    // Prepare commit
    Optional<CommitInfo> commitInfo = writer.prepareCommit(checkpointId);

    // Simulate checkpoint failure
    writer.abortPrepare();

    // Verify no data committed
    assertFalse(dataExistsInSink());

    // Restore and retry
    writer.write(row1);
    writer.write(row2);
    commitInfo = writer.prepareCommit(checkpointId);

    // Commit should succeed
    committer.commit(Collections.singletonList(commitInfo.get()));
    assertTrue(dataExistsInSink());
}
```

## 6. 相关资源

- [架构概览](../overview.md)
- [设计理念](../design-philosophy.md)
- [数据源架构](source-architecture.md)
- [检查点机制](../fault-tolerance/checkpoint-mechanism.md)
- [精确一次语义](../fault-tolerance/exactly-once.md)

## 7. 参考资料

### 示例连接器

- **简单数据 Sink**：ConsoleSink（输出到标准输出）
- **文件数据 Sink**：FileSink（原子文件重命名）
- **数据库数据 Sink**：JdbcSink（XA 事务）
- **流式数据 Sink**：KafkaSink（Kafka 事务）
- **表数据 Sink**：IcebergSink（表提交）

### 进一步阅读

- [两阶段提交协议](https://en.wikipedia.org/wiki/Two-phase_commit_protocol)
- [XA 事务](https://en.wikipedia.org/wiki/X/Open_XA)
- [Kafka 事务](https://kafka.apache.org/documentation/#semantics)
- [Iceberg 表格式](https://iceberg.apache.org/spec/)
