---
sidebar_position: 1
title: 引擎架构
---

# SeaTunnel 引擎（Zeta）架构

## 1. 概述

### 1.1 问题背景

数据集成引擎必须解决基本的分布式系统挑战：

- **分布式执行**：如何跨多台机器执行作业？
- **资源管理**：如何高效地分配和调度任务？
- **容错**：如何从工作节点/主节点失败中恢复？
- **协调**：如何同步分布式任务（检查点、提交）？
- **可扩展性**：如何处理不断增加的工作负载？

### 1.2 设计目标

SeaTunnel 引擎（Zeta）设计为原生执行引擎，具有：

1. **轻量级**：最小依赖、快速启动、低资源开销
2. **高性能**：针对数据同步工作负载优化
3. **容错**：基于检查点的恢复与精确一次语义
4. **资源效率**：基于槽位的资源管理与细粒度控制
5. **引擎独立性**：支持与 Flink/Spark 转换相同的连接器 API

### 1.3 架构对比

| 特性 | SeaTunnel Zeta | Apache Flink | Apache Spark |
|---------|---------------|--------------|--------------|
| **主要用例** | 数据同步、CDC | 流处理 | 批处理 + ML |
| **资源模型** | 基于槽位 | 基于槽位 | 基于执行器 |
| **状态后端** | 可插拔（HDFS/S3/本地） | RocksDB/堆 | 内存/磁盘 |
| **检查点** | 分布式快照 | Chandy-Lamport | RDD 血统 |
| **运维复杂度** | 较低（引擎原生） | 较高 | 较高 |

## 2. 整体架构

### 2.1 主-工架构

```mermaid
flowchart TD
    subgraph master["Master Node"]
        coordinator["CoordinatorService<br/>Manage running jobs<br/>Handle submission and lifecycle<br/>Maintain distributed job state"]
        jobMaster["JobMaster (one per job)<br/>Generate physical execution plan<br/>Request resources<br/>Deploy tasks and coordinate checkpoints"]
        checkpoint["CheckpointManager<br/>Per pipeline"]
        resource["ResourceManager<br/>Slot allocation<br/>Worker registration<br/>Load balancing"]

        coordinator --> jobMaster
        jobMaster --> checkpoint
        jobMaster --> resource
    end

    subgraph workers["Worker Nodes"]
        tes["TaskExecutionService<br/>Deploy and execute tasks<br/>Manage task lifecycle<br/>Report heartbeat"]
        sourceFlow["SourceFlowLifeCycle<br/>SourceReader / Collector"]
        transformFlow["TransformFlowLifeCycle<br/>Transform chain"]
        sinkFlow["SinkFlowLifeCycle<br/>SinkWriter"]

        tes --> sourceFlow --> transformFlow --> sinkFlow
    end

    resource -- "Hazelcast cluster / slot assignment" --> tes
    jobMaster -- "Task deployment" --> tes

    classDef layerBlue fill:#0f1d33,stroke:#5db8e2,stroke-width:2px,color:#f8fbff;
    classDef layerCyan fill:#0c2530,stroke:#2dd4bf,stroke-width:2px,color:#f8fbff;
    classDef layerPurple fill:#1f1a34,stroke:#8d7cf6,stroke-width:2px,color:#f8fbff;

    class master,workers layerBlue;
    class coordinator,jobMaster,checkpoint,resource layerCyan;
    class tes,sourceFlow,transformFlow,sinkFlow layerPurple;
    linkStyle default stroke:#5db8e2,stroke-width:2px;
```

### 2.2 作业提交、类加载与任务下发流程

![Zeta 作业提交、类加载与任务执行流程](../../../images/zeta_job_submission_classloader_task_execution_flow.png)

这张图更适合放在引擎架构章节，因为它把客户端装配、Coordinator 侧调度、Worker 执行与状态回报串成了一条完整链路：

1. 客户端先在本地解析插件目录，然后提交 `JobImmutableInformation`，其中同时包含逻辑 DAG、插件 jar URL 和连接器 jar 标识。
2. `CoordinatorService` 接收提交请求后，会记录待调度作业，并在 `JobMaster.init()` 完成且作业入队后返回提交确认。
3. Coordinator 持有的 `Scheduler` 会轮询 `PendingJobQueue`，通过 `preApplyResources()` 申请资源，并在 `ResourceFuture` 就绪后触发 `JobMaster.run()`。
4. `JobMaster` 把逻辑作业展开为面向流水线的 `ExecutionPlan` 和 `PhysicalPlan`，构造 `TaskGroupImmutableInformation`，再通过 `PhysicalVertex.deploy()` 和 `DeployTaskOperation` 把任务下发到 Worker。
5. 每个 Worker 会补齐缺失 jar、为每个任务创建 child-first 类加载器，在 `TaskExecutionService` 中反序列化并初始化任务组，执行任务，并把部署状态与最终状态回报给 `JobMaster` 和 `CoordinatorService`。

### 2.3 核心组件

#### CoordinatorService

管理集群中所有作业的中心化服务。

**职责**：
- 接受作业提交
- 为每个作业创建 JobMaster
- 在分布式 IMap 中维护作业状态
- 提供作业查询和管理 API
- 处理作业生命周期事件

**关键数据结构**：
```java
// Running job state (distributed IMap backed by Hazelcast)
IMap<Long, JobInfo> runningJobInfoIMap;
IMap<Long, JobStatus> runningJobStateIMap;
IMap<Long, Long> runningJobStateTimestampsIMap;

// Completed job history
IMap<Long, JobInfo> completedJobInfoIMap;
```

**代码参考**：
- [CoordinatorService.java](../../../../seatunnel-engine/seatunnel-engine-server/src/main/java/org/apache/seatunnel/engine/server/CoordinatorService.java)

#### JobMaster

管理单个作业执行生命周期。

**职责**：
- 解析配置 → 生成 LogicalDag
- 从 LogicalDag 生成 PhysicalPlan
- 从 ResourceManager 请求资源（槽位）
- 将任务部署到工作节点
- 协调管道检查点
- 处理任务失败并重新调度

**生命周期**：
`Created → Initialized → Scheduled → Running → Finished / Failed / Canceled`

**关键操作**：
1. `init()`：生成物理计划，创建检查点协调器
2. `run()`：请求资源，部署任务，启动执行
3. `handleFailure()`：重启失败的任务，从检查点恢复

**代码参考**：
- [JobMaster.java](../../../../seatunnel-engine/seatunnel-engine-server/src/main/java/org/apache/seatunnel/engine/server/master/JobMaster.java)

#### ResourceManager

管理工作节点资源和槽位分配。

**职责**：
- 跟踪工作节点注册和心跳
- 维护工作节点资源配置（CPU、内存）
- 基于策略分配槽位（随机、槽位比率、基于负载）
- 任务完成后释放槽位
- 处理工作节点失败

**槽位分配策略**：
```java
// 1. Random: Random selection among available workers
// 2. SlotRatio: Prefer workers with more available slots
// 3. SystemLoad: Prefer workers with lower CPU/memory usage
```

**代码参考**：
- [ResourceManager.java](../../../../seatunnel-engine/seatunnel-engine-server/src/main/java/org/apache/seatunnel/engine/server/resourcemanager/ResourceManager.java)
- [AbstractResourceManager.java](../../../../seatunnel-engine/seatunnel-engine-server/src/main/java/org/apache/seatunnel/engine/server/resourcemanager/AbstractResourceManager.java)

## 3. DAG 执行模型

### 3.1 执行计划转换

```mermaid
flowchart TD
    config["User Config<br/>HOCON"]
    logical["LogicalDag<br/>Logical vertices<br/>Logical edges<br/>Parallelism hints"]
    physical["PhysicalPlan<br/>SubPlan list<br/>Immutable job info<br/>Resource requirements"]
    subplan["SubPlan (Pipeline)<br/>Independent execution unit<br/>PhysicalVertex list<br/>CheckpointCoordinator"]
    vertex["PhysicalVertex<br/>TaskGroup<br/>Assigned SlotProfile<br/>ExecutionState"]
    taskGroup["TaskGroup<br/>Multiple SeaTunnelTask instances<br/>Shared buffers / thread pool"]
    task["SeaTunnelTask<br/>Single task execution<br/>Source / Transform / Sink lifecycle"]

    config --> logical --> physical --> subplan --> vertex --> taskGroup --> task

    classDef layerBlue fill:#0f1d33,stroke:#5db8e2,stroke-width:2px,color:#f8fbff;
    classDef layerCyan fill:#0c2530,stroke:#2dd4bf,stroke-width:2px,color:#f8fbff;
    classDef layerPurple fill:#1f1a34,stroke:#8d7cf6,stroke-width:2px,color:#f8fbff;

    class config,logical,physical layerBlue;
    class subplan,vertex layerCyan;
    class taskGroup,task layerPurple;
    linkStyle default stroke:#5db8e2,stroke-width:2px;
```

### 3.2 LogicalDag

以引擎独立的方式表示用户意图。

```java
public class LogicalDag {
    private final Map<Long, LogicalVertex> logicalVertexMap;
    private final Set<LogicalEdge> edges;
    private final JobConfig jobConfig;
}

public class LogicalVertex {
    private final long vertexId;
    private final Action action; // SourceAction / TransformChainAction / SinkAction
    private final int parallelism;
}

public class LogicalEdge {
    private final long inputVertexId;
    private final long targetVertexId;
}
```

**创建**：
```java
// From user config
LogicalDag logicalDag = LogicalDagBuilder.build(jobConfig);
```

### 3.3 PhysicalPlan

表示带资源分配的实际执行计划。

```java
public class PhysicalPlan {
    private final List<SubPlan> pipelineList;
    private final JobImmutableInformation jobImmutableInformation;
    private final CompletableFuture<JobResult> jobEndFuture;
}

public class SubPlan {
    private final int pipelineId;
    private final List<PhysicalVertex> physicalVertexList;
    private final List<PhysicalVertex> coordinatorVertexList;
    private final CheckpointCoordinator checkpointCoordinator;
}

public class PhysicalVertex {
    private final TaskGroupLocation taskGroupLocation;
    private final TaskGroupDefaultImpl taskGroup;
    private final SlotProfile slotProfile; // Assigned slot
    private final ExecutionState currentExecutionState;
}
```

**生成**：
```java
PhysicalPlan physicalPlan = jobMaster.getPhysicalPlan();
// JobMaster internally:
// 1. Split LogicalDag into pipelines
// 2. Generate PhysicalVertex for each parallel instance
// 3. Create CheckpointCoordinator per pipeline
```

### 3.4 管道执行

作业被划分为**管道**（SubPlan）以便独立执行：

**示例**：
```hocon
# Config with multiple sources/sinks
env { ... }

source {
  MySQL-CDC { table = "orders" }
  Kafka { topic = "events" }
}

transform {
  Sql { query = "SELECT * FROM orders JOIN events ON ..." }
}

sink {
  Elasticsearch { index = "orders" }
  JDBC { table = "events" }
}
```

**生成的管道**：

- `管道 1`：`MySQL-CDC → 转换 → Elasticsearch`
- `管道 2`：`Kafka → 转换 → JDBC`

**好处**：
- 独立的检查点协调
- 隔离的失败域
- 并行管道执行

### 3.5 任务融合

多个操作可以融合到单个 TaskGroup 中以提高效率：

| 模式 | 运行时形态 | 权衡 |
|------|---------------|-----------|
| 无融合 | `Source Task → Network → Transform Task → Network → Sink Task` | 阶段划分清晰，但网络序列化开销更大 |
| 有融合 | `TaskGroup: Source → Transform → Sink` 在单线程中执行 | 网络成本更低、局部性更好，但调度灵活性更低 |

**融合条件**：
- 相同的并行度
- 顺序依赖
- 不需要 shuffle

## 4. 任务生命周期

### 4.1 任务状态机

```mermaid
stateDiagram-v2
    [*] --> CREATED
    CREATED --> INIT
    INIT --> WAITING_RESTORE: restore path
    INIT --> READY_START: fresh start
    WAITING_RESTORE --> READY_START
    READY_START --> STARTING
    STARTING --> RUNNING
    RUNNING --> PREPARE_CLOSE: normal completion
    PREPARE_CLOSE --> CLOSED
    INIT --> CANCELLING: external cancel
    WAITING_RESTORE --> CANCELLING
    READY_START --> CANCELLING
    STARTING --> CANCELLING
    RUNNING --> CANCELLING
    PREPARE_CLOSE --> CANCELLING
    CANCELLING --> CANCELED
```

**状态转换**：
1. **CREATED → INIT**：任务已创建，并完成运行时资源初始化
2. **INIT → WAITING_RESTORE / READY_START**：根据是否需要恢复，进入恢复路径或直接启动路径
3. **WAITING_RESTORE → READY_START**：状态恢复完成，准备打开各生命周期组件
4. **READY_START → STARTING → RUNNING**：收到启动信号后进入正式处理阶段
5. **RUNNING → PREPARE_CLOSE → CLOSED**：正常完成并清理资源
6. **活动状态 → CANCELLING → CANCELED**：外部取消路径，与正常完成链路分开处理

**失败说明**：
- `FAILED` 是运行时对不可恢复错误的结果标记，但“失败后是否重启”由更高层的恢复逻辑决定，不应在这个任务状态机图里画成 `FAILED → ...` 的直接边。

### 4.2 SeaTunnelTask 执行

```java
public abstract class SeaTunnelTask implements Runnable {
    private final TaskLocation taskLocation;
    private final TaskExecutionContext executionContext;
    private ExecutionState executionState;

    @Override
    public void run() {
        try {
            init();
            restoreState(); // If recovering
            open();

            while (isRunning()) {
                processData(); // Source: read, Transform: process, Sink: write
                handleBarrier(); // Checkpoint barriers
            }

            close();
        } catch (Exception e) {
            handleException(e);
        }
    }
}
```

**任务类型**：
- **SourceSeaTunnelTask**：运行 SourceReader，发送数据
- **TransformSeaTunnelTask**：运行转换链；流水线的末级阶段通过 `SinkFlowLifeCycle` 驱动 SinkWriter 写出数据
- **SinkAggregatedCommitterTask**：为使用两阶段提交的 sink 执行聚合提交

### 4.3 FlowLifeCycle 管理

每个任务通过 FlowLifeCycle 管理组件生命周期：

```java
// Source task
public class SourceFlowLifeCycle<T> implements FlowLifeCycle {
    private final SourceReader<T, ?> sourceReader;
    private final SeaTunnelSourceCollector collector;

    @Override
    public void open() {
        sourceReader.open();
    }

    @Override
    public void collect() {
        sourceReader.pollNext(collector); // Read data
    }

    @Override
    public void close() {
        sourceReader.close();
    }
}

// Sink task
public class SinkFlowLifeCycle<T> implements FlowLifeCycle {
    private final SinkWriter<T, ?, ?> sinkWriter;

    @Override
    public void collect() {
        T record = inputQueue.poll();
        sinkWriter.write(record); // Write data
    }
}
```

## 5. 检查点协调

### 5.1 CheckpointCoordinator（每个管道）

每个管道都有独立的检查点协调器。

**职责**：
- 定期触发检查点
- 将检查点屏障注入数据流
- 收集任务确认
- 持久化完成的检查点
- 清理旧检查点

**关键数据结构**：
```java
public class CheckpointCoordinator {
    private final CheckpointIDCounter checkpointIdCounter;
    private final Map<Long, PendingCheckpoint> pendingCheckpoints;
    private final ArrayDeque<String> completedCheckpointIds;
    private final CheckpointStorage checkpointStorage;
}
```

**检查点流程**：
1. 协调器触发检查点（定期或手动）
2. 向管道中所有数据源任务发送屏障
3. 屏障通过数据流传播
4. 每个任务在收到屏障时快照状态
5. 任务向协调器发送 ACK
6. 协调器等待所有 ACK
7. 创建 CompletedCheckpoint，持久化到存储

**代码参考**：
- [CheckpointCoordinator.java](../../../../seatunnel-engine/seatunnel-engine-server/src/main/java/org/apache/seatunnel/engine/server/checkpoint/CheckpointCoordinator.java)

### 5.2 检查点屏障

与数据一起流动的特殊控制消息：

```java
public class Barrier {
    private final long checkpointId;
    private final long timestamp;
    private final CheckpointType type; // CHECKPOINT or SAVEPOINT
}
```

**屏障对齐**：
- 具有多个输入的任务在快照前等待来自所有输入的屏障
- 确保分布式任务之间的一致性快照

## 6. 资源管理

### 6.1 槽位模型

**SlotProfile**：
```java
public class SlotProfile {
    private final int slotID;
    private final Address worker;
    private final ResourceProfile resourceProfile; // CPU, memory
}

public class ResourceProfile {
    private final CPU cpu;
    private final Memory heapMemory;
}
```

**WorkerProfile**：
```java
public class WorkerProfile {
    private final Address address;
    private final ResourceProfile profile;
    private final ResourceProfile unassignedResource;
    private final SlotProfile[] assignedSlots;
    private final SlotProfile[] unassignedSlots;
    private final Map<String, String> attributes;
}
```

### 6.2 资源分配流程

```mermaid
sequenceDiagram
    participant JM as JobMaster
    participant RM as ResourceManager
    participant Worker as Worker Node

    JM->>RM: applyResources(jobId, resourceProfiles)
    RM->>RM: Select workers (strategy)
    RM->>RM: Allocate slots
    RM->>JM: Return slot profiles

    JM->>Worker: Deploy task (DeployTaskOperation)
    Worker->>Worker: Create SeaTunnelTask
    Worker->>JM: ACK

    JM->>JM: Task running
```

### 6.3 基于标签的槽位过滤

将任务分配到特定工作节点组：

```hocon
env {
  # Job-level worker attribute filter (key/value full match)
  tag_filter = {
    zone = "db-zone"
  }
}
```

**用途**：
- 数据局部性（分配到靠近数据源的工作节点）
- 资源隔离（ML 转换使用 GPU 工作节点）
- 多租户（不同团队使用不同的工作节点池）

说明：`tag_filter` 对整个作业/流水线生效；worker 的标签来源于集群成员属性（key/value），由集群部署侧配置与维护。

## 7. 失败处理

### 7.1 任务失败

**检测**：
- 任务向 JobMaster 报告异常
- JobMaster 监控任务心跳
- 超时触发失败检测

**恢复**：
1. 标记任务为 FAILED
2. 释放任务的槽位
3. 检索最新的成功检查点
4. 使用恢复的状态重启任务
5. 重新分配分片（对于数据源任务）

### 7.2 工作节点失败

**检测**：
- ResourceManager 监控工作节点心跳
- Hazelcast 集群检测成员移除

**恢复**：
1. 标记失败工作节点上的所有任务为 FAILED
2. 触发作业故障转移
3. 从最新检查点恢复
4. 在健康的工作节点上重新分配槽位
5. 重新部署任务

### 7.3 主节点失败

**高可用性**：
- 多个主节点（Hazelcast 集群）
- 作业状态存储在分布式 IMap 中（已复制）
- 新主节点从 IMap 状态接管

**恢复**：
1. 检测主节点失败（Hazelcast）
2. 选举新主节点
3. 新主节点从 IMap 读取作业状态
4. 重新连接到工作节点
5. 恢复检查点协调

## 8. 设计考量

### 8.1 为什么基于管道的执行？

**替代方案**：单一全局 DAG 执行

**决策**：划分为管道

**好处**：
- 独立的检查点协调（较少的协调开销）
- 清晰的失败边界（一个管道失败，其他继续）
- 更容易推理数据流
- 支持复杂的 DAG（多数据源/Sink）

**缺点**：
- 无法跨管道边界融合任务
- 管道之间潜在的数据序列化

### 8.2 为什么使用 Hazelcast 进行协调？

**替代方案**：Zookeeper、etcd、自定义 Raft 实现

**决策**：Hazelcast IMDG

**好处**：
- 内存分布式数据结构（低延迟）
- 内置集群管理和失败检测
- 易于嵌入（无外部依赖）
- 熟悉的 API（Java Collections）

**缺点**：
- 大状态的内存开销
- 作为协调工具，不如 Zookeeper 经过充分测试

### 8.3 性能优化

**1. 任务融合**：
- 减少网络开销
- 改善 CPU 缓存局部性
- 降低序列化成本

**2. 异步检查点**：
- 检查点上传不阻塞数据处理
- 跨任务并行检查点

**3. 增量检查点**：
- 仅上传更改的状态（未来增强）

**4. 零拷贝数据传输**：
- 共存任务之间的共享内存
- 避免不必要的序列化

## 9. 相关资源

- [架构概览](../overview.md)
- [设计理念](../design-philosophy.md)
- [检查点机制](../fault-tolerance/checkpoint-mechanism.md)
- [资源管理](resource-management.md)
- [DAG 执行](dag-execution.md)

## 10. 参考资料

### 关键源码文件

- 引擎核心：`seatunnel-engine/seatunnel-engine-server/src/main/java/org/apache/seatunnel/engine/server/`
- DAG：`seatunnel-engine/seatunnel-engine-core/src/main/java/org/apache/seatunnel/engine/core/dag/`
- 检查点：`seatunnel-engine/seatunnel-engine-server/src/main/java/org/apache/seatunnel/engine/server/checkpoint/`

### 进一步阅读

- [Hazelcast IMDG](https://docs.hazelcast.com/imdg/latest/)
- [Google Borg 论文](https://research.google/pubs/pub43438/) - 资源管理的灵感来源
- [Apache Flink 架构](https://flink.apache.org/flink-architecture.html)
