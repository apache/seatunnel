---
sidebar_position: 4
title: 作业进程隔离
---

# Zeta 作业进程隔离（实验性）

<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

## 1. 资源模型

Master 仍以 Worker 的 slot 为调度单位。启用 `worker-resource-manager: process` 后，父 Worker 按作业管理子 JVM。**同一个 Worker 上，同一作业的多个任务组共用一个子 JVM。** 子 JVM 不注册 Hazelcast 成员，也不另行上报 slot。

例如，作业 A 在 Worker 1 上占用两个 slot，在 Worker 2 上占用一个 slot。作业 B 在 Worker 1 上占用一个 slot。Worker 1 的 `job-process-limit` 设为 2。部署完成后，两个 Worker 上共占用四个 slot，运行三个子 JVM。

```text
Worker 1 ─┬─ JVM A1   作业 A   slot 0、1
          └─ JVM B1   作业 B   slot 2
Worker 2 ─── JVM A2   作业 A   slot 0
```

slot 决定任务组能否分配到 Worker，`job-process-limit` 限制该 Worker 同时接纳的作业数。下表只看 Worker 1，进程数不含父 Worker。

| 事件 | 已分配的 slot 数 | 已占用的进程名额 | 运行中的子 JVM |
| --- | ---: | ---: | --- |
| A 申请两个 slot，尚未部署 | 2 | 1 | 无 |
| A 的两个任务组完成部署 | 2 | 1 | A1 |
| B 申请一个 slot 并部署 | 3 | 2 | A1、B1 |
| A 释放一个 slot | 2 | 2 | A1、B1 |
| A 释放最后一个 slot，仍保留已完成的任务组 | 1 | 2 | A1、B1 |
| A 的最后一个上下文清理完毕，A1 退出 | 1 | 1 | B1 |

两个名额都被占用时，Master 会为作业 C 跳过 Worker 1。只要对应的子 JVM 还能接收任务，A 和 B 就能在 `job-process-max-slots` 允许的范围内继续申请 slot。

### 准入与复用

`JobMaster` 从作业配置读取 `job.process.heap.mb`，只在向进程模式 Worker 申请 slot 时随分配序号发送堆大小。线程模式的请求格式保持不变。作业未指定时，目标 Worker 使用自己的 `job-process-heap-mb`。Worker 按 `job-process-max-heap-mb` 校验上限，确定的堆大小在该 JVM 的生命周期内保持不变。

`WorkerProfile` 分别上报可启动的进程数和剩余内存。即使剩余内存不足以启动默认大小的 JVM，也可能满足较小的堆请求。Master 按最新上报值筛选固定和动态 slot，Worker 启动时，`AdmissionSettings` 校验配置，并按进程数、CPU 和内存总配额中最严格的限制确定进程上限。每次决策由 `ProcessCapacity` 计算剩余名额和内存，`ProcessAdmission` 再结合进程状态、负载和 IPC 积压决定能否分配。

| 阶段 | Worker 的处理 |
| --- | --- |
| 作业在本机申请首个 slot | 预留一个进程名额、一个启动名额、内存和父 JVM 的一份 IPC 预算。cgroup 的 CPU 和内存总配额可能进一步降低可用进程数。 |
| 首次部署 | 启动前重新采样内存并核对预留。首个 `DEPLOY` 成功后归还启动名额。 |
| 同一作业追加 slot | 堆大小一致时复用已有预留，检查单作业 slot 上限、进程状态、cgroup 用量和通道负载。 |
| 释放最后一个 slot | 已完成任务仍需接收回调时继续占用进程名额。若子 JVM 已启动，等它退出后再归还容量。 |

未启用作业 cgroup 时，假设 Worker 允许的最大堆为 16 GiB，作业申请 2 GiB，就先预留 2 GiB。这笔启动内存一直预留到首个任务组部署成功后才开始的下一轮完整采样，届时可用内存已反映运行中 JVM 的用量。启用 cgroup 时按单进程内存上限预留，并扣除采样已计入的实际用量。

### 负载保护

`WorkerLoadSampler` 在分配锁外读取操作系统、JVM 和 cgroup 指标。`ProcessResourceManager` 在锁内发布同一轮的 `WorkerLoadSnapshot`，让 slot 申请和 Worker 上报使用一致的可用内存与进程用量。

启动前只刷新内存，不更新完整采样的时间，也不推进 CPU、GC 或恢复计数。此时只扣除已获准启动的作业预留，避免可用内存下降后，多个待启动的作业互相阻塞。

`WorkerLoadProtection` 决定何时暂停和恢复分配。采样缺失或过期、内存或磁盘使用率超限、GC 耗时过长时，立即暂停分配。CPU 或父 JVM 堆使用率连续多次超限才暂停。各项指标连续多次回落到恢复阈值以下后再恢复分配。运行中的任务继续执行。

任一 IPC 通道的在途请求数或字节用量达到阈值时，Worker 暂停接纳新作业，也暂停给该通道所属的作业追加 slot。其他健康作业仍可复用自己的 JVM。Worker 在 `processAdmission` 中上报原因、采样距今时间、IPC 预留字节数、实际用量和在途请求数。

## 2. 运行架构

`SeaTunnelServerStarter` 负责启动 Hazelcast 成员。`WorkerProcessFactory` 在成员启动前根据角色、运行模式和配置选择构造方法。`SeaTunnelNodeContext` 在创建节点扩展时调用该构造方法。进程模式下，`TaskExecutorRunner` 创建父节点 `SeaTunnelProcessWorker`。它复用 `SeaTunnelServer` 的启动和关闭流程，只替换创建任务执行服务和 Slot 服务的两个方法。节点就绪后，任务执行服务和 Slot 服务共享同一个 `ProcessResourceManager`。混合节点的 Master 仍按已注册的 Worker 分配资源。独立 Master、本地客户端和默认线程模式都跳过插件发现。Kubernetes 入口显式传入的 `ResourceManagerFactory` 直接交给普通成员。

集群入口选择部署类型，Worker 配置决定任务的执行方式。

| 集群部署类型（`DeployType`） | Worker 执行模式（`WorkerExecutionMode`） | 任务运行位置 |
| --- | --- | --- |
| STANDALONE | STANDALONE | 已注册 Worker 的本地线程 |
| STANDALONE | PROCESS | 首个 slot 预留容量，同一 Worker 上同一作业的任务组共用一个子 JVM |
| KUBERNETES | STANDALONE | Application Master 申请 Worker Pod，任务在 Pod 内的 Worker 线程中运行 |

```text
Client
  │ 提交作业
  ▼
Master
  JobMaster / PhysicalPlan              调度、执行状态、恢复与重试
  PhysicalVertex                       部署、取消任务组，跟踪执行 ID
  ResourceManager                      根据 Worker 上报的资源分配 slot
  CheckpointCoordinator                触发检查点，收集确认
  │
  │ 现有 Hazelcast Operation ↕ 申请、部署、控制、状态回报
  ▼
父 Worker（集群成员）
  TaskExecutorRunner                   创建父 Worker
  SeaTunnelProcessWorker extends SeaTunnelServer
  ├─ ProcessSlotService                用分配序号预留作业容量
  └─ WorkerTaskExecutionService
       ├─ ProcessResourceManager       按作业申请、复用、回收子 JVM
       │    ├─ JobAllocation           记录 slot、执行 ID、取消与待清理的上下文
       │    └─ ProcessResourceManagerDriver
       │         ├─ ProcessLauncher    启动子进程，传入执行配置
       │         └─ ProcessWatch       处理退出通知，检查 IPC 租约
       └─ TaskIpcAdapter               按任务目标转发原有 Operation
            │
            │ JobProcessChannel ↕ 本地双向 IPC
            ▼
子 JVM（只执行一个作业）
  TaskExecutorMain → TaskExecutor      读取启动参数，绑定作业
  TaskGroupExecution                   按执行 ID 驱动任务组状态转换
  ExecutorTaskService                  复用 TaskExecutionService 运行各类任务
  IpcTaskExecutionContext              经父 Worker 访问 Master 和其他 Worker
```

Kubernetes 的 `ApplicationResourceManager` 等待新 Worker 注册。进程模式沿用驱动的申请、释放和异常退出回调，以子 JVM 完成 IPC 握手作为就绪条件。在 Kubernetes 模式下，Master 管理驱动。在进程模式下，各 Worker 管理本机的驱动。

根包保留本地资源管理器 `ProcessResourceManager` 及其驱动。`worker` 包负责将引擎服务接入父 Worker。其子包 `lifecycle` 管理本机进程，`ipc` 处理父端消息，`executor` 在子 JVM 中执行任务。父子两端共用的通信机制放在模块顶层的 `ipc` 包中。

`admission` 包判断容量是否充足。采集内存后，资源管理器在同一把锁内核对当前分配、检查准入条件并记录启动许可。`allocation` 包维护作业的资源预留、执行实例和终态上报。

线程模式仍调用原有的双参数 `SlotService.requestSlot`，已有实现可继续使用。支持调用方指定分配序号或作业堆大小的 Worker 需实现相应重载。默认实现会在分配 Slot 前拒绝无法满足的要求。

`ProcessSlotService` 复用 `DefaultSlotService` 的分配锁和心跳。拿到 slot 后，它使用分配序号预留进程容量。被拒绝时，在同一把锁内退回 slot。Master 看不到只分配了 slot 的中间状态。本地和远程部署都从原有 Slot 请求中取得分配序号。`WorkerTaskExecutionService` 覆写 `deployTask` 将任务组和序号交给 `ProcessResourceManager`。分配序号只在父 Worker 使用，不写入任务组的序列化数据。释放时先校验作业与序号，再归还对应名额。

如果 Master 在 Worker 授予 slot 后、任务归属发布前退出，Worker 仍会保留这笔预留。新 Master 在恢复调度前，按作业、Worker、slot ID 和分配序号核对进程模式 Worker 的分配记录，只归还没有匹配归属的 slot。正常心跳期间可能仍有申请在途，因此不会执行这项清理。

Master 在每次选取 Worker 时都按标签读取最新的容量。假设两台 Worker 都带有 `team=etl`，每台只允许同一作业占用一个 slot。第一台返回分配结果后，第二个 slot 即使需要重试，也能看到第一台已满，转到第二台。

`TaskExecutionService` 管理任务线程、类加载器和任务组的完成计数。子 JVM 中的 `ExecutorTaskService` 复用 IPC 序列化器解码任务，创建 `IpcTaskExecutionContext`，并在失败或取消时等待连接器关闭后再上报终态。`TaskGroupExecution` 按执行 ID 处理取消请求，确保旧请求不会中断已恢复的任务组。

任务统一通过 `TaskOperationGateway` 向 Master 或其他 Worker 发送操作。普通成员由 `MemberTaskOperationGateway` 调用 Hazelcast，子 JVM 由 `TaskIpcClient` 经父 Worker 转发。`ExecutorTaskService` 创建一份 `TaskExecutionPolicy`，将恢复并发限制和写入租约注入该 JVM 的所有任务。

## 3. 从作业提交到释放

```mermaid
sequenceDiagram
    participant M as Master
    participant W as 父 Worker
    participant R as ProcessResourceManager
    participant D as Driver / ProcessWatch
    participant J as 子 JVM
    M->>M: 提交时读取作业申请的堆大小
    W-->>M: 上报 slot、启动名额、剩余内存和可复用作业
    M->>M: 按作业筛选可接收任务的 Worker
    M->>W: 申请 slot，携带分配序号和堆大小
    W->>R: 为本作业预留或复用容量
    alt 容量不足
        R-->>W: 拒绝预留
        W-->>M: 返回无可用 slot
    else 预留成功
        W-->>M: 返回父 Worker 的 SlotProfile
        M->>W: 部署任务组
        W->>R: 校验分配序号和执行 ID
        opt 本作业在这里首次部署
            R->>R: 刷新内存用量并确认预留有效
            R->>D: requestWorker 传入堆大小和 IPC 限制
            D->>J: 启动 JVM 并监听退出
            R->>J: READY 校验作业 ID
            J-->>R: 确认就绪
        end
        R->>J: DEPLOY 运行任务组
        J-->>W: 部署结果
        W-->>M: 更新执行状态
        M->>W: 触发 checkpoint
        W->>J: 转发原有 Operation
        J-->>W: 返回 checkpoint 确认
        W-->>M: 上报确认
        opt 取消作业
            M->>W: 取消任务组
            W->>J: CANCEL 指定执行 ID
        end
        J-->>W: 上报任务组终态
        W-->>M: 通知调度器
        M->>W: 释放 slot
        W->>R: 移除对应的分配序号
        opt 正常结束的任务组仍需处理后续检查点回调
            M->>W: 清理已完成的任务组
            W->>J: CLEAN 清理对应执行 ID 的上下文
        end
        opt 该作业无剩余 slot 且没有待清理的上下文
            R->>D: releaseWorker
            D->>J: 请求退出，超时后强制结束
            D-->>R: 确认进程退出，归还容量
        end
    end
```

## 4. 任务状态与故障恢复

```text
CREATED → DEPLOYING → RUNNING → FINISHED
              │           ├──→ CANCELING → CANCELED
              │           └──→ FAILED
              └──→ FAILING → FAILED
```

- 同一次执行收到**重复部署**请求时复用部署结果。取消、清理和终态回报要匹配当前执行 ID，旧进程的退出回调按进程实例区分。
- **进程退出**由 `ProcessExitObserver` 从启动起跟踪。`Process.onExit()` 失败时改用 `ProcessHandle.onExit()`，两者都失败才定时检查进程是否存活。监听失败不会释放容量。`ProcessWatch` 检查 IPC 租约并将意外退出通知驱动，只有该进程中未结束的任务组受到影响。
- **cgroup 回收**由 Worker 的 `CgroupManager` 管理。每次启动对应一个独立的 `JobProcessCgroup`，即使 JobId 相同，旧实例的用量和退出通知也不会影响新实例。清理失败会暂停分配，后续心跳重试。Worker 重启发现旧目录仍有进程时，会等待其退出。
- 父 Worker 上报失败后，Master 根据作业重试配置和最近可用的 checkpoint 决定是否重新部署。新一轮部署重新申请 slot，子 JVM 不自行重试作业。
- 父 Worker **主动关闭**时，先取消未完成的申请和释放已知进程，再关闭监听并回收延迟启动的进程。父 Worker 意外退出时，子 JVM 通过管道断开或租约续期失败自行退出。
- **恢复并发**取决于实际生效的 IPC 消息上限。子 JVM 的堆每能容纳 4 条最大消息，`TaskRestoreLimiter` 就提供一个恢复名额，最少 1 个，最多 8 个。等待中的任务停留在 INIT，尚未向 Master 请求状态。恢复成功、失败或取消后归还名额。枚举器和提交器可独立启动。
- **协作线程取消**只中断该次部署正在执行的调用。任务退出调用后即可复用线程，旧部署的取消请求无法中断后续任务。
- **失败清理**开始时，子 JVM 先上报 FAILING。父 Worker 记录首个错误并等待终态。如果连接器清理超过 30 秒，父 Worker 会在下一次续租时撤销该 JVM 的租约。进程退出后，父 Worker 会保留原始错误并回收容量。
- **Reader 快照**使用独立的许可池，名额数与恢复相同。子 JVM 在分配快照状态前先申请许可。取消操作可中断等待，正在运行的快照退出后才归还许可。
- **最终检查点交接**仅用于至少有一个 Slot 分配到进程模式 Worker 的 Pipeline。Master 记录执行 ID、屏障时间戳和提交阶段。纯线程 Pipeline、常规检查点和 Savepoint 沿用现有的存储与通知流程。子 JVM 通过 `FINAL_BARRIER` 向父 Worker 校验屏障，再准备事务。切主时，已确认提交且执行 ID 匹配的 Pipeline 继续等待原任务的终态报告。若 Sink 可能已提交且无法确认结果，作业失败并停止自动重试，重启前需检查外部系统的提交记录。
- **任务启动期间切主**时，新 Master 根据各 Pipeline 已持久化的交接记录识别原执行模式。任务组进入 `RUNNING` 后，组内任务仍可能在等启动通知。对于纯线程 Pipeline，新 Master 会保留接管 Slot 期间收到的 `WAITING_RESTORE` 和 `READY_START`，等任务全部就绪后再通知启动。
- **取消期间切主**保留 `CANCELING`，新 Master 继续释放原有 slot，避免重新排队申请资源。
- **最终指标**只包含结束的任务组，通过控制通道先于终态送达。父 Worker 忽略同一执行迟到的周期快照，在 Master 归档作业前提交最终计数。
- **Master 切换**时，`PhysicalVertex` 读取已持久化的执行 ID。线程模式和进程模式的 Worker 上报终态时都携带执行 ID。即使子 JVM 已退出，父 Worker 仍保留终态，直到 Master 确认。新 Master 只等待相同执行 ID 的回执，旧回执不能释放新执行的 Slot。使用 `WAIT` 时，如果队首请求因资源不足而阻塞，已持有 Slot 的作业可以先恢复，原有排队顺序不变。

### Savepoint 期间切主的已知限制

线程模式和进程模式都沿用原有的 Savepoint 流程。作业处于 `DOING_SAVEPOINT` 时，如果 Pipeline A 已确认，Pipeline B 尚未回复，Master 此时宕机，新 Master 无法仅凭单个 Pipeline 的最终检查点记录判断整个作业的 Savepoint 是否成功。

后续需要区分请求尚未发出、请求已发出但确认未收齐、全部 Pipeline 已确认但任务终态未收齐这三种情况。恢复时应避免重复发送屏障、将部分成功误判为作业成功，或在外部提交结果不明时自动重试。

### 作业重提与故障恢复的已知限制

| 触发条件 | 风险 | 后续验证目标 |
| --- | --- | --- |
| 同一 `JobId` 在同一毫秒内重新提交 | 两次提交的 `initializationTimestamp` 相同，旧作业的延迟清理可能误删新作业的终态和 Pipeline 状态 | 延迟执行旧清理，确认新作业状态完整。让重复提交与切主扫描并发，确认新 Master 仍能恢复原作业 |
| Worker 重启后复用原地址 | 旧节点的离线事件可能误伤新任务，新节点也可能接收发给旧节点的 Slot 请求 | 在新节点分配 Slot 后投递旧消息，确认任务继续运行，Slot 分配不变 |
| 线程任务启动时切主，首次读取最终检查点交接记录失败 | 若丢失一次性的 `WAITING_RESTORE` 或 `READY_START` 上报，任务组即使显示 `RUNNING`，任务仍可能卡在启动阶段 | 注入一次读取失败，确认读取恢复后任务能启动，且不会重复恢复或覆盖更新的上报 |

## 5. 父子进程间的双向 IPC

`ipc` 负责帧编解码、管道、处理链和 RPC 请求匹配。与它同级的 `worker` 包处理父 Worker 的集群调用与状态上报，其子包 `worker.executor` 负责子 JVM 的启动与任务执行，`task` 包定义两端共用的命令、消息、路由和流量控制。普通成员直接执行 Operation。进程模式仅将目标为子执行器的 Operation 交给 `TaskIpcAdapter`。

每个子 JVM 和父 Worker 共用一条双向连接。启动阶段父 Worker 通过标准输入发送任务配置和已计算好的 `IpcSettings`，两端按同一组限制启动编解码器。Unix 使用独立文件描述符传回数据，Windows 使用经过身份校验的本机回环连接。普通日志不进入二进制数据流。

### 通道内存预算

申请首个 slot 时，Worker 在启动子 JVM 之前就预留 IPC 预算。每条通道可用的预算取以下两者中的较小值。

- 父 JVM 份额 = 父 JVM 最大堆 × `heap-ratio` / 实际允许的最大进程数。
- 子 JVM 份额 = 本作业在该 Worker 上的堆大小 × `child-heap-ratio`。

每个端点为收发两个方向预留内存。每个方向包括普通、检查点、控制三个字节窗口，独立的 64 KiB 续租窗口，以及一条最大消息所需的编解码缓冲。若总额超出预算，`IpcSettings` 按比例缩小三个可配置窗口和消息上限，保持续租窗口不变。缩小后的消息上限至少为 1 MiB。这笔预算按序列化数据计算，反序列化后的对象还需要堆空间。

编码器按写入的字节数扣减对应窗口。分片分配和已恢复分片传输共用检查点窗口。只有检查点流量可以限时等待字节额度。编码器每次只处理一条检查点消息，避免两个编码到一半的请求互相等待。编码器保留已写满的段，扩容时无需复制整条检查点消息。解码器先为整条消息预留额度，再逐段分配内存，按一个连续的流反序列化。处理器关闭帧时归还额度。

### 帧格式

帧头固定为 18 字节，多字节整数使用网络字节序。消息编号固定，和 Java 枚举声明顺序无关。

| 偏移量 | 字节数 | 字段 | 含义 |
| ---: | ---: | --- | --- |
| 0 | 4 | Magic | ASCII `STIP` |
| 4 | 1 | Version | 固定为 `1` |
| 5 | 1 | Type | 请求类型或应答类型 `RESPONSE`、`FAILURE`、`BUSY` |
| 6 | 8 | Request ID | 发起端分配的正整数，接收端在应答中原样返回 |
| 14 | 4 | Length | 原始载荷长度，从 0 到实际生效的消息上限 |
| 18 | 可变 | Payload | 序列化后的参数或返回值 |

收发双方根据 `Length` 和 `segment-size-kb`（默认 64 KiB）自动分段。只有跨段载荷才需要标记。相邻两段之间写入一个字节，`0` 表示继续读取下一段，`1` 表示先处理一个能放入单段的完整帧，再读取下一段。标记和插入的帧都不计入 `Length`。

写线程优先插入续租请求和续租应答，其次是能让嵌套调用继续执行的小应答。其他请求保持原顺序。调度器在完整码点处截断过长的异常信息，让失败应答也能在一段内发完。

双方独立生成请求 ID。这个 ID 用来匹配一次 RPC 的应答。任务执行 ID 由 Master 分配，负责区分任务组的不同执行尝试。帧头校验失败时，接收端关闭连接并通知仍在等待应答的调用方。

### 一次部署如何走过处理链

```text
父 Worker 发起 DEPLOY
  TaskIpcAdapter → TaskFlowControlHandler → PendingRequests
                 → IpcFrameEncoder → IpcTransport
                                          │
                                   父子进程管道
                                          ▼
子 JVM 接收请求
  IpcTransport → IpcFrameDecoder → PendingRequests → IpcDispatcher
                 → DEPLOY 处理器 → TaskExecutorEndpoint.deploy
                                          │
子 JVM 返回应答                              ▼
  IpcDispatcher → IpcFrameEncoder → IpcTransport
                                          │
父 Worker 接收应答                           ▼
  IpcTransport → IpcFrameDecoder → PendingRequests → 完成原请求
```

`WorkerChannelInitializer` 和 `TaskExecutorChannelInitializer` 分别注册父端和子端的处理器。入站事件沿注册顺序传播，出站写入按反向顺序传播。处理器可以消费当前消息、拒绝请求，或通过 `ctx.fireChannelRead` 继续传递。应答从调度器所在位置通过 `ctx.write` 返回，复用原请求 ID，不占用新的请求名额。

### 请求与响应类型

`IpcMessage` 定义固定的 V1 消息编号和本地分发通道。发送方和处理器共用 `TaskCommands` 中的 `IpcCommand<T, R>`。命令负责请求字段的编码和解码。处理器直接接收业务参数，`IpcPromise<R>` 在交付应答前检查返回类型。转发现有 Hazelcast Operation 时，具体返回类型由原操作决定。

| 命令 | 请求类型 | 响应类型 | 接收方 |
| --- | --- | --- | --- |
| `READY` | `Long` | `Long` | 子 JVM |
| `SHUTDOWN` | `Void` | `Void` | 子 JVM |
| `DEPLOY` | `TaskGroupImmutableInformation` | `TaskDeployState` | 子 JVM |
| `CANCEL`、`CLEAN` | `TaskAttemptId` | `Void` | 子 JVM |
| `INVOKE`、`CHECKPOINT_CALLBACK` | `OperationCall` | `Object` | 子 JVM |
| `MASTER`、`CHECKPOINT_MASTER` | `TracingOperation` | `Object` | 父 Worker |
| `MEMBER` | `OperationCall` | `Object` | 父 Worker |
| `STATUS` | `TaskStatusReport` | `Void` | 父 Worker |
| `EVENT` | `Event` | `Void` | 父 Worker |
| `REPORT`、`FINAL_METRICS` | `TaskMetricsReport` | `Void` | 父 Worker |
| `FINAL_BARRIER` | `FinalBarrierRequest` | `Boolean` | 父 Worker |
| `ENDED` | `TaskGroupLocation` | `Boolean` | 父 Worker |
| `LEASE` | `Void` | `Boolean` | 父 Worker |
| `METRICS` | `TaskLocation` | `SeaTunnelMetricsContext` | 父 Worker |
| `INITIALIZE` | `CounterUpdate` | `Boolean` | 父 Worker |
| `GET` | `String` | `Long` | 父 Worker |
| `ADD` | `CounterUpdate` | `Long` | 父 Worker |
| `SET` | `CounterUpdate` | `Void` | 父 Worker |
| `REMOVE` | `String` | `Void` | 父 Worker |

只有 `BUSY` 表示请求尚未进入业务处理器。收到 `FAILURE` 或发生超时后，发送端不能据此认定操作可以安全重试。

## 6. IPC 为什么分开调度

假设子 JVM 在处理分片分配的同时需要访问 Master。它会通过同一条连接向父 Worker 发请求，等父 Worker 拿到结果后才能完成原来的调用。如果读线程同步执行处理器，它就无法读取自己正在等的应答。

```mermaid
sequenceDiagram
    participant W as 父 Worker
    participant R as 子 JVM 读线程
    participant T as 子 JVM 任务处理器
    W->>R: INVOKE 请求 12
    R->>T: 提交任务后继续读管道
    T->>W: MASTER 请求 7
    Note over T: 等待请求 7 的应答
    W-->>R: RESPONSE 7
    R-->>T: PendingRequests 唤醒等待者
    T-->>W: RESPONSE 12
```

每端有一个读线程和一个串行写线程。读线程按 ID 匹配应答，将新请求交给 `IpcDispatcher`。调用方的回调在读线程之外执行。下表列出每个端点的默认值。检查点和控制请求的等待队列长度随 `max-pending-requests` 调整。

| 请求 | 最大线程数 | 等待队列 | 分开的原因 |
| --- | ---: | ---: | --- |
| 普通任务与 RPC | 32 | 直接交给空闲线程 | 防止同步嵌套调用排在等待它的任务之后 |
| 检查点、恢复和启动回调 | 16 | 256 | 吸收一次向多个任务发送回调的突发流量 |
| 取消、退出、状态上报 | 1 | 256 | 普通任务阻塞时仍能取消作业 |
| 租约 | 1 | 4 | 控制请求排队时仍能核验归属 |

`TaskFlowControlHandler` 在请求**占用在途名额之前**，分别限制分片请求、生命周期调用、屏障和检查点回调的并发数。普通屏障要为嵌套调用留下处理线程，同时受子 JVM 堆大小限制。每 3 条最大消息所需的堆空间对应一个并发名额，最少 1 个。嵌套提交回调无需申请屏障名额。

每端默认允许 256 个在途请求，普通请求最多占用 184 个，预留 64 个给检查点、8 个给控制与续租。最后一个名额只允许续租使用。取消调用方的 Future 后，已发送的请求仍占用容量，直到收到应答或连接关闭。嵌套调用的等待时间较短，处理器有机会在外层请求超时前回传错误。IPC 请求超时会关闭通道。

## 7. Worker 暂停后，旧任务还能写入吗

`ProcessWatch` 负责检查本机进程是否存活。写入还需要确认 Master 仍将任务组分配给当前 Worker。即使任务回到同一个地址和同一个 Slot，新的分配序号也会使旧授权失效。

1. 部署前父 Worker 先核对本地分配序号，再向 Master 确认。混合节点在本地调用 `CoordinatorService.checkTaskGroupOwnership`，独立 Worker 通过 `CheckTaskGroupOwnershipOperation` 调用同一方法。协调器按作业和流水线对请求分组，由各作业的 JobMaster 核对任务组、Worker 地址和分配序号。
2. `WorkerOwnership` 复用 Worker 的事件线程，定期把等待续租的请求交给 `JobProcessOwnershipBatcher` 合并。没有请求时不发 RPC。每台 Worker 同时最多执行一次归属查询，Master 对每条流水线读取一次分配快照。查询期间 Master 切换时，父 Worker 丢弃旧结果。
3. Master 确认仍归属该 Worker 时，子 JVM 以请求发出时间为基准续租。Master 正在恢复或请求超时时，原授权不延长。明确撤销时，旧子 JVM 退出。
4. 写入窗口最长 5 秒。窗口到期后，Sink 在下一次写入、刷新、提交或回滚前等待新的授权。立即退出的硬期限取 15 秒和集群无心跳超时一半中的较小值。暂停后恢复的进程也要先检查期限。

每条归属请求都携带执行 ID，并标明是否仅保留已结束任务的检查点回调。回调权限不能用于部署任务。协调器在查询前后核对任期，父 Worker 核对 Master 地址和成员 UUID，并重新确认本批次覆盖的执行实例。若回复在管道中排队时本地执行发生变化，子 JVM 也会丢弃回复。过期的授权和撤销都需要在原有期限内重新确认。

这层检查无法撤销外部系统已经接收的写入。端到端一致性仍取决于连接器的事务或幂等语义。

子 JVM 通过 `IpcTaskExecutionContext` 将租约绑定到任务。普通写入、检查点提交、定时刷新和异步错误写入在使用对应的 Sink 资源时遵守同一份租约。线程模式的任务可直接使用原始连接器对象。

多表 Sink 的记录入队后，生产线程取得的授权可能在排队期间过期。消费线程在每次调用子 Writer 写入前检查租约，重试时重新检查。定时刷新和检查点操作也会在等待队列排空后再次检查。即使启用了 `CONTINUE_OTHER_TABLES`，失去授权也会停止整个 Writer。

## 8. 相关文档

- [资源管理](resource-management.md)
- [部署和容量配置](../../engines/zeta/process-resource-manager.md)
- [IPC 与准入基准测试](../../engines/zeta/benchmark.md#作业进程-ipc-与准入)
- [分离模式集群部署](../../engines/zeta/separated-cluster-deployment.md)
