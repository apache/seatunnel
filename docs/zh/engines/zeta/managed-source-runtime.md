---
sidebar_position: 16
---

# 引擎受管 Source 运行时

<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

引擎受管 Source 运行时是 [STIP-31](https://github.com/apache/seatunnel/issues/11558)
引入的实验性 Zeta 执行通道。它把 Reader 和 Split Enumerator 的 checkpoint 可见状态统一放入
引擎拥有的事件循环中串行执行，使连接器不再需要自行用 checkpoint lock 协调引擎回调。

该功能默认关闭。保持关闭时，现有作业继续走 Legacy 通道。只有在开启后以下条件同时满足时，
Source 才会在新部署时进入受管通道：

1. `managed-source-runtime.enabled` 为 `true`。
2. 连接器声明了兼容的 `ManagedSourceCapability`。
3. 运行时协议与恢复 checkpoint 中的元数据一致。

在作业的 `env` 中设置 `source.runtime.mode`。即使集群开启，未设置时也走 `LEGACY`。
灰度作业显式指定 `source.runtime.mode = "MANAGED"`，需要逐 Source 选择时使用 `AUTO`。

| 模式 | 行为 |
| --- | --- |
| `LEGACY` | 即使集群已开启，也只走旧通道。 |
| `AUTO` | 集群关闭或某个 Source 未同时声明受管 Reader 和 Coordinator 时，该 Source 走旧通道。 |
| `MANAGED` | 要求集群开启且每个 Source 都满足受管契约，否则部署失败。 |

不接受未知模式。协议、状态、线程模型等校验失败不会触发自动降级。

## 运行模型

受管通道提供以下保证：

- Reader command、split assignment、barrier、checkpoint callback、schema change、优雅关闭和取消
  进入同一个顺序域。
- 对每个已受管组件，专用 managed-command Hazelcast operation thread 只执行有界准入，不执行
  连接器代码，也不等待 command 完成。
- 已接收的 split assignment 会保留在引擎 assignment ledger 中，直到 Reader checkpoint
  inclusion 得到证明。
- 传输语义为 at-least-once，并使用 command 去重、attempt fencing、checksum 和显式协议版本。
- Reader poll 按 records、估算 bytes 和时间协作式让出，不把每条 record 复制到 mailbox。
- 每个受管 Reader 只复用一个 watchdog，watchdog 数量不随 records/sec 或 poll 次数增长。
- Coordinator 的阻塞 discovery 在引擎有界 I/O 或 CPU worker pool 中运行，结果回到 coordinator
  event loop 应用，旧 epoch 结果会被丢弃。
- 发现任务超时后，连接器调用退出才会释放工作槽。Kafka 首次扫描成功后，定期扫描遇到超时或
  可重试的代理错误时会按配置的发现间隔重试。首次扫描失败或发生永久错误时，Source 仍会失败。
- Mailbox、outbound command、scheduler callback、async queue 和 assignment history 都有 count
  或 byte 硬上限，并为 barrier 与 terminal control 保留容量。

旧通道保留连接器现有的锁。受管通道必须同时接管 Reader 和 Coordinator，不支持混合通道。

## 开启灰度

在所有 Zeta 节点的 `config/seatunnel.yaml` 中配置：

```yaml
seatunnel:
  engine:
    managed-source-runtime:
      enabled: true
      runtime-protocol-version: 1
```

通道选择发生在构建 physical plan 时，依据的是当时 master 的引擎配置。运行中的作业保持原通道，
但每次作业恢复、master failover 或从 savepoint 重新提交时，都会从 logical DAG 重建 physical plan，
并按当前配置和连接器 capability 重新选择通道。checkpoint 元数据中的通道信息只用于校验恢复：
如果新选出的通道、协议版本或 capability digest 与 checkpoint 不一致，恢复会直接失败，而不会自动
切回原通道。只要作业还可能从其 checkpoint 恢复，所有节点的 `managed-source-runtime` 配置就必须
保持一致。

首批认证试点为：

| 连接器 | 验证契约 |
|---|---|
| FakeSource | 受管 Reader poll、availability、split state 与 checkpoint 顺序 |
| Kafka | 后台 fetcher 隔离、异步 commit 回调、split discovery 与 assignment |
| Iceberg | 暂不开放混合通道。批和流作业使用 `LEGACY` 或 `AUTO`；严格受管模式拒绝部署。 |

受管通道要求每个 Source task 固定由一个 owner 线程执行。`task_execution_thread_share_mode` 为 `ALL`
时，协作式 worker 线程池可能在不同线程上执行同一 task 的连续轮次，因此部署会直接失败。请使用
`OFF`（默认值）或 `PART`。

## 安全配置

所有 byte 配置使用原始字节数，duration 配置使用毫秒。

| 配置项 | 默认值 | 作用 |
|---|---:|---|
| `enabled` | `false` | 允许作业显式选择受管通道，不迁移未配置的作业 |
| `runtime-protocol-version` | `1` | 引擎与连接器必须一致的协议版本 |
| `reader-mailbox-max-commands` | `1024` | 单 Reader command 总容量 |
| `reader-mailbox-max-bytes` | `4194304` | 单 Reader command 字节容量 |
| `reader-reserved-control-commands` | `64` | 为 checkpoint 和 terminal control 保留的 command |
| `reader-reserved-control-bytes` | `262144` | 为 checkpoint 和 terminal control 保留的字节 |
| `worker-mailbox-max-bytes` | `268435456` | Worker 级受管 Source 共享内存上限 |
| `max-command-payload-bytes` | `524288` | split/report 分片前的最大 payload，上限为 16 MiB，且须在 Reader 邮箱的非预留容量内为消息头留出 372 字节 |
| `poll-max-records` | `4096` | 单次轮询记录数上限。每次检查记录和字节预算；快速处理时最多间隔 16 次让出判断读取一次时钟，接近软截止时间后恢复逐次计时。 |
| `poll-max-bytes` | `1048576` | 单次 poll turn 最大估算输出字节数 |
| `poll-soft-duration-ms` | `5` | 协作式 poll deadline 和告警阈值 |
| `poll-hard-duration-ms` | `1000` | 触发 `wakeUp()` 的阈值 |
| `poll-cancellation-timeout-ms` | `30000` | 继续超时后失败并中断 task 的时间 |
| `idle-wait-ms` | `10` | 空闲等待时间上限，命令及异步数据通知可提前唤醒任务 |
| `admission-budget-ms` | `5` | Operation thread 准入预算 |
| `retry-initial-backoff-ms` | `10` | 传输初始重试间隔 |
| `retry-max-backoff-ms` | `1000` | 最大重试间隔 |
| `command-retry-deadline-ms` | `30000` | Durable command 投递期限 |
| `coordinator-async-max-concurrency` | `4` | 单 coordinator 最大 async 并发 |
| `coordinator-async-io-threads` | `32` | Worker 级阻塞 discovery 线程数 |
| `coordinator-async-cpu-threads` | `4` | Worker 级 CPU discovery 线程数 |
| `coordinator-async-queue-capacity` | `4096` | 每个 Worker async queue 的容量 |
| `assignment-tracker-max-entries` | `100000` | 单 coordinator assignment ledger 条目上限 |
| `assignment-tracker-max-bytes` | `67108864` | 单 coordinator assignment ledger 字节上限 |

保留容量占满整个 mailbox、单个 payload 侵占保留控制容量等非法组合，会在配置解析阶段被拒绝。
保留 control command 容量还必须不小于 coordinator async 最大并发数，确保每个在途 worker
始终有一个可发布 terminal completion 的槽位。

## Checkpoint 与恢复

启动和恢复时，Reader 在等待流水线启动信号期间，由自身线程处理运行代次和恢复确认。
收到启动信号后才开始读取记录。

`ACCEPTED` 只表示接收方运行时在当前 attempt 中接管了 command 投递，不表示 command 已经进入
完成的 checkpoint。

开启周期 checkpoint 后，分片分配按以下协议推进：

1. Coordinator 在发送前记录 `DISPATCHED`。
2. Reader 准入后，ledger 进入 `ADMITTED`。
3. Reader 按 sender sequence 应用 command，并返回 application proof。
4. Reader snapshot 保存连接器 split state、applied watermark、稳定 split ID、
   no-more-splits generation 和生命周期元数据。
5. Reader checkpoint report 将匹配的 assignment 推进到 `CHECKPOINT_INCLUDED`。
6. 只有 checkpoint complete 后，ledger 条目才允许压缩。

故障恢复使用最后一次完成的连接器状态与引擎元数据，旧 attempt 和旧 async work 会被 fencing。
Rescale 时先用完成 checkpoint 中的 split identity 对账，再把无法确认的 assignment 返回
Enumerator。无周期 checkpoint 时，传输准入和应用确认均成功后即可释放账本额度。
后续快照要求参与的 Reader 全部就绪，由 FIFO 屏障覆盖之前的分配。快照仅省略交接账本，
仍保存未派分片和 Reader 位点。此时不能单独替换 Reader，必须恢复整条 pipeline。

最终屏障到达后停止新分配和轮询。Reader 和 Enumerator 继续处理控制事件，直到最终 ACK RPC
和对应的本地完成回调都成功，不限先后顺序。中止、失败或超过 checkpoint 超时均不能当作正常关闭。

每个目标只有一个在途命令。分片在发送队首才从有界账本编码，结束信号和 barrier 不得超越它。
传输准入只释放发送额度，不转移 checkpoint 所有权。

Reader 在自己的执行线程安装 Zeta 重分配的分片，只向 Coordinator 回传分片 ID 证明，不回传位点。
Kafka 枚举器保留已分配分区清单，避免异步发现重复分配；孤立分片在异步发现前重新分配。
所有 Reader 对账后，枚举器按新代次重新确认结束，不重放上次的结束信号。
恢复握手语义已改变，试点期间请统一升级所有节点，不混用不同草稿版本。

分块 checkpoint report 和恢复 ownership proof 只有在同一 fenced group 的所有 chunk 到齐后才会
生效。累积的 split ID 统一计入 worker 内存预算，并在完成、checkpoint 结束、attempt 替换或
runtime 关闭时释放。

Schema-change checkpoint 使用显式状态机。Schema change 过程中收到 graceful close 时先锁存 close，
完成 schema checkpoint 后再进入 `DRAINING`。Abort、timeout 或协议不匹配会使 Source 失败。

## 监控

使用 `ManagedSourceCapability.builder()` 实现 `SeaTunnelSource.getManagedSourceCapability()`，
声明协议版本、状态版本以及受管 Reader 和 Coordinator。协议 1 必须声明
`usesSourceEvents(false)`。Reader 应支持有界轮询、唤醒及执行尝试隔离，恢复前后保持 split ID 稳定。
受管 Coordinator 必须声明支持异步枚举，并将阻塞 I/O 移出事件循环。枚举器需实现 `ManagedSplitEnumerator`。
在所属线程调用 `tryAssignSplits`，只移除已接收的前缀。快照保留剩余分片及原始位点，额度释放后
通过 `handleSplitRequest` 续派。单个分片即使在空窗口也放不下时明确失败。协调器状态外层写入 v2，
读取 v1/v2 时严格校验能力摘要。缺少新契约的旧插件不能在受管通道运行，不能将 v2 快照降级到旧草稿。运行旧版 Source 时请选择 `LEGACY` 或 `AUTO`。

下列指标名称均为前缀，实际后缀为 `#<sourceRuntimeId>#attempt-<executionId>`。
仅在开启引擎可观测性时逐条计量转发耗时（`SourceManagedCollectBlockedNs`），每轮汇总一次。每个 Reader 每分钟最多输出一条软预算超时警告，计数器仍记录每次超时。
作业重启后，请按 Source 分组并选择当前执行尝试。Command ID、split ID、table name 和完整异常文本不会成为
指标维度。

至少监控：

- `SourceManagedMailboxCommands`、`SourceManagedMailboxBytes` 和
  `SourceManagedMailboxOldestAgeMs`。
- `SourceManagedAdmissionTotal`、`SourceManagedAdmissionNs` 和
  `SourceManagedAdmissionBudgetExceededTotal`。
- `SourceManagedCommandQueueNs`、`SourceManagedCommandNs` 和
  `SourceManagedTransportRetryTotal`。
- `SourceManagedAssignmentEntries`、`SourceManagedAssignmentBytes`、
  `SourceManagedAssignmentOldestAgeMs` 以及各状态条目数。
- `SourceManagedAsyncRunning`、`SourceManagedAsyncWaiting`、
  `SourceManagedAsyncTimeoutTotal` 以及 async queue/execution 时间。
- `SourceManagedWakeupTotal` 和 `SourceManagedWakeupTimeoutTotal`。

如果 mailbox age 持续增长、稳态消耗 reserved capacity、assignment 在成功 checkpoint 后仍持续增长、
admission 超预算、async timeout 出现，或 wakeup timeout 非零，应停止扩大灰度。

## 可重复的短时对比测试

安装对应版本的依赖后，在仓库根目录分别以独立 JVM 运行两种模式：

```bash
./mvnw -nsu -Dmaven.gitcommitid.skip=true -pl seatunnel-engine/seatunnel-engine-server -Dtest=SourceRuntimePerformanceTest -Dsource.benchmark=legacy test
./mvnw -nsu -Dmaven.gitcommitid.skip=true -pl seatunnel-engine/seatunnel-engine-server -Dtest=SourceRuntimePerformanceTest -Dsource.benchmark=managed test
```

手动测试使用 FakeSource 写入 Console，关闭逐行打印，3 个 Reader、每个 Reader 1,000 个 split、每 5 秒一次 checkpoint。
预热 10 秒后汇总 10 个各 6 秒的 `ST11557` 窗口，以总输出行数 `out` 除以总耗时 `ns` 换算的秒数，并对比每行消耗的
进程 CPU 时间 `cpuNs`。不要把按表计数叠加到任务总数。测试会检查受管轮询计数是否只在开启时增长。
建议交替运行顺序。`heapAfterGc` 汇总最近一次 GC 后各堆内存池的用量（字节，未发生 GC 时为 -1），不强制触发 GC。
`admissionMaxNs` 是上报的最大准入耗时（纳秒，缺失时为 -1），`admissionOver` 是累计超预算次数，
不是窗口增量。单节点短测无法确定稳态堆用量，也不能替代下面的生产验收。

使用以下命令单独验证作业级旧通道覆盖，以及并行度 3 下连续两次 Reader 确认失败后的恢复：

```bash
./mvnw -nsu -Dmaven.gitcommitid.skip=true -pl seatunnel-engine/seatunnel-engine-server -Dtest=ManagedSourceRecoveryTest -Dsource.recovery=true test
```

测试检查执行尝试更换、分片 ID 不重复且持续减少，以及最后一次恢复后写入 Console 的行数与恢复点剩余行数相等。
这是单节点任务故障，不是进程宕机、跨节点恢复或事务型 Sink 的端到端 exactly-once 证明。

## 生产准入

使用相同硬件、JVM 和 workload，对比受管通道与 Legacy 基线：

- 并行度：`1`、`16`、`128`、`512`。
- Record size：`128 B`、`1 KiB`、`16 KiB`。
- Split 数：并行度的 `1x`、`10x`、`100x`。
- Checkpoint interval：`10 s`、`60 s`。
- Command load：稳态、`10x` 突发和 mailbox 满后恢复。
- 运行时间：稳态至少 30 分钟、包含 failover 至少 2 小时、soak 至少 24 小时。

退出标准为：吞吐下降不超过 3%，CPU 与稳态 heap 增加不超过 5%，checkpoint p99 增加不超过
5% 或 100 ms（取较大值），admission p99 不超过 5 ms，每个已认证 managed component 内的
operation thread 不执行 connector callback，不突破任何配置容量，并且 24 小时 soak 中
assignment 不出现无界增长。Reader 与 coordinator 全量认证时必须端到端满足 operation-thread
标准。

## 灰度与回滚

1. 保持 `enabled: false`，先冻结 Legacy 基线。
2. 先只在承载 `FakeSource` workload 的非生产集群开启功能，完成恢复、rescale 和 mailbox saturation 测试。
3. Kafka 通过 conformance 与性能 gate 后，只灰度一个真实 workload。
4. 每次只扩大一种 workload；其他作业显式选择 `LEGACY`。
5. 触发停止条件时，立即禁止新部署选择受管通道。

不要把受管 checkpoint 恢复到 Legacy 通道。需要可恢复回滚时，应维持同一受管 selection 直到灰度
作业 drain 完成，或者从更早的兼容 Legacy checkpoint、savepoint 或初始 source position 启动。
修改集群功能开关不会迁移运行中的作业，但下一次恢复或 failover 会重新选择通道，并拒绝另一通道
写入的 checkpoint（两个方向都如此）。在恢复原配置之前，该作业无法从这些 checkpoint 恢复。

协议版本 1 明确拒绝任意自定义 `SourceEvent` payload。依赖该能力的连接器必须继续留在 Legacy
通道，直到引擎提供版本化 event codec。因此每个受管 capability 都必须显式声明
`usesSourceEvents(...)`：声明为 `true` 的连接器会在部署期的通道选择阶段直接失败，而不是等到运行
期发出第一个 event 时才抛异常。
