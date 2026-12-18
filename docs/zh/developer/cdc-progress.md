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

# 实验性 CDC 进度契约

SeaTunnel CDC Source 可以通过 `org.apache.seatunnel.api.cdc` 中的实验性类型提供最新运行进度。
本文介绍进度报告的内容以及 Zeta 的采集方式。Checkpoint 和恢复行为保持不变。

本次引擎变更提供进度采集机制。当前版本中的内置 Connector 均未实现 `CdcProgressProvider`。
只有 Source 主动接入后，Zeta 才能采集其进度。

## 所有权

Reader 和 Enumerator 报告不同类型的事实，且互不推断对方的状态：

- Reader 报告自身生命周期、当前 split、已消费位置、该位置最近一次变化的时间以及最新源事件时间。
- Enumerator 报告快照发现和分配状态、split 数量、剩余工作以及有界的活动 split 明细。

split 分配完成并不能证明 Reader 已进入追赶或增量读取阶段。

## Provider 保证

Source 通过 `SupportCdcProgress` 标记声明能力，其 Reader 或 Enumerator 实现
`CdcProgressProvider#getCdcProgress()`，并满足以下要求：

- **非阻塞。** 返回 Connector 已经维护的快照，不执行数据源访问、网络访问、checkpoint 或其他
  阻塞 I/O，也不获取记录处理或 split 分配持有的锁。
- **线程安全。** 采集可以与任何 Reader 或 Enumerator 回调并发执行。
- **不可变。** 报告及其中的值都是不可变的。报告不引用 Connector 的可变 offset 对象，坐标在构造
  报告时复制。
- **真实。** 只有当前运行时状态能够证明时才使用 `EXACT`。缺失、过期、不支持或近似的值如实标记，
  不用零或猜测代替。
- **首个报告前可为空。** 返回 `null` 表示报告尚不可用。

每个 `CdcProgressValue` 独立携带精度：

| 精度 | 含义 |
| --- | --- |
| `EXACT` | 当前 Connector 状态可以准确证明该值。 |
| `BEST_EFFORT` | 该值可用于诊断，但不能保证完全精确。 |
| `UNSUPPORTED` | Connector 无法提供该值。 |
| `UNAVAILABLE` | 支持该值，但本次观测时暂不可用。 |

`EXACT` 和 `BEST_EFFORT` 总是包含非空 payload；`UNSUPPORTED` 和 `UNAVAILABLE` 不包含 payload。

## 位置

`CdcProgressPosition` 在明确的位置类型（例如 `MYSQL_BINLOG`）和 schema 版本下保留 Connector
原生坐标。消费者不能假设不同类型使用相同字段，也要允许同一类型下 `BEST_EFFORT` 与 `EXACT`
值的字段不同：配置的时间戳起始位置只包含时间戳，直到首条消费记录将其替换为完整的原生坐标。

位置 payload 只能包含 binlog position、GTID、LSN 或时间戳等 offset 坐标，禁止包含凭证、连接 URL
或其他认证信息。

Reader 的已消费位置是其最近观测到的位置，不是已完成 checkpoint 的位置；位置不变化本身不能证明
源端延迟、反压或数据源停滞。

## Reader 生命周期

`CdcProgressLifecycle` 由 Reader 正在处理的 split 推导，因此各启动模式下含义一致：

| 生命周期 | 含义 |
| --- | --- |
| `UNKNOWN` | 尚未分配 split。 |
| `SNAPSHOT` | Reader 正在读取快照 split。已消费位置为 `UNAVAILABLE`，split 水位由 Enumerator 报告。 |
| `CATCH_UP` | Reader 正在消费变更流，但尚未越过必须遵守的快照高水位。 |
| `INCREMENTAL` | Reader 只消费变更流。 |
| `COMPLETED` | Reader 已完成所有将收到的 split，并已发出不再有元素的信号。有界作业的每个 Reader 都会到达该阶段；无界作业中，未持有变更流 split 的 Reader 在 Enumerator 无更多 split 可分配时到达该阶段。 |

### 各启动模式的预期报告

| 启动模式 | Reader 生命周期顺序 | Enumerator 快照状态 | 首条记录前 → 后的已消费位置 |
| --- | --- | --- | --- |
| `initial` | 收到变更流 split 的 Reader：`UNKNOWN` → `SNAPSHOT` → `CATCH_UP` → `INCREMENTAL`；当 Reader 并行度大于增量并行度时，其余 Reader：`UNKNOWN` → `SNAPSHOT` → `COMPLETED` | `DISCOVERING` → `ASSIGNING` → `COMPLETED`；增量阶段保留计数 | 快照期间 `UNAVAILABLE` → `BEST_EFFORT`（最小快照水位）→ `EXACT` |
| `snapshot-only` | `UNKNOWN` → `SNAPSHOT` → `COMPLETED` | `DISCOVERING` → `ASSIGNING` → `COMPLETED` | 始终 `UNAVAILABLE` |
| `earliest`、`latest`、`specific`、`timestamp`、`committed-offset` | `UNKNOWN` → `INCREMENTAL` | `NOT_APPLICABLE`；计数为 `UNSUPPORTED` | `BEST_EFFORT`（配置或解析出的起始 offset）→ `EXACT` |

`CATCH_UP` 只出现在快照阶段之后。当变更流起始 offset 已等于最大快照高水位时，Reader 跳过该阶段，
直接报告 `INCREMENTAL`。

恢复后的生命周期同样由恢复的 split 推导：未完成的快照 split 报告 `SNAPSHOT`，变更流 split 在仍需
越过快照水位时报告 `CATCH_UP`，否则报告 `INCREMENTAL`。恢复的起始位置在首条消费记录前为
`BEST_EFFORT`。契约没有单独的恢复中状态，也不报告恢复来源。

## Enumerator 快照分配

`CdcSnapshotAssignmentStatus` 由 Enumerator 拥有：

| 状态 | 含义 |
| --- | --- |
| `NOT_APPLICABLE` | 该启动模式没有快照阶段。 |
| `DISCOVERING` | 仍在发现表或将表切分为 split。 |
| `ASSIGNING` | 已创建的 split 正在等待 Reader。 |
| `COMPLETED` | 所有快照 split 已分配。运行中计数表示仍在读取的 split 数量。 |

已分配、已完成、运行中、已准备待分配以及尚未分块的表计数分别报告，避免延迟分块被一个含糊的
剩余计数掩盖。存在的计数不为负；仅当三者均为 `EXACT` 时才校验 `assigned == completed + running`。
活动 split 明细最多保留 `CdcEnumeratorProgressReport.MAX_ACTIVE_SPLITS` 条；`activeSplitsTruncated`
表示是否有明细被省略，聚合计数仍描述完整状态。

## Zeta 中的运行时采集

Zeta 按 `print-execution-info-interval` 的监控周期采集报告，并在活动 Coordinator 上只保留每个
Reader 和 Enumerator 的最新报告：

- Reader 报告由各 Worker 上的 `TaskExecutionService` 采样，按 Worker 合并后通过一次操作发送到
  Coordinator。每个 Worker 最多存在一个未完成请求。
- Enumerator 报告使用 Coordinator 所有的采集路径。Coordinator 根据作业计划和 slot 分配确定
  Enumerator Task Group 所在的成员（可能是自身），并向其请求报告。未实现 `SupportCdcProgress` 的
  Source 不会被轮询。
- Coordinator 将每个 Source Task 绑定到指定的 Worker 和部署实例。Master 切换后，从对应的
  Worker 获取活动部署 ID。报告不能创建新任务条目。替换 Pipeline 所有者时会清除原绑定和样本。
- 每个被接受的报告都包含 Task 标识、Source Vertex、执行 attempt、attempt 内序列号和观测时间。
  对于相同 owner 和 Task，更低的 attempt 或同一 attempt 内不递增的序列号会被忽略。
- 所属 Pipeline 清理时（包括 savepoint 之后）报告会被删除。只有已注册的活动 Pipeline 接受报告，
  延迟报告不能重新创建已删除的作用域；Master 清理会使 Coordinator generation 失效，旧 generation
  捕获的回调不能向新 generation 发布报告。
- 单个 Provider 失败不影响其他 Task，单次采集失败也不会停止后续监控周期。不识别采集操作的成员会
  拒绝请求；对应的 Worker 请求记录 WARN 日志，后续周期重试。
- 线路编码按名称编码枚举，并将帧限制为 100,000 条报告和每个原生位置 1,024 个字段。超限或格式
  错误的帧会被拒绝，不影响 Source、checkpoint 或 savepoint 状态。

本切片不会通过 REST、CLI 或 metrics 暴露存储的报告。

## 当前限制

- 该契约和报告类型仍为实验性，Connector 验证期间可能变化。
- Reader 报告不包含 checkpoint 位置和恢复位置。
- 没有统一的数值型延迟；消费者按位置类型比较原生位置。
- Coordinator 存储不保留历史，也不跨并行 Reader 聚合。
