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

# 配置 Worker 作业进程隔离（实验性）

在 `config/seatunnel.yaml` 中启用进程模式并重启 Worker。默认的 `standalone` 在 Worker 内用线程执行任务。`process` 让同一 Worker 上同一作业的所有任务组共享一个子 JVM。子 JVM 不注册为集群成员，Master 仍向父 Worker 申请 slot。架构图、调用时序和故障恢复见[进程模式运行架构](../../architecture/engine/process-resource-manager.md)。

## 启用和估算容量

标准发行包将 `seatunnel-resource-manager-process` 放在 `resource-managers/seatunnel-worker-process`。使用自定义发行包时，请将相同版本的模块加入 Worker 的类路径。缺少模块时，启用了进程模式的 Worker 会启动失败。

```yaml
seatunnel:
  engine:
    worker-resource-manager: process
    job-process-limit: 3
    job-process-max-slots: 4
    job-process-max-concurrent-starts: 2
    job-process-heap-mb: 512
    job-process-max-heap-mb: 768
```

| Worker 配置 | 默认值 | 作用 |
| --- | --- | --- |
| `worker-resource-manager` | `standalone` | `process` 启用按作业隔离。单独启动的 Master 不加载进程模块 |
| `job-process-limit` | `1` | 同时占用名额的作业数上限，必须为正整数。首个 slot 预留名额，首次部署启动进程 |
| `job-process-max-slots` | `0` | 单个作业在本机最多占用的 slot 数。0 表示只受 Worker 可用 slot 限制 |
| `job-process-max-concurrent-starts` | `0` | 已预留但尚未就绪的 JVM 数量上限。0 表示沿用进程数上限 |
| `job-process-heap-mb` | `512` | 子 JVM 默认最大堆，单位为 MiB，必须为正整数 |
| `job-process-max-heap-mb` | `0` | 允许作业请求的最大堆，单位为 MiB。0 表示使用默认堆。显式配置的上限不能低于默认堆 |

示例中，每个 Worker 最多接纳三个作业，其中最多两个可以同时等待启动。每个作业在本机最多占四个 slot。即使第一个作业占满四个 slot，它也只使用一个 JVM。规划容量时，还要为父 Worker、所有子 JVM 的堆外内存、线程栈和操作系统留出空间。

可以在作业配置中请求不同的堆上限。以下作业在每个参与执行的 Worker 上申请 256 MiB 的子 JVM 堆。请求必须为正整数。Master 申请 Slot 时携带该值，跳过上限不足的 Worker。Worker 复核申请，未指定时采用本机默认值。

```hocon
env {
  job.process.heap.mb = 256
}
```

例如，Worker 允许的最大堆为 16 GiB，作业申请 2 GiB，则首次分配按 2 GiB 预留启动内存。同一作业追加 Slot 复用原有堆和 IPC 额度，不能中途改堆。首次部署成功并取得新样本后，Worker 按实测可用内存判断后续启动。启用 cgroup 后，按整个进程的硬限制预留，并扣除采样已计入的实际用量。

## Linux cgroup v2 硬限制

默认关闭。启用时请给每个 Worker 分配独立、可写的 cgroup v2 子树。父级需启用 `cpu` 和 `memory` 控制器，新建的叶节点需支持设置交换空间、整组 OOM 处理和 `cgroup.kill`。以下配置添加到同一 `seatunnel.engine` 下。

```yaml
job-process-cgroup-root: /sys/fs/cgroup/seatunnel/worker-1
job-process-cpu-millis: 1000
job-process-memory-mb: 1024
job-process-total-cpu-millis: 2500
job-process-total-memory-mb: 3072
```

- `job-process-cgroup-root` 默认为空，必须填写绝对路径。`job-process-cpu-millis` 和 `job-process-memory-mb` 默认为 0。三项需要一起配置。每个子进程至少分配 10 毫核，进程内存必须大于允许的最大堆。配置不完整或无法应用限制时，Worker 会拒绝启动或部署。
- `job-process-total-cpu-millis` 和 `job-process-total-memory-mb` 默认为 0，分别表示不限制该项总预算。设置预算需要启用单进程硬限制。每项预算除以对应单进程限制后向下取整，再与 `job-process-limit` 取最小值，结果至少为 1。示例中 CPU 预算只能容纳两个子进程。
- Worker 在启动 JVM 前创建独立的叶节点，进程退出后回收。子 JVM 沿用 Worker 的操作系统账号，请使用可信的连接器。

## IPC 与并发调优

以下三组配置均位于 `seatunnel.engine`，仅对进程模式生效。可只写需要调整的项。修改后重启 Worker。

```yaml
job-process-ipc:
  segment-size-kb: 128
job-process-flow-control:
  max-concurrent-barriers: 8
worker-load-protection:
  min-available-memory-mb: 1024
```

每个通道的预算取两者中较小值，即 `父 JVM 最大堆 × heap-ratio / 有效进程数上限` 和 `子 JVM 申请堆 × child-heap-ratio`。Worker 在分配首个 Slot 时预留，直至该作业释放进程名额。双向窗口和每个方向的一份编解码缓冲超出预算时，按比例缩小三个窗口和消息上限，每个方向单独保留 64 KiB 用于续约。

例如，父堆 4 GiB、进程上限 2、子堆 512 MiB，默认通道预算为 384 MiB，单条 Checkpoint 消息约可用 54.8 MiB。消息还须能放入所属窗口。分段不会绕过整条消息的限制。缩放后消息上限不足 1 MiB 时拒绝该配置或申请。预算不覆盖反序列化对象和堆外内存。

### `job-process-ipc`

| 配置项 | 默认值 | 作用 |
| --- | --- | --- |
| `heap-ratio` | `0.5` | 父 JVM 最大堆中供所有通道共用的比例 |
| `child-heap-ratio` | `0.75` | 按子 JVM 申请堆大小计算的通道预算比例 |
| `max-message-size-mb` | `64` | 缩放前单条序列化消息的上限，单位 MiB |
| `segment-size-kb` | `64` | 分段大小，单位 KiB，范围 1–1024。分段越小，插入续约消息的机会越多 |
| `ordinary-inflight-mb` | `32` | 普通请求发送窗口，单位 MiB |
| `checkpoint-inflight-mb` | `64` | Checkpoint 发送窗口，单位 MiB |
| `control-inflight-mb` | `64` | 控制消息发送窗口，单位 MiB |
| `max-pending-requests` | `256` | 单端未完成请求上限，最多 65536，须大于两类预留之和 |
| `reserved-control-requests` | `8` | 控制调用预留数，至少 2 |
| `reserved-checkpoint-requests` | `64` | Checkpoint 预留数，至少 1 |
| `request-timeout-ms` | `60000` | RPC 超时。嵌套调用提前超时，默认 55 秒 |
| `checkpoint-byte-wait-timeout-ms` | `5000` | 等待 Checkpoint 字节额度的时长，须小于嵌套调用超时 |
| `handler-threads` | `32` | 通用请求处理线程数 |
| `checkpoint-handler-threads` | `16` | Checkpoint 专用处理线程数 |

### `job-process-flow-control`

| 配置项 | 默认值 | 作用 |
| --- | --- | --- |
| `max-concurrent-split-requests` | `8` | Reader 并发申请 Split 的上限 |
| `max-concurrent-barriers` | `16` | 并发 Barrier 调用上限，同时受子进程堆和剩余线程数限制 |
| `max-concurrent-checkpoint-callbacks` | `64` | Checkpoint 并发回调上限，同时受预留请求数限制 |
| `max-concurrent-lifecycle-requests` | `4` | 生命周期操作的独立并发额度 |
| `reserved-nested-handlers` | `4` | 通用线程中为嵌套调用保留的数量 |

所有并发数必须为正。`handler-threads` 减去 Split、生命周期和嵌套调用的额度后，至少还要有一个线程可处理 Barrier。调整前后可用 [IPC 与准入基准](./benchmark.md#作业进程-ipc-与准入) 对比吞吐与续约尾延迟。

## 负载保护与排查

进程模式自动启用负载保护。使用早期实验配置的用户需移除 `worker-load-protection.enabled`。以下是默认值。

```yaml
worker-load-protection:
  sample-interval-ms: 5000
  max-sample-age-ms: 15000
  max-system-cpu-usage: 0.8
  max-system-memory-usage: 0.8
  max-jvm-heap-usage: 0.8
  max-disk-usage: 0.9
  min-available-memory-mb: 0
  max-gc-time-ms: 1000
  overload-samples: 3
  recovery-samples: 6
  max-ipc-pending-ratio: 0.75
  max-ipc-byte-usage: 0.75
```

比例范围为 `(0, 1]`，采样间隔必须小于样本有效期。无有效样本、内存或磁盘超限、单周期 GC 累计达到阈值时，暂停分配。CPU 或父堆连续 `overload-samples` 次过高也会暂停分配，连续 `recovery-samples` 次恢复健康后解除。`min-available-memory-mb` 指分配后需保留的空闲内存。

任一通道的未完成请求或字节用量达到阈值时，暂停启动新 JVM 和向该作业分配更多 Slot。健康作业仍可复用已有 JVM。保护机制不会终止正在运行的任务。

通过 REST API v2 `GET /resource/workers` 查看 `processAdmission`。

- `available` 按默认堆估算，`availableStarts` 为不考虑启动内存时的名额。结合 `remainingMemoryBytes`、`defaultHeapMb`、`maxHeapMb` 和 `cgroupMemoryMb`，可以判断更小的申请能否通过。
- `ipcBudgetBytes` 和 `ipcReservedBytes` 为 Worker 的 IPC 总预算和预留量。`ipcInboundBytes`、`ipcOutboundBytes`、`ipcPendingRequests` 是当前占用量。
- `reserved` 为已占用的进程名额，`rejected` 为累计拒绝数，`reason` 和 `sampleAgeMillis` 用于查看限制原因和样本年龄。Master 根据 `workerId` 与 `sequence` 忽略过期快照。

更多配置见[分离模式集群部署](./separated-cluster-deployment.md)。
