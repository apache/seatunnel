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

# 配置 Worker 作业进程隔离（实验性功能）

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

可以在作业配置中请求不同的堆上限。以下作业在每个参与执行的 Worker 上申请 256 MiB 的子 JVM 堆。请求必须为正整数，超过目标 Worker 的上限会导致部署失败。

```hocon
env {
  job.process.heap.mb = 256
}
```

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

## 负载保护与排查

在 `seatunnel.engine` 下配置 `worker-load-protection`。以下为默认值。将 `enabled` 改为 `true` 即可启用。

```yaml
worker-load-protection:
  enabled: false
  max-system-cpu-usage: 0.8
  max-system-memory-usage: 0.8
  max-jvm-heap-usage: 0.8
  max-disk-usage: 0.9
  min-available-memory-mb: 0
```

使用率阈值取值范围为 `(0, 1]`。`min-available-memory-mb` 是分配后需要保留的非负可用内存量。内存、磁盘或 GC 压力会暂停分配。CPU 或 Worker 堆连续三次采样超限会暂停分配，连续六次回到安全范围才解除压力状态。已运行的作业可以继续执行。

有空闲 slot 的作业也可能排队。通过 REST API v2 的 `GET /resource/workers` 查看 Worker 的 `processAdmission`。

- `reserved` 和 `available` 表示已占用的名额和还可接纳的新作业数。现有作业可以继续复用自己的 JVM，前提是负载和 slot 上限允许。
- `rejected` 为累计拒绝次数。`reason` 标明当前限制，例如进程数、启动并发、负载或旧进程清理。启用采样时，`sampleAgeMillis` 表示距最近一次有效采样的毫秒数。
- `workerId` 和 `sequence` 标识 Worker 实例及其上报顺序。Master 据此忽略旧实例或乱序返回的快照。

更多配置见[分离模式集群部署](./separated-cluster-deployment.md)。
