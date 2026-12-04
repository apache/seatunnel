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

# 集群控制面

SeaTunnel Engine 在控制面中保存集群元数据。目前提供两种后端：

- `hazelcast`：现有的 Hazelcast 控制面。读取 `hazelcast*.yaml`，维护成员视图，不持久化权威元数据。
- `raft`：内嵌仲裁控制面。控制器通过 Apache Ratis 复制强类型元数据日志，Worker 通过心跳与租约注册，过期进程会被围栏隔离，节点之间使用引擎自有的 gRPC 协议通信。

在 `seatunnel.yaml` 中选择后端：

```yaml
seatunnel:
  engine:
    cluster:
      backend: hazelcast
```

## 当前可用性

`backend: raft` 会被解析并校验，但当前版本仍然启动 Hazelcast 控制面。因此选择 `raft` 会在启动时明确报错，而不是在运维人员以为元数据已复制的情况下静默运行 Hazelcast。在后续变更把仲裁控制面接入引擎之前，生产环境请保持 `hazelcast`。

## 仲裁配置

该节的其余配置只用于仲裁控制面，`hazelcast` 会忽略它们：

```yaml
seatunnel:
  engine:
    cluster:
      backend: raft
      name: seatunnel
      node-id: "1"
      controller:
        voters: ["1@host1:5803", "2@host2:5803", "3@host3:5803"]
        metadata-dir: /data/seatunnel/metadata
        coordinator-eligible: true
        election-timeout: 5s
      worker:
        heartbeat-interval: 5s
        lease-timeout: 60s
        rpc-failure-threshold: 2
```

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `cluster.backend` | `hazelcast` | 控制面后端，可选 `hazelcast` 或 `raft`。 |
| `cluster.name` | `seatunnel` | 集群名称，名称不同的节点不会加入同一集群。 |
| `cluster.node-id` | 无 | 本节点在 `controller.voters` 中的 id，控制器角色必填。 |
| `cluster.controller.voters` | 无 | 有投票权的控制器，格式 `id@host:port`，端口为 Ratis 传输端口。 |
| `cluster.controller.metadata-dir` | 无 | 元数据日志、快照与 blob 的目录，控制器角色必填。 |
| `cluster.controller.coordinator-eligible` | `true` | 该控制器是否可以被选举为 Leader。 |
| `cluster.controller.election-timeout` | `5s` | 选举超时，支持 `ms`、`s`、`m`、`h` 单位。 |
| `cluster.worker.heartbeat-interval` | `5s` | Worker 心跳周期。 |
| `cluster.worker.lease-timeout` | `60s` | Worker 租约。Worker 在 0.8 倍该值后自我隔离，早于协调者在租约加安全余量后的围栏。 |
| `cluster.worker.rpc-failure-threshold` | `2` | 连续明确传输失败次数达到该值即快速判定失联，不必等待租约到期。 |

`controller.voters` 既接受 YAML 列表，也接受逗号分隔的字符串，便于以标量形式生成配置的环境使用。

控制器一旦成为已就绪的 Leader，还会定时评估 Worker 租约。超过 `worker.lease-timeout` 加安全余量
未续约的 Worker 会被写入元数据日志并被围栏隔离，下一个 Leader 看到的是同一份成员状态；失去
Leader 身份的控制器同时停止接受写入和评估租约。已结束作业的历史只能由 Leader 提交一条指明
作业 ID 的记录来清理，因此各副本删除的是完全相同的条目，不会按本机定时器各自清理而分叉。

## 启动校验

当 `backend: raft` 时，以下情况会在启动时报错并给出可操作的提示：

- `controller.voters` 为空，或两个 voter 使用了相同的 id 或地址；
- 控制器节点缺少 `cluster.node-id`、其 id 不在 `voters` 中，或缺少 `controller.metadata-dir`；
- 多于一个 voter 的节点使用 `master_and_worker`：合并节点上的数据面停顿会引发反复选举，应把控制器与 Worker 分进程部署；
- `worker.heartbeat-interval` 或 `controller.election-timeout` 不短于 `worker.lease-timeout`。

当 `backend: hazelcast` 时不校验该节，因此已有配置中无关的 `cluster` 键不受影响。

引擎 RPC 握手还会校验 `worker-mode`：声明不同模式的节点会被拒绝，报错中给出双方的模式，避免混合
集群把任务静默调度到错误类型的 Worker 上。

## 转换 Hazelcast 配置

已有部署的集群名与成员列表写在 `hazelcast.yaml` 中。转换工具读取该文件，输出可粘贴进
`seatunnel.yaml` 的 `seatunnel.engine.cluster` 段：

```bash
./bin/seatunnel-config-convert.sh \
  --input config/hazelcast.yaml \
  --metadata-dir /data/seatunnel/metadata
```

每个显式的 `tcp-ip` 成员转换为一个投票控制器，按列表顺序编号；成员地址中的 Hazelcast 端口会被
丢弃，因为该端口随 Hazelcast 控制面一起消失。Raft 传输端口由 `--controller-port` 指定（默认
`5803`），所有控制器一致。`--output <file>` 把 YAML 写入文件而不是标准输出。

只有 `tcp-ip` 成员列表可被转换。multicast、云发现与 Kubernetes 发现在运行时才确定成员，转换工具会
报告发现到的加入方式并停止，而不是编造投票列表；请在 `tcp-ip` 中列出控制器，或手工编写投票列表。

## 查看与初始化元数据目录

控制器把元数据写入 `cluster.controller.metadata-dir`：`cluster.id` 标记、`raft/` 下的 Raft 日志
与快照，以及 blob 数据。以下两个操作都不需要启动集群：

```bash
./bin/seatunnel-metadata.sh inspect --file /data/seatunnel/metadata/raft/snapshot
./bin/seatunnel-metadata.sh format --metadata-dir /data/seatunnel/metadata --cluster-name seatunnel
```

`inspect` 可移植地渲染快照：从控制器或备份复制一个即可解码。工具按行输出事实：特性级别、控制器、
作业、已结束作业、槽位、Worker 及其隔离原因、清理与错误处理器计数、连接器 jar 引用。输出经过排序
且不含自身时间戳，因此两份输出的 diff 只反映元数据变化。使用 `--output <file>` 可写入文件而不是
标准输出。

`format` 初始化元数据目录，并记录生成的集群 ID 与配置的集群名。属于其他集群的目录在格式化时被拒绝，
控制器启动时还会再次校验，因此重装系统的主机或复用的数据盘不会混入两份元数据日志。记录的集群 ID
同时也是 Raft 组 ID，重启的控制器在同一组下读取原有日志，而不会在同一存储上另建新组。多控制器
集群必须在每个控制器上使用同一个 ID：先在第一个控制器上执行 `format`，再把输出的 ID 通过
`--cluster-id` 传给其余控制器（或复制 `cluster.id` 文件）。目录中记录了其他 ID 的控制器会被拒绝。
运行中的控制器还会持有 `controller.lock`，因此指向同一目录的第二个进程会在打开日志前被拒绝。
两个操作失败时都以非零状态退出，可安全用于运维脚本。
