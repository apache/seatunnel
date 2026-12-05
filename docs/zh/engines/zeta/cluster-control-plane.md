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

- `raft`：内嵌仲裁控制面，也是默认值。控制器通过 Apache Ratis 复制强类型元数据日志，Worker 通过心跳与租约注册，过期进程会被围栏隔离，节点之间使用引擎自有的 gRPC 协议通信。
- `hazelcast`：现有的 Hazelcast 控制面。读取 `hazelcast*.yaml`，维护成员视图，不持久化权威元数据。需要显式选择。

在 `seatunnel.yaml` 中选择后端：

```yaml
seatunnel:
  engine:
    cluster:
      backend: raft
```

发行包自带的 `seatunnel.yaml` 已包含单控制器的 `raft` 配置，全新安装无需额外配置即可启动仲裁面。
需要保留 Hazelcast 控制面时（例如升级已有集群或在 Kubernetes 上部署），显式设置 `backend: hazelcast`。

## 当前可用性

`backend: raft` 在独立进程中运行仲裁面：控制器复制元数据、选举协调者并围栏过期 Worker，Worker 不启动 Hazelcast 成员。引擎客户端提交的作业已能在这套控制面上部署、运行并结束，包括成员定向的任务通信，以及流水线清理阶段仍会拉取的任务指标。

REST v2 在两套控制面上都提供，路径与返回结构相同。仲裁面上，协调者绑定的请求由 leader 直接处理；
follower 会把请求代理到 leader 的 REST 端口，端口通过协调者 RPC 面查询，因此动态 REST 端口也能工作。
日志、线程栈、日志级别和本节点指标等节点本地接口由客户端实际访问的控制器或 Worker 直接处理。
集群级日志列表（`/logs`）由 leader 处理，并向每个能解析出 REST 端口的成员扇出：控制器与 Worker
各自绑定监听器并回答节点本地的端口查询，因此无论请求落在哪个节点，Worker 的日志都会出现在列表里。
读取单个日志文件（`/logs/<文件>`）仍在被调用节点本机完成。在同一个进程里同时运行控制器与 Worker
（`master_and_worker`，发行包默认）时，控制器保留配置的 REST 端口，Worker 取配置范围内下一个空闲端口，
因为两个监听器不能共用一个端口；对端仍通过端口查询找到 Worker。

以下能力仍只在 Hazelcast 控制面上提供：

- 已废弃且默认关闭的 REST v1 不提供。
- 仲裁控制面本期不支持 Kubernetes 部署与混合集群；发行包中的 Kubernetes 配置显式设置
  `backend: hazelcast`。
- 不支持 Worker 标签（`/update-tags`），接口会返回可操作的错误。
- 仲裁面暂不收集集群健康指标（`/system-monitoring`）；节点上的 `/metrics` 仍返回本节点样本。
- `cluster.backend` 为 `raft` 时 Hazelcast 成员仍会拒绝启动，避免节点静默运行第二套未复制的控制面。

动态上传连接器包在仲裁控制面上可用。开启 `connector-jar-storage.enable` 后，引擎客户端把包发给
协调者，协调者写入 `connector-jar-storage-path`，并在上传返回前通过引擎 RPC 传输把同一标识发到每个
已注册 Worker。共享存储模式下的引用计数与 Hazelcast 控制面一致。标识中携带的是协调者本机的绝对路径，
因此控制器与 Worker 应配置相同的 `connector-jar-storage-path`（或相同的 `SEATUNNEL_HOME`），并保证
每个节点都可写。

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
        rpc-port: 5804
      worker:
        heartbeat-interval: 5s
        lease-timeout: 60s
        rpc-failure-threshold: 2
        host: host1
        rpc-port: 5805
```

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `cluster.backend` | `raft` | 控制面后端，可选 `raft` 或 `hazelcast`。 |
| `cluster.name` | `seatunnel` | 集群名称，名称不同的节点不会加入同一集群。 |
| `cluster.node-id` | 无 | 本节点在 `controller.voters` 中的 id，控制器角色必填。 |
| `cluster.controller.voters` | 无 | 有投票权的控制器，格式 `id@host:port`，端口为 Ratis 传输端口。 |
| `cluster.controller.metadata-dir` | 无 | 元数据日志、快照与 blob 的目录，控制器角色必填。 |
| `cluster.controller.coordinator-eligible` | `true` | 该控制器是否可以被选举为 Leader。 |
| `cluster.controller.election-timeout` | `5s` | 选举超时，支持 `ms`、`s`、`m`、`h` 单位。 |
| `cluster.controller.rpc-port` | `5804` | 控制器对外提供引擎 RPC 的端口。它与 `voters` 里的仲裁端口分开，用于 Worker 注册心跳和引擎 RPC。 |
| `cluster.worker.heartbeat-interval` | `5s` | Worker 心跳周期。 |
| `cluster.worker.lease-timeout` | `60s` | Worker 租约。Worker 在 0.8 倍该值后自我隔离，早于协调者在租约加安全余量后的围栏。 |
| `cluster.worker.rpc-failure-threshold` | `2` | 连续明确传输失败次数达到该值即快速判定失联，不必等待租约到期。 |
| `cluster.worker.host` | 本机主机名 | Worker 向协调者公布的地址。配置后同时作为 Worker 引擎 RPC 监听绑定的网卡；不配置时绑定所有网卡并公布本机主机名。 |
| `cluster.worker.rpc-port` | `0` | Worker 的引擎 RPC 端口。`0` 表示由操作系统分配空闲端口，协调者从注册地址中获知实际端口；防火墙无法开放端口段时配置固定端口。 |

`controller.voters` 既接受 YAML 列表，也接受逗号分隔的字符串，便于以标量形式生成配置的环境使用。

控制器一旦成为已就绪的 Leader，还会定时评估 Worker 租约。超过 `worker.lease-timeout` 加安全余量
未续约的 Worker 会被写入元数据日志并被围栏隔离，下一个 Leader 看到的是同一份成员状态；失去
Leader 身份的控制器同时停止接受写入和评估租约。已结束作业的历史只能由 Leader 提交一条指明
作业 ID 的记录来清理，因此各副本删除的是完全相同的条目，不会按本机定时器各自清理而分叉。

## 从 Hazelcast 控制面升级

5.0.0 起默认后端改为 `raft`。已有集群如果既没有声明 `backend`，也没有控制器 voter 列表，启动会直接
报错，而不会静默拆成多个单节点仲裁集群。报错会给出两条出路：

- 在 `seatunnel.yaml` 中加入 `cluster.backend: hazelcast`，保持 Hazelcast 控制面不变；
- 用 `seatunnel-config-convert.sh --input hazelcast.yaml --metadata-dir <dir>` 把 Hazelcast 成员
  转换为控制器 voter，并用相同的 `--cluster-id` 初始化每个控制器的元数据目录。

全新单节点安装不需要上述步骤：发行包的 `seatunnel.yaml` 已列出 `1@localhost:5803`，首次启动会自动
初始化元数据目录。

## 启动校验

当 `backend: raft` 时，以下情况会在启动时报错并给出可操作的提示：

- `controller.voters` 为空，或两个 voter 使用了相同的 id 或地址；
- 控制器节点缺少 `cluster.node-id`、其 id 不在 `voters` 中，或缺少 `controller.metadata-dir`；
- 多于一个 voter 的节点使用 `master_and_worker`：合并节点上的数据面停顿会引发反复选举，应把控制器与 Worker 分进程部署；
- `worker.heartbeat-interval` 或 `controller.election-timeout` 不短于 `worker.lease-timeout`。

`cluster.backend` 为 `raft` 时，直接启动 Hazelcast 成员会被拒绝，报错中会给出启动仲裁节点的脚本，避免装配错误的进程再提供一套控制面。

当 `backend: hazelcast` 时不校验该节，因此已有配置中无关的 `cluster` 键不受影响。

引擎 RPC 握手还会校验 `worker-mode`：声明不同模式的节点会被拒绝，报错中给出双方的模式，避免混合
集群把任务静默调度到错误类型的 Worker 上。

## 任务面传输

检查点确认、任务状态上报和 Schema 变更触发都需要从任务发往协调者。这些操作已被收敛为“操作体就是
一帧引擎 RPC”，因此执行上下文可以通过引擎 gRPC 传输发送，而不再依赖 Hazelcast 操作服务；未配置该
传输时仍走原有的 Hazelcast 路径，序列化格式保持不变。

仲裁 Worker 还通过同一套接口把指标快照与作业事件上报给协调者，因此任务进度不再依赖 Hazelcast
事件缓冲。协调者仍可向 Worker 拉取某个任务组或作业的指标，Worker 用其任务持有的指标上下文生成
与 Hazelcast 控制面一致的压缩载荷返回。

成员定向操作（例如 Source Reader 向另一个 Worker 上的枚举器注册）同样由传输层路由：帧里带有发送方
地址，Reader、Writer 与 Committer 无需 Hazelcast 操作服务即可找到对端。

节点只注册自己提供的 RPC 表面：控制器响应协调者方法，Worker 响应面向 Worker 的任务、资源与检查点
方法。协调者专用的处理器在 Worker 上被调用（或反之）时，会返回指明节点角色的控制面错误。

## 使用集群角色参数启动

在仲裁控制面上，`seatunnel-cluster.sh` 保留 `-r/--role` 参数，角色决定本进程启动哪个仲裁组件，
并且不会启动 Hazelcast 成员：

| 角色 | 组件 |
| --- | --- |
| `master` | 一个控制器：只做元数据复制与作业协调。 |
| `worker` | 一个数据面 Worker。 |
| `master_and_worker` | 同一进程内启动控制器与 Worker，用于单控制器安装。 |

```bash
./bin/seatunnel-cluster.sh -r master
./bin/seatunnel-cluster.sh -r worker
```

多控制器集群必须把 `master` 与 `worker` 分进程部署；voter 多于一个时，合并角色节点会在启动时报错。
本地模式（`-m local`）即使选择 `raft` 后端也始终使用进程内的 Hazelcast 成员。专用的
`seatunnel-quorum-controller.sh` 与 `seatunnel-quorum-worker.sh` 可直接启动同样的组件。

## 运行控制器进程

仲裁控制器作为独立进程运行：它复制元数据、选举协调者并围栏失联 Worker，但不执行数据面任务。

```bash
./bin/seatunnel-quorum-controller.sh
SEATUNNEL_CONFIG=/etc/seatunnel/seatunnel.yaml ./bin/seatunnel-quorum-controller.sh
```

脚本以发行包为 classpath 启动 `SeaTunnelQuorumController`，配置取自 `$SEATUNNEL_CONFIG`（默认
`config/seatunnel.yaml`）。它要求 `cluster.backend: raft`，且 `cluster.node-id` 出现在
`cluster.controller.voters` 中、`cluster.controller.metadata-dir` 指向可写目录。以下情况会被拒绝：
本地模式配置、`hazelcast` 后端、仅 Worker 角色、缺少 node-id，以及多控制器集群中尚未初始化的元数据
目录 —— 这种情况下先用同一个 `--cluster-id` 格式化每个控制器。进程会打印组 ID 与地址，然后等待被
选举为 Leader；收到 SIGTERM 时关闭 Ratis 服务并释放 `controller.lock`。

## 运行 Worker 进程

仲裁 Worker 作为独立进程运行，不启动 Hazelcast 成员。它先从控制器发现集群 ID，在
`cluster.worker.host` 与 `cluster.worker.rpc-port` 上绑定引擎 RPC 监听，把该地址注册给协调者，
并按 `cluster.worker.heartbeat-interval` 续租。

```bash
./bin/seatunnel-quorum-worker.sh
SEATUNNEL_CONFIG=/etc/seatunnel/seatunnel.yaml ./bin/seatunnel-quorum-worker.sh
```

该进程要求 `cluster.backend: raft`、集群角色不是 `master`，并且至少有一个控制器已是就绪的
Leader：选举进行中时 Worker 无法注册。它通过 gRPC 提供面向 Worker 的任务与资源方法，向协调者上报
任务状态、指标与作业事件，并按 `slot-num` 提供固定数量的 slot。如果连续 0.8 倍
`cluster.worker.lease-timeout` 内没有一次心跳成功，Worker 会自我隔离并停止数据面，早于协调者围栏。

## 查看仲裁状态

`seatunnel-metadata.sh quorum status` 向控制器查询实时视图：

```bash
./bin/seatunnel-metadata.sh quorum status \
  --voters "1@host1:5803,2@host2:5803,3@host3:5803" \
  --metadata-dir /data/seatunnel/metadata
```

目录不在本机时可用 `--cluster-id <uuid>` 代替 `--metadata-dir`。命令输出 Leader、当前任期，以及每个
副本的角色、提交位置和落后量 —— 落后量是副本提交位置与组内最高提交位置之差：

```text
leader: 1
term: 7
replicas:
  1 host1:5803 LEADER commit=152 lag=0
  2 host2:5803 FOLLOWER commit=152 lag=0
  3 host3:5803 FOLLOWER commit=151 lag=1
```

命令通过 Raft 的组管理 API 读取，因此任一可达的 voter 都能回答；没有控制器响应时以非零状态退出。
`leader: none` 或 `CANDIDATE` 角色表示正在选举或已失去多数派。

### 变更控制器成员

增加或删除控制器是一次提交的配置变更，因此各副本最终持有相同的 voter 列表，`quorum status`
也能看到。`--voters` 只需能连接到组即可；命令会先读取组内当前配置，再执行变更。

```bash
# 增加控制器
./bin/seatunnel-metadata.sh quorum controller add \
  --voters "1@host1:5803,2@host2:5803,3@host3:5803" \
  --controller 4@host4:5803 --metadata-dir /data/seatunnel/metadata

# 删除控制器
./bin/seatunnel-metadata.sh quorum controller remove \
  --voters "1@host1:5803,2@host2:5803,3@host3:5803,4@host4:5803" \
  --controller 4 --metadata-dir /data/seatunnel/metadata
```

新增控制器要先启动：使用同一个集群 ID，元数据目录已用 `format` 初始化，并且
`cluster.controller.voters` 包含它自己。新控制器以 Follower 加入，Leader 将其日志追平后才提交更大的
配置，因此新控制器始终不可达时变更不会完成。删除控制器应在其余多数派健康时执行，成功后再停止该进程；
被删除的进程会继续运行到被停止，但已不计入多数派。随后更新其余节点的
`cluster.controller.voters` 并重启，使下次启动使用已提交的列表。最后一个控制器不能被删除；已经是
voter 或还不是 voter 的 id 在发送请求前就会被拒绝。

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
