---
sidebar_position: 2
title: 集群架构
---

# Kubernetes 集群架构

以下为默认单 Master 架构；可选多 Master 模式见本页 Application HA 章节。

每次提交在目标 Namespace 中创建一组带唯一 application ID 的资源。Job Pod 运行 Master；Worker Pod 不挂载 Kubernetes API token，只通过 Hazelcast TCP 与 Master 通信。

```mermaid
flowchart TB
  client["SeaTunnel Application CLI"]
  api["Kubernetes API Server"]
  image["SeaTunnel application image"]
  checkpoint[("PVC / HDFS / Object storage")]

  subgraph ns["Application Namespace"]
    job["batch/v1 Job"]
    appConfig["自建 Secret / ConfigMap<br/>可选运行时文件"]
    runtimeConfig["ConfigMap<br/>SeaTunnel 运行时配置"]
    service["Headless Service<br/>选择 Master Pod"]
    master["Master Pod<br/>Zeta Master"]
    worker1["Worker Pod 1"]
    workerN["Worker Pod N"]
  end

  client -->|create / status / cancel| api
  api --> job
  job --> master
  appConfig -. 挂载 .-> master
  appConfig -. 挂载 .-> worker1
  appConfig -. 挂载 .-> workerN
  runtimeConfig -. 只读挂载 .-> master
  runtimeConfig -. 只读挂载 .-> worker1
  runtimeConfig -. 只读挂载 .-> workerN
  master -. pod IP .-> worker1
  master -. pod IP .-> workerN
  master -->|create fixed workers| api
  api --> worker1
  api --> workerN
  image -. same immutable runtime .-> master
  image -. same immutable runtime .-> worker1
  image -. same immutable runtime .-> workerN
  worker1 -->|Hazelcast TCP| master
  workerN -->|Hazelcast TCP| master
  master --> checkpoint

  classDef layerBlue fill:#0f1d33,stroke:#5db8e2,stroke-width:2px,color:#f8fbff;
  classDef layerCyan fill:#0c2530,stroke:#2dd4bf,stroke-width:2px,color:#f8fbff;
  classDef layerPurple fill:#1f1a34,stroke:#8d7cf6,stroke-width:2px,color:#f8fbff;
  class client,api layerCyan;
  class ns,job,master,worker1,workerN layerBlue;
  class appConfig,runtimeConfig,service,image,checkpoint layerPurple;
  linkStyle default stroke:#5db8e2,stroke-width:2px;
```

## 资源创建顺序

1. 提交器先校验用户管理的运行时 ConfigMap，再创建 `backoffLimit: 0` 的挂起 Job。
2. 获得 Job UID 后，先创建 Headless Service；配置了 `kubernetes.secret.*` 或
   `kubernetes.configmap.<entry>.data` 时，再创建带 OwnerReference 的 application Secret 与
   ConfigMap。
3. Kubernetes API 确认依赖资源创建成功后，提交器解除 Job 挂起并返回 Job 名称，不等待 Master Pod 就绪。TCP startup probe 使用配置的启动超时等待 Zeta Master，随后 readiness 和 liveness probe 检查 Hazelcast Master 端口；镜像拉取慢、准入或调度问题通过 `status` 和 Pod 事件观察。
4. Master 启动独立 Zeta 集群，通过 Kubernetes API 创建固定数量的 Worker Pod。Master 通过 Kubernetes watch API 观察带 application label 的 Worker Pod，Pod 被删除或进入终止状态时立即上报；Worker 不配置 liveness probe。
5. Worker 通过 Master 的 Pod IP 以 TCP 加入集群并注册 slot；Headless Service 只负责选中 Master Pod。Pod phase 用于故障检测，Zeta 注册仍是 Worker 就绪和 slot 容量的判断依据。
6. 所有 Worker 就绪后，Master 提交唯一的 Zeta 作业。
7. 作业进入终态后，Master 删除 Worker 并退出；Job 状态保留为 `Complete` 或 `Failed`。

## RBAC 边界

提交端身份负责创建 Job、Service，以及自己声明的 Secret/ConfigMap 条目，并执行查询与取消。
Application ServiceAccount 只需要读取 Job 和管理本 application 的 Worker Pod。只有 Master 挂载
ServiceAccount token；Worker 不访问 Kubernetes API。

## 网络与容量

Master 与 Worker 之间必须允许 Hazelcast TCP。使用 NetworkPolicy 时，应放行 application 内 Pod 到 Master 端口，以及 Worker 的 Hazelcast 成员通信。

Master 不提供 task slot。总固定容量为：

```text
application.worker-count × application.worker.slots
```

Pod request 与 limit 使用相同 CPU、内存值。Namespace quota、LimitRange、准入策略和节点可用容量都可能阻止调度。

Job、Secret、ConfigMap 和 Service 的创建请求由 Kubernetes API 同步确认后才会启动 Job。运行时
watch 只观察会被外部控制器改变的 Pod 生命周期；提交请求失败或响应不明确时，只补偿本次提交创建
的资源，不会删除同名的已有资源。

## 所有权与持久数据

自建的 Secret/ConfigMap 和 Service 由 Job 持有，删除 Job 时由 Kubernetes 回收。Worker 由
application 显式清理，并使用 application 标签辅助兜底删除。引用的 ConfigMap 由用户管理，
Master 和 Worker 共同挂载，application 清理后仍会保留。

调用方提供的 checkpoint PVC 不设置 Job OwnerReference，因此成功、失败、取消或 TTL 到期都不会删除 PVC。远程 checkpoint 存储同样独立于 application 生命周期。

## 可选 Application HA

```hocon
kubernetes {
  ha.enabled = true
  master.replicas = 2
  ha.backup-count = 1
}
```

HA 部署两个普通原生 Zeta Master 和固定 Worker Pod。ClusterIP 提供稳定的客户端入口，headless
Service 提供各 Master 独立的发现地址；成员公布自己的 Pod 地址。首次提交前等待两个 Master
及全部 Worker 加入同一集群。HA 模式的调度和备份设置见[配置](configuration.md)。

### 部署与原生运行时

先创建 suspended owner Job，再用服务端确认的 owner UID 创建 Master StatefulSet、Service、
固定 Worker Pod 和生成的配置，最后启动 owner。owner 是唯一原生提交客户端：准备作业图并通过
现有 Zeta 客户端 API 提交固定作业 ID。Master 使用现有 standalone 资源管理器注册 Worker，
不提交作业也不清理 Kubernetes Worker。选举、调度、检查点恢复及任务协议保持不变。

owner 不再是仅观察元数据的进程，它接收作业配置、所需环境变量、Secret/ConfigMap 挂载和插件，
使用配置的 Master 资源、至少 512Mi 内存以及正常 JVM 堆比例。只有 owner 使用 Kubernetes API
令牌，Master 和 Worker 不挂载该令牌。原生 Master 只接收节点发现、端口、slot 和备份所需参数，不接收内联作业配置。

### 提交、切换与清理

- 首次提交等待两个 Master 和固定数量 Worker。Master 替换不会重新提交作业，也不会补充 Worker。
  原生接管保留相同作业 ID。
- 提交意图通过 owner UID 和 resourceVersion 记录一次。Kubernetes 提交权确认丢失时，owner 只能在核验自己持有提交权后提交。原生作业提交确认丢失时，只观察原有作业 ID，不能重提。
  `UNKNOWABLE`、连接异常或历史记录缺失均不表示成功。原生恢复无法完成时，owner 和剩余 Worker
  可能一直运行，必须通过 application `cancel` 释放；未知状态不能触发自动重新提交。
- 原生 `FINISHED`/`SAVEPOINT_DONE`、`FAILED`、`CANCELED` 先持久化，再清理计算资源。
  API 删除失败会重试，清理同时校验 owner UID 和资源 UID，只删除本应用生成的资源。
  用户 PVC 和引用配置不删除；生成的挂载配置保留至 owner Job TTL。
- Worker 为固定且不重启的 Pod，不自动补充。提交之后，Pod 处于 Unknown 或终止处理中不会单独触发终态，owner 会继续观察原有作业。已终止或缺失的固定 Worker 仍可导致部署失败。
  运维人员需要检查应用状态，必要时取消应用以清理剩余资源，并决定是否使用保留的检查点启动新应用。
- HA 清理使用 Worker Pod 配置的终止宽限期，并等待 Kubernetes API 中的计算资源对象消失。删除 API 对象无法阻止隔离节点上的写入。节点不可达或 Pod 被外部强制删除后，向同一目标重新提交前，应先确认旧 Worker 已停止写入，或在 sink 端隔离旧写入者。
- owner 观察作业时会重试短暂的 Kubernetes API 故障。owner Job 被删除或替换时停止观察，不会因提交确认丢失而重提作业。
- 观察到 HA owner 后，应用 cancel 以该 UID 为前置条件并使用 foreground 传播删除该 Job；删除确认不等于已观察到全部依赖消失。

owner Job 不自动重试，以免重复含糊的提交。owner 进程丢失不属于 Master HA：Job 会失败，
Kubernetes 在配置 TTL 到期后回收其依赖，显式取消可以提前删除。本功能不是 Operator。

### 存储与保证边界

所有 Master 必须能访问相同的保留检查点。原生存储语义、重试限制和 sink 正确性不变。
两个 Master 不提供 quorum 或分区写入 fencing。严格网络分区保护、同时丢失两个 Master、
Worker 补充、弹性扩缩、YARN HA 和连接器 fencing 均不在范围内。

### 原生恢复依赖

Application HA 使用未修改的 Zeta 原生引擎，并继承其恢复限制；构建和运行不依赖独立的实验性引擎分支。
Pod 丢失和恢复测试并不能证明所有终态回调重放、checkpoint 计数器或存储读取竞争、旧执行轮次报告、
接管初始化时序都安全。

相关引擎工作由 [#12558](https://github.com/apache/seatunnel/issues/12558) 和
[#12117](https://github.com/apache/seatunnel/issues/12117) 单独跟踪，只覆盖部分 checkpoint 状态协调和
coordinator 生命周期隔离问题，未覆盖上述全部恢复场景。如果在本功能支持的路径中复现引擎正确性缺陷，
必须通过独立引擎修复解决后才能声明该路径安全；仅调整部署的范围并不免除此要求。

### HA 权限

提交端和 owner 使用独立的 namespace 级身份。在 HA 模式下，仅在 owner Pod 上启用 Kubernetes API
令牌的自动挂载，无需集群级权限。HA 集成测试使用以下同一份权限清单：

- [提交端 Role](../../../../en/getting-started/application/kubernetes/ha-submitter-role.yaml)：
  Job `create/get/patch/delete`、Pod `create/list/delete/deletecollection`、StatefulSet `create`、
  Service `create/get`，以及生成的 Secret/ConfigMap `create`。Pod 删除权限用于 owner 缺失时的取消清理。
  HA 部署部分失败时按 owner Job UID 重试删除。创建响应不确定时，先核验仍处于暂停状态的 Job 身份和配置摘要。回滚无法确认时，部署错误会给出待手动核验的 Job 名称。Kubernetes 回收其依赖，因此回滚无需子资源
  `get/delete` 权限。
  引用对象的 Secret/ConfigMap `get` 是可选的校验权限，建议通过 `resourceNames` 限定到需校验的对象；
  缺少此权限时只发出警告，由 Kubernetes 校验挂载。
- [owner Role](../../../../en/getting-started/application/kubernetes/ha-owner-role.yaml)：
  Job `get/patch`、Pod `list/delete`、StatefulSet `get/delete`、Service `list/delete`。
  owner 不创建 Worker，也不通过 API 读取 Secret/ConfigMap；所需文件通过 Pod 挂载提供。

单 Master 和 HA application 的 `cancel` 都先读取 owner Job，因此调用方除了 `delete` 还需要 Job `get`。
读取被拒绝时取消操作失败，不退回无 UID 校验的删除。HA `retrieve` 还需要 Service `get` 以发现 ClusterIP。

管理员在提交前应用并绑定 Role，根据目标部署替换 `seatunnel-apps`、`SUBMITTER` 和 owner ServiceAccount：

```bash
kubectl -n seatunnel-apps apply -f ha-submitter-role.yaml -f ha-owner-role.yaml
kubectl -n seatunnel-apps create rolebinding seatunnel-application-ha-submitter \
  --role=seatunnel-application-ha-submitter --user=SUBMITTER
kubectl -n seatunnel-apps create serviceaccount seatunnel-application-ha-owner
kubectl -n seatunnel-apps create rolebinding seatunnel-application-ha-owner \
  --role=seatunnel-application-ha-owner --serviceaccount=seatunnel-apps:seatunnel-application-ha-owner
```

设置 `kubernetes.service-account = seatunnel-application-ha-owner` 使用该 owner 身份。上述 Role 不授予 RBAC 管理或用户 PVC
创建权限，这些资源仍由管理员负责。

### 验收

在仅平台变更的分支运行 `KubernetesApplicationHaIT`，验证 active/standby Master 丢失、相同作业和
Worker UID、新检查点、LocalFile 精确输出、原生取消、成功/失败清理、API 删除重试及用户资源保留。
故障切换后，使用过期的 owner UID 取消应用应返回 HTTP 409。确认原 Job 没有删除时间戳且检查点
继续推进后，再使用当前身份取消应用。该检查仅验证 Kubernetes 资源的归属，无法证明物理主机
高可用性，也无法阻止网络分区节点继续写入。
