# Web UI

## 从这里开始

建议把 [REST API 与 Web UI](./rest-api-and-web-ui.md) 作为运维入口页先读完。那一页会先解释什么时候启用 HTTP 服务、接下来该看哪些 REST API 页面，以及 Web UI 在日常运维里的位置。

本页聚焦 Web UI 各个界面本身，以及当前内置控制台的能力边界。

## 访问

访问 Web UI 前，需要先在 `seatunnel.yaml` 中开启 SeaTunnel Engine HTTP 服务：

```yaml
seatunnel:
  engine:
    http:
      enable-http: true
      port: 8080
```

然后访问：

```text
http://<host>:8080/#/overview
```

如果配置了 `context-path`，需要把它放在 hash 路由之前：

```text
http://<host>:8080/<context-path>/#/overview
```

路由存放在 URL fragment 中，正常情况下只保留在客户端。但有些客户端会对整条 URL 做百分号编码，
把 fragment 当作路径的一部分发送——Safari 重新请求 hash 路由时就是这样，聊天工具、wiki 页面和
Markdown 预览也有同样行为——`/#/overview` 于是变成 `/%23/overview`。对于这类 `GET` 或 `HEAD`
请求，SeaTunnel 会返回 `302` 以及 `Location: <context-path>/#<route>`，Web UI 依然可以正常打开。
不带 fragment 的路径走的是 REST API，例如 `GET /overview` 返回的是集群 JSON 而不是 UI。

重定向地址是根据配置的 `context-path` 生成的，因此当 Web UI 通过某个前缀对外暴露时，请配置
`context-path`；反向代理在转发前剥掉的前缀不会体现在重定向地址里。

## 概述

Apache SeaTunnel 的 Web UI 是 SeaTunnel Engine 的可视化巡检控制台。它可以帮助运维人员查看集群概览、运行中和已完成作业、作业详情页、日志、实时 DAG 指标，以及 worker 和 master 节点状态。

Web UI 在可视化巡检之外，也提供常用运维操作：可以提交和恢复作业，并为运行中作业提供需要确认的 cancel、stop 和 savepoint 控件。自动化场景或 UI 未暴露的工作流仍请使用 REST API 或命令行。

**访问控制。** 会改变状态的控件（提交、恢复、stop、savepoint、cancel、Worker tag 更新）调用的是与命令行相同的 REST 接口，仅受节点上配置的 REST 认证保护。安装包自带的 `config/seatunnel.yaml` 默认开启 HTTP 且未启用认证，因此任何能访问 REST 端口的人都可以在浏览器中触发这些操作。在把 Web UI 暴露到可信网络之外之前，请按照 [安全](./security.md) 启用 `enable-basic-auth` 和 HTTPS（可选客户端证书）。
![overview.png](../../../images/ui/overview.png)

## 能力总览

| UI 区域    | 当前能力                                                                                                              |
| ---------- | --------------------------------------------------------------------------------------------------------------------- |
| Overview   | 查看集群版本、slot 使用、worker 数量和作业数量                                                                        |
| Jobs       | 通过配置文本或上传文件提交作业、从 checkpoint 或 savepoint 状态恢复启动作业、查看运行中和已完成作业、分页浏览作业列表、进入作业详情 |
| Job Detail | 查看 DAG、作业指标、异常文本、作业配置、checkpoint 概览与历史、日志，以及开启后的实时可观测指标                       |
| 监控 | 刷新作业、槽位和节点的即时指标，并可查询连接器配置规则与 HTTP 服务状态 |
| Workers    | 查看 worker 节点系统监控信息，并更新当前节点 tags                                                                     |
| Master     | 查看 master 节点系统监控信息                                                                                          |

## 作业

### 提交作业

Jobs 页面默认展示运行中和已结束的作业列表。点击「提交作业」（Submit Job）可以打开提交面板，无需离开列表页。用户可以粘贴 JSON、HOCON 或 SQL 任务配置，也可以上传 `.json`、`.conf`、`.config` 或 `.sql` 配置文件。

同一个面板也支持从 checkpoint 或 savepoint 状态恢复启动作业：选择恢复模式并填写来源作业 ID 后，会发送明确的 REST 参数 `restoreMode=CHECKPOINT|SAVEPOINT` 和 `restoreSourceJobId=<existing-job-id>`，因此提交的配置仍需与被恢复的作业匹配。Web UI 不会为 checkpoint 恢复传递目标作业 ID，因此引擎会创建新的作业 ID；savepoint 恢复会保留来源作业 ID。

### 运行中的作业

“运行中的作业”模块列出当前正在执行的 SeaTunnel 作业。用户可以查看作业 ID、作业名称、创建时间、状态，并进入具体作业的详情页。

列表会周期性刷新，并支持分页。Action 列提供 `View`、`Stop`、`Savepoint` 和 `Cancel` 控件。`Stop` 发送不带 savepoint 的平滑停止请求，`Savepoint` 通过 savepoint 停止作业，`Cancel` 面向异常场景发送强制停止请求。所有会改变状态的操作都需要确认，并会在页面展示状态反馈。

### 作业详情

作业详情页包含五个主要 tab：

- **Overview**：展示作业 DAG、source 和 sink 吞吐指标、flush signal 指标，以及开启可观测性后的 vertex 或 edge 实时指标。
- **Exception**：当作业失败或上报异常时，展示异常文本。
- **Configuration**：展示引擎暴露的运行时作业配置。
- **Checkpoints**：展示 checkpoint 计数、最近完成的 checkpoint、最近的 savepoint 和 checkpoint 历史记录。仅当所有 pipeline 都存在对应可恢复状态时，页面才会提供独立的 checkpoint 或 savepoint 恢复操作。来源作业达到结束状态（`FINISHED`、`FAILED`、`CANCELED` 或 `SAVEPOINT_DONE`）之前，这些操作保持禁用；提交恢复请求时引擎还会再次检查状态。启用后的操作会打开提交面板，并自动带入来源作业 ID 和恢复模式。
- **Log**：展示引擎日志 API 返回的作业日志文件。

如果提交恢复请求时引擎仍认为来源作业处于运行中，会返回 HTTP `400` 和 `restoreSourceJobId=<id> is still <STATUS>; stop or cancel the source job before restoring from its checkpoint state`，提交面板会显示该信息。如果来源作业已经结束，但 checkpoint 状态已被清理，提交面板则会显示引擎返回的 `No checkpoint found` 错误。

#### 实时可观测性（Realtime Observability）

在 Job Detail 页面中，DAG 图支持展示“最近 N 分钟”的实时指标（默认 3 分钟，最大 10 分钟）：

- **节点忙碌度**：Source/Transform/Sink 的忙闲比例（例如 Source Read/Idle，Transform Busy，Sink Busy）。
- **边的下游等待占比**：当作业在某些位置插入了队列（例如 async boundary 队列、sink 前拆分 IO 队列）时，边会根据下游等待占比与队列填充率进行着色/加粗。
- **交互**：点击节点或边可在右侧抽屉查看该对象的实时曲线与关键字段。
- **Pin 实时图**：可从抽屉 pin 一条或多条数值指标，关闭抽屉后 Overview 上仍保留实时折线。图表按量纲拆分（占比 / 耗时 / 条数），同量纲才叠线对比。Pin 生命周期、6 条上限与共享轮询成本见：[实时指标图](live-metrics-chart.md)。

> 该能力需要作业侧开启 `env.engine.observability`（或满足默认开启条件），并按需配置 `async_boundaries`、`split_sink_io` 等。
> 详细配置与指标说明请参考：[实时可观测性](realtime-observability.md)。

运行时图的设计边界与大 DAG 降级规则请参考：[运行时执行图](runtime-execution-graph.md)。

### 已完成的作业

“已完成的作业”模块展示已进入终态的作业，例如 finished、failed、cancelled 或 savepoint done。用户可以回看历史记录，并进入详情页查看配置、异常文本、引擎保留的指标和日志。

![finished.png](../../../images/ui/finished.png)

## 工作节点

### 工作节点信息

“工作节点”模块展示 worker 节点的系统监控信息。可以用它查看 worker 地址、资源状态和引擎暴露的运行时健康信号。

表格展示进程 CPU、堆内存已用/上限、物理内存、GC 次数、线程数和槽位。
点击**详情**可查看全部系统监控字段，以及资源管理器快照中的可用/总计 CPU
和堆内存资源、心跳 CPU/内存使用率、标签和运行中作业数。

窄屏下可横向滚动工作节点表格。详情列随数据一起滚动，不再遮挡数据，较长的
槽位说明会在列内换行。仍可使用现有的侧边栏折叠控件。

- 固定槽位 Worker 展示已用/总计及空闲槽位；动态槽位 Worker 仅展示已用
  槽位并标注“动态”，已跟踪槽位数量并不代表容量。
- 缺失值显示为 `—`，而非零。只有监控或只有资源快照的 Worker 仍会显示；
  接口不可用时会显示警告并清除旧值。资源快照不可用不代表集群为空。
- 上次请求完成后每 30 秒刷新一次，同时最多执行一轮刷新。点击**刷新**
  可立即更新。浏览器标签页隐藏时暂停轮询，恢复可见时重新刷新；若已有
  请求正在执行，则等待该轮完成后再开始新一轮。离开页面后停止轮询。
  表格在客户端分页，Worker 页面每轮刷新由浏览器发送两个 HTTP 请求。
  服务端监控接口会并发向每个集群成员发送一次 RPC，因此 n 个成员
  对应 O(n) 次 RPC，而非固定成本。响应使用同一个截止时间收集
  （`seatunnel.engine.health-metrics-timeout-seconds`，默认 3 秒）；
  超时的成员会以带有 `timeout` 错误标记的条目返回。浏览器的 6 秒
  超时不会取消服务端操作。此 UI 变更不修改后端 RPC 或超时行为。
- 监控与资源管理器数据为独立采样。**资源响应时间**为 Master 构建响应的
  时间，并非 Worker 最近一次心跳的时间，不能用于判断心跳新鲜度。

这是基于现有系统监控和 [`/resource/workers`](./rest-api-v2.md) 接口的只读视图。
暂不包含任务与 Worker 的关联下钻或历史指标。管理节点页面仅展示系统监控
详情，不请求 Worker 资源数据。

以下截图展示实际 UI，使用确定性的 Cypress REST 测试数据，并非真实集群。
表格包含固定槽位和动态槽位 Worker；缺失的监控值显示为不可用，而不是零。

![使用测试数据的 Worker 表格](../../../images/ui/workers.png)

![使用测试数据的 Worker 详情](../../../images/ui/workers-details.png)

在窄屏上，可以收起侧边栏并水平滚动表格，查看槽位信息或访问详情按钮。

![使用测试数据的窄屏 Worker 表格](../../../images/ui/workers-narrow.png)

Workers 页面还可以更新本地 worker（即响应当前 Web UI 请求的那个成员）的 tags。该行在标签列中
会标记为**当前节点**；点击**选择**即可把它的 tags 载入表格上方的 **Worker Tags** 面板，每行一个
`key=value` tag，然后使用需要确认的**更新 Tags** 或**清空 Tags**。面板调用
`/update-local-member-tags` 并携带该成员的
UUID，因此只有当 Web UI 正是由被更新的成员提供服务时请求才会被接受。远端 worker 仅用于查看；
如需修改某个目标节点的 tags，请访问该节点自己的 Web UI 地址。

更新会整体替换 tag 映射。编辑前请刷新；选择节点后其他人修改的 tags 可能会被覆盖。tags 会通过系统监控接口公开，
只可用于非敏感的调度元数据。

**限制：** 如果通过负载均衡或反向代理访问 Web UI，且其后端有多个 master，那么只有实际响应本次
请求的成员可以编辑，对其他成员的 tag 更新都会被拒绝。编辑 tags 时请直接访问目标成员。

## 监控

**即时指标**在进入页面或点击「刷新指标」时取一次快照。概览展示当前主节点、节点上报数、运行中和等待中作业、
固定槽位用量和已用动态槽位。节点表展示进程 CPU、JVM 堆内存、槽位、待处理调用、Hazelcast 操作队列和
JVM 线程。动态槽位不计入固定容量。

页面读取 `/overview`、`/system-monitoring-information` 和 `/resource/workers`，各接口独立采样。
接口不可用或节点采集超时时，不把缺失指标显示为零。页面不会在后台轮询，也不会保存指标历史。

**诊断工具**保留原有只读功能：

- 查询 `source`、`sink` 和 `transform` 插件的 Connector OptionRule 元数据，包括必填项、可选项、条件规则和值约束。
- 查看安全过滤后的 HTTP 服务状态，包括 HTTP、HTTPS、context path、动态端口、basic authentication 和 mutual TLS 开关。

密码、token、证书路径、keystore 凭据等敏感信息不会在页面展示。

## 管理节点

### 管理节点信息

“管理节点”模块展示 master 节点的系统监控信息。可以用它查看当前 master 侧运行状态和引擎暴露的资源信号。

![master.png](../../../images/ui/master.png)

## 下一步

- [REST API 与 Web UI](./rest-api-and-web-ui.md)
- [REST API V2](./rest-api-v2.md)
- [运行时执行图](./runtime-execution-graph.md)
- [实时指标图](./live-metrics-chart.md)
- [作业生命周期 API](./rest-api-job-lifecycle.md)
- [安全](./security.md)
