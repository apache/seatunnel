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

例如，当 `context-path: /console` 时，Web UI 的访问地址为：

```text
http://<host>:8080/console/#/overview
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
| 监控 | 查看节点和槽位即时指标、按角色筛选、编辑当前 Worker 的标签 |
| 主题 | 在浅色和深色模式之间切换 |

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

## 监控

监控页是节点健康的统一入口。顶部显示当前主节点、指标上报覆盖、已上报的最高 JVM 堆使用率和
单节点最大待处理调用数；集群和作业总量仍在概览页。可按节点角色筛选、按地址或标签搜索，并按
CPU、堆内存和积压指标排序。旧的 `#/managers/workers` 和 `#/managers/master` 链接仍可访问，
会跳转到监控页的对应筛选。

- 同时承担当前 Master 和 Worker 的成员只显示一行，标记两个角色。Worker 身份来自资源快照；
  无法确定角色的成员仍在「全部」中可见，不默认认定为 Worker。
- 点击**详情**查看物理内存、GC、JVM 线程、完整的原始指标和 Worker 资源快照，包括标签、心跳资源使用率
  和运行中作业数。固定槽位显示已用、总量和空闲；动态槽位只显示已用。
- 进入页面或点击**刷新**时，各读取一次 `/system-monitoring-information` 和 `/resource/workers`。
  筛选、排序、翻页不重复取样。直接进入 Master 或 Worker 视图（包括通过旧管理页书签进入）时，
  默认每 30 秒自动刷新。直接进入全部节点视图时默认关闭自动刷新。切换筛选条件会保留当前选择。
  标签页隐藏或详情打开时暂停自动刷新。
  同时最多一轮请求，离开页面后停止轮询。
- 两个接口独立采样。不可用显示为 `—`，不显示为零；节点指标采集超时时仍可显示有效的 Worker 资源。
  资源响应时间不代表最近心跳时间。服务端仍按既有共享超时向每个成员发起一次监控 RPC。页面不保留历史指标。
- Worker 资源不可用时，可点**查看全部上报节点**，直接查看当前快照中有健康指标的成员，不重新采集，也不推断
  Worker 身份。点击**显示全部节点**可查看未上报的成员。

只允许编辑提供当前 Web UI 连接的 Worker 标签。打开它的**详情**，点击**编辑标签**，然后确认
**更新标签**或**清空标签**。请求通过 `/update-local-member-tags` 携带成员 UUID，以免更新到其他节点。
编辑远端 Worker 时需直接连接目标节点。更新会整体替换标签映射；编辑前请刷新，且不要把敏感数据写入标签。

连接器配置规则和 HTTP 服务状态不再出现在监控页面，仍可通过 [REST API](./rest-api-v2.md) 查询。

### Hazelcast

打开**监控 → Hazelcast**（`#/operations/hazelcast`）查看只读快照。仅该页面请求
`GET /monitoring/hazelcast`。响应包含服务端时间 `now`（毫秒时间戳）和成员列表
`members`，每个成员包含地址及采样或错误。采集范围以提供服务的成员所见为准，无法发现其视图之外的隔离节点。
各请求共用健康指标采集超时。HTTP 节点复用响应 5 秒，各成员复用采样 30 秒，手动刷新不一定产生新采样。
可开启每 30 秒自动刷新，页面隐藏或打开详情时暂停。

- **成员与分区**：对照主地址、采样时间、成员数和本地分区安全状态。只有主节点采样有效且主地址无分歧时，
  才展示统一的集群安全状态、迁移标记和拓扑计数。计数仅代表该进程的观测。两次采样的间隔不是切主耗时，
  Zeta 协调服务是否激活需单独查看。
- **IMap 状态存储**：按存储和成员查看主条目、备份条目和估算堆内存，不返回键值。缺采时显示小计，
  主地址有分歧时需选择单个成员查看。
- **执行器**：查看队列、剩余容量和执行增量。仅对同一地址、UUID 和执行器的不同采样计算增量，
  计数回退时不计算。排队且执行计数未增长需要复查，不代表线程死锁。

超过 90 秒的采样不参与统计。采集超时、成员不可用（包括旧版本不支持采集操作）或 UUID 变化均不代表成员已离开。

## 浅色与深色模式

Web UI 提供浅色和深色两种模式,页头语言选择器旁边的太阳/月亮按钮可以在两者之间切换。它是一个切换按钮:无障碍名称为“深色模式”(随界面语言本地化),按下状态会告知屏幕阅读器当前是否处于深色模式。

选择会保存在浏览器中(`localStorage`),刷新页面后依然生效,默认为浅色模式。主题适用于概览、作业、作业详情和监控页面,包括作业图和指标面板。

## 下一步

- [REST API 与 Web UI](./rest-api-and-web-ui.md)
- [REST API V2](./rest-api-v2.md)
- [运行时执行图](./runtime-execution-graph.md)
- [实时指标图](./live-metrics-chart.md)
- [作业生命周期 API](./rest-api-job-lifecycle.md)
- [安全](./security.md)
