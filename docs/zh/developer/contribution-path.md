---
title: 贡献路径
---

# 贡献路径

## 为什么需要这篇文档

很多新贡献者不是缺少扩展点，而是缺少一条清晰入口：

- 环境搭建在一页
- connector 开发在另一页
- 社区联系方式散在 README 和 FAQ
- 架构参考又分布在多个目录

这篇文档的目标，就是给出一条稳定的 onboarding 路径。

## 这篇文档适合谁

如果你准备做下面这些事情，建议从本页开始：

- 修文档
- 贡献 connector 或 transform
- 定位并修复性能问题
- 修一个 bug
- 想先知道应该去哪里提问、再决定要不要提 PR

## 从最小可行入口开始

不要一上来就试图看懂整个仓库。先从离你目标最近的那种贡献开始。

### 文档贡献

比较好的起点包括：

- 修 broken link
- 改进 quick start 表达
- 让配置文档和真实 connector option 对齐
- 同时补齐英文和中文文档

建议先看：

- [快速入门总览](../getting-started/overview.md)
- [作业配置指南](../getting-started/job-configuration-guide.md)
- [文档格式规范](./docs-format-specification.md)

### Connector 贡献

比较好的起点包括：

- 修一个 connector 的 option 或文档不一致问题
- 给现有 connector 补一个小能力
- 在研究一个相近 connector 之后，再做全新的 source 或 sink

建议先看：

- [开发自己的 Connector](./how-to-create-your-connector.md)
- [Source Connector 开发指南](./source-connector-development.md)
- [Sink Connector 开发指南](./sink-connector-development.md)

### Transform 贡献

比较好的起点包括：

- 改一个已有 Transform 的 option 或示例
- 修一个聚焦的 schema 或 CDC 相关问题
- 在研究一个相近实现之后，再新增一个 Transform

建议先看：

- [贡献 Transform-V2 插件](./contribute-transform-v2-guide.md)
- [Transform 插件体系](../architecture/transform-plugin-system.md)
- [Transforms 目录](../transforms/overview.md)

### 性能贡献

比较好的起点包括：

- 从已观察到的问题或测得的性能回退出发，而不是随意选择看起来繁忙的方法
- 在开始较大的实现之前，先与社区讨论负载、证据和预期收益
- 先贡献可复现的 Benchmark，再提交性能优化

建议先看：

- [贡献性能优化](./contribute-performance-guide.md)
- [Zeta 基准测试](../engines/zeta/benchmark.md)

### 代码或架构贡献

比较好的起点包括：

- 先稳定复现一个具体 bug
- 先补一个聚焦的测试
- 先研究最小相关模块，再去改引擎

建议先看：

- [搭建开发环境](./setup.md)
- [架构概览](../architecture/overview.md)
- [核心 API 设计](../architecture/core-api-design.md)

## 推荐贡献流程

对大多数贡献者来说，最短且稳妥的路径通常是：

1. 先读你要改的功能对应的用户文档
2. 在本地复现当前行为
3. 在仓库里找一个最相近的已有实现
4. 用最小改动解决一个明确问题
5. 如果是用户可见变更，同时更新 `docs/en` 和 `docs/zh`

通常这比一开始就做大规模重构更容易落地。

## 去哪里提问

不同类型的问题，适合的渠道也不同：

- [GitHub Issues](https://github.com/apache/seatunnel/issues) 适合具体 bug、proposal 和跟踪
- [dev 邮件列表](https://lists.apache.org/list.html?dev@seatunnel.apache.org) 适合长线程设计讨论和项目级决策

如果你不确定去哪里问，通常可以先在 issue 里说明你的具体问题，以及你已经检查过什么。

## Maintainer 最希望你补齐什么

一条贡献如果具备这些信息，通常会明显更容易评审：

- 清楚的问题定义
- 尽量小且聚焦的改动范围
- 精确的配置名和示例
- 测试，或者说明为什么测试不现实
- 英文和中文文档同步更新

对代码贡献来说，不要把无关清理和真实修复混在一起。

### `dev` 分支的审批提示

现有审批、`Build` 检查和合并队列规则继续生效。PR 改到受保护路径时，`Review Policy` 会报告当前提交是否已获得两位 SeaTunnel Committer 的批准。该状态只用于提示，不影响合并资格。检查结果发布在 PR 的当前提交上，合并队列继续使用现有检查。

受保护范围包括 Zeta 的运行代码与启动配置、Flink 和 Spark 的适配与启动代码、共用运行时 API，以及 JDBC、Kafka、MySQL CDC 和共享 CDC、文件模块中指定的读写、恢复与提交路径。PostgreSQL 系还包括 PostgreSQL CDC、openGauss CDC、共用的 PostgreSQL CDC 基础模块，以及 PostgreSQL（含旧版兼容模式）、openGauss、Kingbase、HighGo、Greenplum、CockroachDB、Aurora DSQL 和 Redshift 的 JDBC 方言及对应的 Catalog（如有）。ASF 规则、CI 工作流和动作、审批策略文件也在此范围内。普通连接器路径、文档、大多数测试和 Zeta Web UI 继续按现有规则审批。

工作流从 ASF 管理的 SeaTunnel Committer 团队读取成员名单。仓库维护者需要配置具有该团队成员读取权限的 Actions 密钥 `REVIEW_POLICY_MEMBERS_TOKEN`，受保护的 PR 才能显示批准人数。密钥缺失或名单不可读取时会显示无法评估。要刷新已打开且目标为 `dev` 的 PR，可以手动运行 **SeaTunnel review policy** 并填入 PR 编号。该状态按 PR 的当前提交由事件触发，团队成员变更本身不会重新评估未变化的提交：Committer 名单调整后，请对受影响的已打开 `dev` PR 手动刷新一次，否则在下一次审批事件之前，提示的批准人数可能仍是旧名单的结果。

试运行期间，应确认受保护的 fork PR 在审批与撤销后会刷新结果，普通 PR 继续使用现有规则。已有 PR 可通过同一工作流补跑。未来启用强制门禁前，应单独验证合并时的审批状态，覆盖合并队列和项目团队的备用合并路径。

## 理解 Backend CI 的覆盖范围

Pull Request 上要求通过的 Backend `Build`，映射自 PR head 仓库（通常是贡献者的 fork）中的 `push` workflow；它不是 base 仓库另外执行的一次完整矩阵。

workflow 按下面的规则选择 jobs：

- 推送到 Apache 仓库的 `dev`、`main`、`master` 和数字版本发布分支（例如 `2.3.13-release`）时，强制运行由 API 变更触发的完整后端矩阵
- 修改 API、core、common、format、transform、translation 和根构建文件等具有广泛 API 影响的范围时，运行完整 API 矩阵
- 仅修改 connector 时，通过 changed-module 判断选择集成测试分片；如果命中 unit-test job，该 job 仍会验证所有模块
- connector 集成测试统一由单个 `connector-it` matrix job 运行（覆盖 all-connectors、JDBC、专用 connector 和 updated-modules 分片的 JDK 11 与 17 leg）；`changes` job 只输出被选中的 leg，未选中的分片不会占用 runner，且任一 leg 失败仍会使 `Build` 检查失败
- 由 push 触发的完整 connector 运行只保留 JDK 17 leg，因为受限的完整矩阵无法在相互取消的多次 push 之间（`cancel-in-progress`）完成；定时运行保留两个 JDK，而按范围选择的 connector 变更始终保留两个 JDK
- 每个 matrix job 都设置了 `max-parallel`，以遵守 ASF GitHub Actions 的并发限制（工作流同时运行的 job 数不超过 20，matrix 维度建议不超过 15）：在 `apache/seatunnel` 的完整运行中，`sanity-check` 之后的 job 峰值并发为 20（7 个 singleton job 加 13 个 matrix 上限 leg，其中上限限制的是同时运行的 leg 数，而非创建的 leg 数）。`connector-it` 在 `apache/seatunnel` 上限为 4，在不共享 ASF runner 池的 fork 中为 20，`tools/update_modules_check` 的测试会强制执行这一预算
- 修改 engine 时，沿用现有的 engine 和 connector 集成测试路径
- fork 分支仅修改 `.github/workflows/**`、`tools/update_modules_check/**`、`seatunnel-dist/**` 或 `bin/install-plugin.sh` 时，这些文件本身不会触发所有 connector 集成测试分片；如果变更模块要求运行单元测试，完整 unit-test job 仍可能执行
- 如果 CI 范围判断工具执行失败或返回非法结果，workflow 会回退到完整 API 覆盖

判断一次绿色 Backend `Build` 是否包含所有 connector 集成测试分片前，请先查看该 Build 实际列出的 jobs。

### 如果 Build 检查报 "Workflow run detection failed"

这表示在你的 fork 中找不到 PR head 提交对应的 `Build` workflow 运行，并不是测试失败。可以按以下方式恢复：

1. **fork 的 Actions 被禁用。** 打开你 fork 的 **Actions** 标签页：如果显示启用按钮或账单提示（账户级的账单/额度问题会导致所有仓库的 Actions 被禁用），先处理它——Actions 被禁用期间，fork 里不会运行任何构建。
2. **GitHub 没有为这次 push 创建运行。** 在 fork 的 **Actions** 标签页选择 **Build** workflow，点击 **Run workflow** 并选中 PR 分支；定时的 `Update build status workflow` 会在 15 分钟内把这次运行同步回 PR 的 `Build` 检查。也可以推一个空提交：`git commit --allow-empty -m "Trigger CI" && git push`。
3. **分支基于旧的 `dev`。** rebase 到最新 `dev` 后重新推送。

如果 fork 中已有运行，但检查超过 15 分钟仍处于失败或排队状态，可以请 committer 在仓库的 **Actions** 标签页手动运行一次 `Update build status workflow`。

## 哪类首个贡献更容易落地

这些类型通常更容易合入：

- 改一页文档，并同步 `en` + `zh`
- 修一个 connector 的 option 校验问题
- 补一个缺失的示例或错误提示
- 给已有 bug 补一个聚焦的 unit test 或 E2E test

这些类型通常需要更多上下文：

- 改引擎调度行为
- 大规模 connector 重构
- 修改公开配置名或默认值

## 贡献角色在实践中怎么理解

从日常协作角度看，最重要的演进其实很简单：

- 用户提出问题和缺口
- 贡献者提交修复和改进
- 长期贡献者再逐步更多参与评审和项目方向

对新贡献者来说，最重要的不是正式头衔，而是你的改动是否清晰、聚焦、容易验证。

## 推荐阅读顺序

按目标选择一条路径即可：

- 文档路径：[文档格式规范](./docs-format-specification.md) -> [快速入门总览](../getting-started/overview.md)
- connector 路径：[开发自己的 Connector](./how-to-create-your-connector.md) -> [Source Connector 开发指南](./source-connector-development.md) 或 [Sink Connector 开发指南](./sink-connector-development.md)
- transform 路径：[贡献 Transform-V2 插件](./contribute-transform-v2-guide.md) -> [Transform 插件体系](../architecture/transform-plugin-system.md)
- 性能路径：[贡献性能优化](./contribute-performance-guide.md) -> [Zeta 基准测试](../engines/zeta/benchmark.md)
- 引擎路径：[搭建开发环境](./setup.md) -> [架构概览](../architecture/overview.md)
