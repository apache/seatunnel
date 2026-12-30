---
sidebar_position: 9
---

# 升级 SeaTunnel（Zeta）

## 概述

本文介绍如何将 SeaTunnel Engine（Zeta）从一个已发布版本升级到另一个已发布版本。采用“停止后恢复”的方式：为每个正在运行的流式作业创建保存点（Savepoint），停止集群，安装新版本，启动后从保存点恢复作业。

示例升级路径：**3.0.0 升级到 3.1.0**。

适用范围：Zeta 引擎、流式作业。本文不涉及 Flink 和 Spark 引擎、两个版本混合运行的集群，以及 Kubernetes 和 YARN 的特定部署方式。已验证的内容请参见[验证依据与限制](#验证依据与限制)。

:::caution 警告
保存点能否恢复取决于作业使用的连接器。升级前，请阅读作业所用连接器相关的不兼容变更。
:::

## 升级前准备

1. **阅读不兼容变更。** 阅读[不兼容变更](../../introduction/concepts/incompatible-changes.md)文档中当前版本与目标版本之间的相关条目。对于 3.0.0 升级到 3.1.0，相关条目列在 `dev` 章节下（该章节汇总了自 3.0.0 以来的变更；文档没有单独的 `3.1.0` 章节）。请特别关注运行环境要求、恢复后的运行时指标计数器、`-i` 变量语法、原生 CLI 帮助命令的退出码、REST API 分页参数校验，以及 Helm Chart 中 REST API 的默认值。

2. **检查每个节点上的 Java 版本。** 3.0.0 基于 Java 8 构建，3.1.0 要求 Java 11 或更高版本。在 Java 8 上运行时，3.1.0 的启动脚本会终止并提示 `Error: SeaTunnel requires Java 11 or newer, but Java 8 was detected.` 请检查自定义的 `jvm_options` 文件，移除 Java 11 已删除的参数，因为 JVM 遇到无法识别的参数会拒绝启动。

3. **记录正在运行的作业**：作业 ID 以及提交作业时使用的配置文件。恢复作业时需要使用相同的作业 ID 和配置文件。查看作业列表请参见[用户命令](user-command.md)。

4. **备份** `config` 目录、已安装的连接器 jar 包以及 Checkpoint 存储目录。各类状态的存储位置请参见 [Checkpoint 存储](checkpoint-storage.md) 和[状态存储与恢复](state-storage-and-recovery.md)。如果通过基于文件的 MapStore 持久化 IMap（在 `hazelcast.yaml` 中配置），也请备份该目录。

5. **将新版本安装包放在单独的目录中。** 不要覆盖正在运行的安装目录，以便需要时回滚。

6. **在新版本安装包中安装作业所需的连接器。** 发布包不包含所有连接器。缺少连接器时恢复作业会失败，并出现类似 `Plugin PluginIdentifier{engineType='seatunnel', pluginType='source', pluginName='LocalFile'} not found` 的错误。

7. **有选择地迁移配置。** 将现有的 `seatunnel.yaml`、`hazelcast*.yaml` 和 `jvm_*options` 与新版本的默认配置进行对比，只复制自己修改过的设置。新安装必须使用与旧版本相同的 Checkpoint 存储，因为恢复时需要从中读取保存点。

## 升级步骤

1. **在旧版本上为每个流式作业创建保存点：**

   ```shell
   ${SEATUNNEL_HOME}/bin/seatunnel.sh -s <jobId>
   ```

   保存点完成后作业会停止。提交作业的客户端会输出 `Job (<jobId>) end with state SAVEPOINT_DONE`。如果启用了 REST API，也可以按[状态存储与恢复](state-storage-and-recovery.md)中的说明查询处于该状态的已完成作业。

   :::caution 警告
   升级前不要通过取消（cancel）作业来停止作业。取消会删除作业的断点信息，之后无法再用 `-r` 恢复该作业。请参见[用户命令](user-command.md)。
   :::

2. **停止旧版本的所有集群节点。** 请参见[用户命令](user-command.md)中关于停止集群的说明。

   :::caution 滚动升级期间的任务取消
   如果 master 或 worker 仍在运行旧版本，延迟到达的取消请求可能会误停恢复后复用同一 `TaskGroupLocation` 的任务组。对于正在运行的任务组，旧版 worker 返回布尔值 `true`，因此即使 master 已升级，也只能按位置取消任务组。旧版 master 同样只按位置取消任务组。

   恢复作业前，请将所有 master 和 worker 升级到支持按 `executionId` 取消任务组的版本。双方都支持该功能时，master 每次重试都使用首次请求时的执行 ID，worker 会忽略针对旧执行实例的取消请求。
   :::

3. **启动新版本。** 在新版本自己的目录中、使用 Java 11 或更高版本启动，并使用上一节准备好的连接器和配置。启动方式请参见[用户命令](user-command.md)中关于启动集群的说明。等节点注册完成后再提交作业。

4. **恢复每个作业**，使用相同的配置文件和作业 ID：

   ```shell
   ${SEATUNNEL_HOME}/bin/seatunnel.sh --config <作业的配置文件> -r <jobId>
   ```

   客户端会输出 `Start with SAVEPOINT, load checkpoint state from job client`，作业以原来的作业 ID 继续运行。

本流程不适用于批处理作业。请在停止集群之前等待批处理作业运行结束。

## 升级后验证

1. **检查作业状态。** 每个恢复的作业应从 `PENDING` 变为 `RUNNING`。请参见[用户命令](user-command.md)中查看作业状态的说明。
2. **检查输出。** 将恢复后的作业写入目标端的数据与预期进行对比，例如核对行数或抽查记录。不要只依赖运行时指标计数器，因为恢复后计数器可能从零重新开始。请参见[不兼容变更](../../introduction/concepts/incompatible-changes.md)。
3. **检查新节点的日志**中是否有错误，尤其是找不到插件（`not found`）的错误。

## 回滚

:::caution 警告
本节的步骤尚未验证，仅根据保存点和安装目录的工作方式推导而来。依赖这些步骤之前，请先在测试环境中验证。
:::

在确认升级成功之前，请保留旧的安装目录和 Checkpoint 存储的备份。

1. 停止新版本的所有集群节点。
2. 恢复备份的 Checkpoint 存储目录，使保存点回到升级前的状态。
3. 使用原来的配置、连接器和 Java 版本启动旧版本。
4. 使用 `-r <jobId>` 和原来的配置文件恢复作业。
5. 如果配置了基于文件的 IMap 持久化，也请恢复其备份目录。[不兼容变更](../../introduction/concepts/incompatible-changes.md)中关于基于文件的 IMap 存储的条目（包含在 3.1.0 发布文档的 `dev` 小节下）指出：新版本写入的持久化 WAL 数据可能无法被旧版本读取。该条目涉及的作业状态类在 3.0.0 中已位于相同的包内，因此预计不会影响此版本组合，但尚未验证。

恢复后的作业已经写入目标端的数据会保留。如果作业曾在新版本上运行过，请考虑重复数据，或对目标端进行核对。

## 验证依据与限制
本文所依据的测试环境如下：

- **安装包：** `apache-seatunnel-3.0.0-bin.tar.gz`（SHA-512 `2825b9ef0708dcbb3c2cab238b8ed39b41fce0eb4d01582c026c57cec8cef9b047875c38ea5a03b6483737213cd49f8c6130f59c2ad6b689669ccb10cd5356e6`）和 `apache-seatunnel-3.1.0-bin.tar.gz`（SHA-512 `ca855b7934c375146cdaec9ff0f86e030350210b1391c4fbebea10d472008046b4ca7d05bc4decd5fd2e5f8e57bcde22de79f26ad21bf2d00efbc018c5b613d8`），均来自 Apache 下载站点。
- **连接器：** 旧节点使用 3.0.0 版本、新节点使用 3.1.0 版本的 `connector-fake`、`connector-file-local` 和 `connector-assert`。3.1.0 安装包自带 `connector-fake`、`connector-console` 和 `connector-cdc-base`，但不包含 `connector-file-local` 和 `connector-assert`。测试脚本会把场景所需但缺少的连接器从 Maven Central 安装到 3.0.0 安装包中，3.1.0 安装包中缺少的两个连接器则是手动复制的。
- **Java：** 两个节点均使用 Temurin 11.0.33.1。Java 8 检查使用的是 OpenJDK 1.8.0_514。
- **系统：** Ubuntu 24.04，x86_64。
- **测试场景：** `tools/upgrade_compatibility/scenarios` 中的 `generic-fake-localfile`：流式 `FakeSource` 到事务型 `LocalFile` 的作业，并行度为 1，Checkpoint 间隔 3000 毫秒，使用本地文件 Checkpoint 存储，单节点同时作为 master 和 worker。输出通过批处理 `Assert` 作业检查。
- **命令：** `OLD_SEATUNNEL_VERSION=3.0.0 CURRENT_DIST_ARCHIVE=<已添加两个连接器的 3.1.0 安装包> bash tools/upgrade_compatibility/run_upgrade_compatibility.sh`

各步骤的验证状态：

| 步骤 | 依据 |
|---|---|
| 新版本要求 Java 11，在 Java 8 上会明确报错 | 已测试：在 Java 1.8.0_514 上运行 3.1.0 的集群启动脚本 |
| 保存点会使作业停止 | 已在 3.0.0 上测试，并见[状态存储与恢复](state-storage-and-recovery.md) |
| 新版本安装包中必须安装连接器 | 已测试：缺少连接器时恢复失败 |
| 使用相同的配置文件和作业 ID 恢复 | 已使用 `FakeSource` 到 `LocalFile` 的作业测试 3.0.0 到 3.1.0；仓库 `tools/upgrade_compatibility` 中的升级兼容性场景覆盖类似流程 |
| 恢复后的输出检查 | 已使用 `Assert` 作业测试 |
| 回滚 | 尚未验证 |
| 回滚时的基于文件的 IMap 持久化 | 来自不兼容变更说明和 3.0.0 源码结构，尚未验证 |

以下情况未做任何测试：多节点集群、使用 HDFS 或 S3 的 Checkpoint 存储、Kubernetes 和 YARN、CDC 连接器，以及旧节点使用 Java 8、新节点使用 Java 11 的运行方式（测试中两个版本均运行在 Java 11 上）。