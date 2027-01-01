# 常见问题解答

## 遇到问题时，应该去哪里获取帮助并加入社区？
建议优先从这些入口进入：

- 问题跟踪：[GitHub Issues](https://github.com/apache/seatunnel/issues)
- 长线程讨论：[dev 邮件列表](https://lists.apache.org/list.html?dev@seatunnel.apache.org)
- 稳定贡献入口：[贡献路径](./developer/contribution-path.md)
- 贡献者入门：[开发环境搭建](./developer/setup.md) 与 [贡献插件](./developer/contribute-plugin.md)

## SeaTunnel 支持哪些数据来源和数据目的地？
SeaTunnel 支持多种数据源来源和数据目的地，您可以在官网找到详细的列表：
SeaTunnel 支持的数据来源(Source)列表：[Source List](./connectors/source-overview.md)
SeaTunnel 支持的数据目的地(Sink)列表：[Sink List](./connectors/sink-overview.md)

## SeaTunnel 是否支持批处理和流处理？
SeaTunnel 支持批流一体，SeaTunnel 可以设置批处理和流处理两种模式。您可以根据具体的业务场景和需求选择合适的处理模式。批处理适合定时数据同步场景，而流处理适合实时同步和数据变更捕获 (CDC) 场景。

## 使用 SeaTunnel 需要安装 Spark 或者 Flink 这样的引擎么？
Spark 和 Flink 不是必需的，SeaTunnel 可以支持 Zeta、Spark 和 Flink 3 种作为同步引擎的选择，您可以选择之一就行，社区尤其推荐使用 Zeta 这种专为同步场景打造的新一代超高性能同步引擎。Zeta 被社区用户亲切的称为 “泽塔奥特曼”!
社区对 Zeta 的支持力度是最大的，功能也更丰富。

## 可以在 Web UI 创建作业吗？

SeaTunnel 引擎（Zeta）内置 Web UI，可查看运行中和已结束的作业、作业详情及集群状态。
创建作业时，先编写作业配置，再通过 CLI 或 REST API 提交。停止作业、创建 Savepoint
和恢复作业也通过 CLI 或 REST API 执行。

| SeaTunnel 版本 | 内置 Web UI 能力 |
| --- | --- |
| [2.3.13](https://seatunnel.apache.org/zh-CN/docs/2.3.13/engines/zeta/web-ui/) | 查看运行中和已结束的作业、作业配置和日志，以及 Master 和 Worker 状态。开启引擎的 HTTP 服务后访问 `/#/overview`。 |
| [3.0.0](https://seatunnel.apache.org/zh-CN/docs/3.0.0/engines/zeta/web-ui/) | 查看作业 DAG、运行配置、异常、日志和已启用的实时指标。 |
| [3.1.0](https://seatunnel.apache.org/zh-CN/docs/3.1.0/engines/zeta/web-ui/) | 提供上述查看能力，并将 `/%23/overview` 等因 URL 片段被编码而产生的路径重定向到 Web UI 路由。 |

访问时使用 Zeta 引擎 HTTP 服务的地址。如果配置了上下文路径，也要带上该路径。
访问和作业管理方式见 [REST API 与 Web UI](./engines/zeta/rest-api-and-web-ui.md)。
需要单独安装的 Apache SeaTunnel Web 子项目已[退役](https://mail-archive.com/dev@seatunnel.apache.org/msg01327.html)。

## SeaTunnel 支持的数据转换功能有哪些？
SeaTunnel 支持多种数据转换功能，包括字段映射、数据过滤、数据格式转换等。可以通过在配置文件中定义 `transform` 模块来实现数据转换。详情请参考 SeaTunnel [Transform 文档](./transforms/overview.md)。

## SeaTunnel 是否可以自定义数据清洗规则？
SeaTunnel 支持自定义数据清洗规则。可以在 `transform` 模块中配置自定义规则，例如清理脏数据、删除无效记录或字段转换。

## SeaTunnel 是否支持实时增量同步？
SeaTunnel 支持增量数据同步。例如通过 CDC 连接器实现对数据库的增量同步，适用于需要实时捕获数据变更的场景。

## SeaTunnel 目前支持哪些数据源的 CDC ？
目前支持 MongoDB CDC、MySQL CDC、Opengauss CDC、Oracle CDC、PostgreSQL CDC、Sql Server CDC、TiDB CDC、DB2 CDC、OceanBase CDC、Vitess CDC等，更多请查阅[Source](./connectors/source-overview.md)。

## SeaTunnel CDC 同步需要的权限如何开启？
这样就可以了。
这里多说一句，连接器对应的 cdc 权限开启步骤在官网都有写，请参照 SeaTunnel 对应的官网操作即可

## SeaTunnel 支持从 MySQL 备库进行 CDC 么？日志如何拉取？
支持，是通过订阅 MySQL binlog 日志方式到同步服务器上解析 binlog 日志方式进行

## SeaTunnel 是否支持无主键表的 CDC 同步？
支持，但有限制。没有唯一键时，下游无法区分两条完全相同的记录，更新和删除可能同时影响这两条记录。对于没有主键的表，基于 JDBC 的 CDC 连接器（MySQL、OpenGauss、PostgreSQL、Oracle、SQL Server、DB2）会回退使用非空的唯一键列作为快照切分列；如果没有合适的键列，则整张表作为一个快照分片读取。也可以通过 `table-names-config.primaryKeys` 或 `snapshotSplitColumn` 显式指定切分列。另有两点限制：并行读取快照需要有这样的键列；开启 `exactly_once = true` 时必须存在主键或非空唯一键，否则作业在启动时报错。

## SeaTunnel 是否支持自动建表？
在同步任务启动之前，可以为目标端已有的表结构选择不同的处理方案。是通过 `schema_save_mode` 参数来控制的。
`schema_save_mode` 有以下几种方式可选：
- **`RECREATE_SCHEMA`**：当表不存在时会创建，若表已存在则删除并重新创建。
- **`CREATE_SCHEMA_WHEN_NOT_EXIST`**：当表不存在时会创建，若表已存在则跳过创建。
- **`ERROR_WHEN_SCHEMA_NOT_EXIST`**：当表不存在时会报错。
- **`IGNORE`**：忽略对表的处理。
  目前很多 connector 已经支持了自动建表，请参考对应的 connector 文档，这里拿 Jdbc 举例，请参考 [Jdbc sink](./connectors/sink/Jdbc.md#schema_save_mode-enum)
  跨 Sink 的行为边界，以及它和 `generate_sink_sql` 的关系，请参考 [Sink 写入模式与 Save Mode](./connectors/common-options/sink-write-modes.md)。

## SeaTunnel 是否支持数据同步任务开始前对已有数据进行处理？
在同步任务启动之前，可以为目标端已有的数据选择不同的处理方案。是通过 `data_save_mode` 参数来控制的。
`data_save_mode` 有以下几种可选项：
- **`DROP_DATA`**：保留数据库结构，删除数据。
- **`APPEND_DATA`**：保留数据库结构，保留数据。
- **`CUSTOM_PROCESSING`**：用户自定义处理。
- **`ERROR_WHEN_DATA_EXISTS`**：当存在数据时，报错。

  目前很多 connector 已经支持了对已有数据进行处理，请参考对应的 connector 文档，这里拿 Jdbc 举例，请参考 [Jdbc sink](https://seatunnel.apache.org/docs/connectors/sink/Jdbc#data_save_mode-enum)
  注意：对于 JDBC sink，当 sink 配置了 `query`（自定义写入 SQL）时，当前不会执行 save mode 处理，因此 `CUSTOM_PROCESSING`/`custom_sql` 不会生效。
  具体 connector 支持边界，以及 File/Object Storage Sink 的差异，请参考 [Sink 写入模式与 Save Mode](./connectors/common-options/sink-write-modes.md)。

## JDBC Sink 应该使用 `generate_sink_sql` 还是 `query`？
当你希望 SeaTunnel 自动生成 INSERT、UPSERT、UPDATE、DELETE，并且需要 save mode 或自动建表时，优先使用 `generate_sink_sql = true`，并配置 `database`、`table`，通常还要配置 `primary_keys`。只有在必须完全控制逐行写入 SQL 时才使用 `query`。不要同时配置两种模式。完整决策表请参考 [Sink 写入模式与 Save Mode](./connectors/common-options/sink-write-modes.md)。

## SeaTunnel 是否支持精确一致性管理？
SeaTunnel 支持一部分数据源的精确一致性，例如支持 MySQL、PostgreSQL 等数据库的事务写入，确保数据在同步过程中的一致性，另外精确一致性也要看数据库本身是否可以支持

## 为什么 Oracle JDBC 任务登录时报 `Connection reset by peer` 和 `Authentication lapse`？
在部分 Java 8 主机上，Oracle JDBC 驱动会在登录认证阶段等待安全随机数。如果操作系统熵供给不足，客户端可能迟迟没有发出最终认证响应，直到 Oracle 或中间网络设备关闭连接。

这通常是运行环境问题，不是 SeaTunnel 任务配置错误。对于 Zeta 任务，可以在实际建立 Oracle 连接的 JVM 中加入：

```text
-Djava.security.egd=file:/dev/./urandom
```

使用 `seatunnel.sh` 提交任务时，优先检查 `$SEATUNNEL_HOME/config/jvm_client_options`；如果连接由引擎服务进程建立，还需要同步调整对应的服务端 JVM 参数。详见[配置 JVM 参数](./engines/zeta/user-command.md#配置jvm参数)。同时建议按操作系统方式恢复主机熵供给，例如启用 `rngd`。`connection_check_timeout_sec` 不控制这个登录认证阶段。

## SeaTunnel 可以定期执行任务吗？
您可以通过使用 linux 自带 cron 能力来实现定时数据同步任务，也可以结合 DolphinScheduler 等调度工具实现复杂的定时任务管理。

## 我有一个问题，我自己无法解决
我在使用 SeaTunnel 时遇到了问题，无法自行解决。 我应该怎么办？有以下几种方式
1、在[问题列表](https://github.com/apache/seatunnel/issues)或[邮件列表](https://lists.apache.org/list.html?dev@seatunnel.apache.org)中搜索看看是否有人已经问过同样的问题并得到答案。
2、如果您找不到问题的答案，您可以通过[这些方式](https://github.com/apache/seatunnel#contact-us)联系社区成员寻求帮助。
3、中国用户可以添加微信群助手：seatunnel1，加入社区交流群，也欢迎大家关注微信公众号：seatunnel。

## 如何声明变量？
您想知道如何在 SeaTunnel 的配置中声明一个变量，然后在运行时动态替换该变量的值吗？ 该功能常用于定时或非定时离线处理，以替代时间、日期等变量。 用法如下：
在配置中配置变量名称。 下面是一个sql转换的例子（实际上，配置文件中任何地方“key = value”中的值都可以使用变量替换）：
```
...
transform {
  Sql {
    query = "select * from dual where city ='${city}' and dt = '${date}'"
  }
}
...
```

以使用 SeaTunnel Zeta Local模式为例，启动命令如下：

```bash
$SEATUNNEL_HOME/bin/seatunnel.sh \
-c $SEATUNNEL_HOME/config/your_app.conf \
-m local \
-i city=Singapore \
-i date=20231110
```

您可以使用参数“-i”或“--variable”后跟“key=value”来指定变量的值，其中key需要与配置中的变量名称相同。详情可以参考：[配置概念](./introduction/concepts/config.md)

## 如何在配置文件中写入多行文本的配置项？
当配置的文本很长并且想要将其换行时，您可以使用三个双引号来指示其开始和结束：

```
var = """
Apache SeaTunnel is a
next-generation high-performance,
distributed, massive data integration tool.
"""
```

## 如何实现多行文本的变量替换？
在多行文本中进行变量替换有点麻烦，因为变量不能包含在三个双引号中：

```
var = """
your string 1
"""${your_var}""" your string 2"""
```

请参阅：[lightbend/config#456](https://github.com/lightbend/config/issues/456)。


## 如果想学习 SeaTunnel 的源代码，应该从哪里开始？
SeaTunnel 拥有完全抽象、结构化的非常优秀的架构设计和代码实现，很多用户都选择 SeaTunnel 作为学习大数据架构的方式。 您可以从`seatunnel-examples`模块开始了解和调试源代码：SeaTunnelEngineLocalExample.java
具体参考：https://seatunnel.apache.org/docs/developer/setup
针对中国用户，如果有伙伴想贡献自己的一份力量让 SeaTunnel 更好，特别欢迎加入社区贡献者种子群，欢迎添加微信：davidzollo，添加时请注明 "参与开源共建", 群仅仅用于技术交流, 重要的事情讨论还请发到 dev@seatunnel.apache.org 邮件里进行讨论。

## 如果想开发自己的 source、sink、transform 时，是否需要了解 SeaTunnel 所有源代码？
不需要，您只需要关注 source、sink、transform 对应的接口即可。
如果你想针对 SeaTunnel API 开发自己的连接器（Connector V2），请查看**[Connector Development Guide](https://github.com/apache/seatunnel/blob/dev/seatunnel-connectors-v2/README.zh.md)** 。
