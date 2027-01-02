---
title: OpenLineage 血缘上报
---

# OpenLineage 血缘上报

SeaTunnel 可以向任意兼容 OpenLineage 的接收端发射表级 `RunEvent` 记录。该能力默认关闭，
关闭时不会创建血缘网络请求或血缘专用后台线程，现有作业行为保持不变。

## 配置项

除特别说明外，以下配置项可以写在作业的 `env` 块中。

| 配置项 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `openlineage_enabled` | Boolean | `false` | 是否启用 OpenLineage 上报。 |
| `openlineage_transport` | String | `http` | 传输后端名称，对应 `LineageBackend` SPI。 |
| `openlineage_url` | String | 无 | OpenLineage 接收端基址。启用上报时必须配置。 |
| `openlineage_namespace` | String | `seatunnel` | OpenLineage job namespace。 |
| `openlineage_auth_token` | String | 无 | 接收端 bearer token，只能来自环境变量或集群配置。 |
| `openlineage_timeout_ms` | Int | `10000` | 单次发送尝试的超时时间，单位为毫秒。取值必须在 1 到 60000 之间，超出范围会被拒绝，而不是被截断。 |
| `openlineage_retry_times` | Int | `3` | 发送失败后的重试次数。取值必须在 0 到 10 之间，超出范围会被拒绝，而不是被截断。 |
| `openlineage_run_facet` | String | `seatunnel_properties` | 自定义 run facet 的名称。 |
| `openlineage_run_properties` | Map | 无 | 写入 run facet 的自定义属性。 |
| `openlineage_heartbeat_min_interval_ms` | Long | `3600000` | 流作业心跳的最小间隔，单位为毫秒。设置为 `0` 表示关闭心跳上报。 |
| `openlineage_producer` | String | `https://seatunnel.apache.org/<version>` | OpenLineage producer 标识。默认值在运行时根据当前 SeaTunnel 版本生成。 |
| `openlineage_job_name_per_output` | Boolean | `false` | 仅适用于 Zeta。每个输出使用独立的 job name `<job name>::<输出 namespace>/<输出 name>`，而不是共用作业名。接收端对每个 job 只保留一个当前 run 时，多输出作业否则只会显示其中一个输出。 |

在作业 `env` 块中打开上报。本模块本身不会发射事件；引擎支持随 [Zeta（PR #12209）](https://github.com/apache/seatunnel/pull/12209) 和 [Flink（PR #12210）](https://github.com/apache/seatunnel/pull/12210) 提供。

Flink 上报保持关闭，除非该作业 `env` 块显式设置 `openlineage_enabled = true`。可接受的别名包括点号形式 `openlineage.enabled`，以及嵌套的 `openlineage { enabled = true }`。进程环境变量 `OPENLINEAGE_ENABLED=true` 和集群配置 `openlineage.enabled: true` 都不能为未选择开启的 Flink 作业打开上报。作业选择开启后，其余配置项仍按下面的共用优先级解析。

```hocon
env {
  openlineage_enabled = true
  openlineage_url = "http://lineage.example/api/v1/lineage"
}
```

每个配置项独立按照以下优先级解析：

```text
作业 env {} > 进程环境变量 > 集群配置 > 默认值
```

集群配置写在引擎自己的配置文件里，而不是作业文件里：

- Zeta 从 `config/seatunnel.yaml` 的 `seatunnel.engine.openlineage` 块读取集群级配置。[PR #12209](https://github.com/apache/seatunnel/pull/12209) 把该配置块接入血缘解析。
- Flink 从集群配置中读取 `openlineage.` 前缀的键。Flink 1.20 及以后使用 `config.yaml`，更早版本使用 `flink-conf.yaml`。[PR #12210](https://github.com/apache/seatunnel/pull/12210) 把这些键接入血缘解析。

进程环境变量或集群配置里的 `openlineage_enabled` 如果不是 `true`/`false`，上报会被关闭，并记录一条点名该配置项的 warning。作业 `env {}` 中的同样错误仍会使解析失败。上报解析为关闭时，其余配置项不再校验，因此环境中错误的 timeout 不会让一个未启用血缘的作业失败。上报启用时，环境或集群配置中格式错误或超出范围的值仍会使解析失败。

Token 是例外：`openlineage_auth_token` 按 `OPENLINEAGE_AUTH_TOKEN` > 集群配置解析。
`LineageConfig.resolve` 在解析血缘配置时拒绝作业 `env {}` 中的 token。引擎集成必须在持久化
作业配置或将其序列化到 Flink JobGraph 之前执行此校验，即使血缘上报未启用也不例外。
仅声明选项规则不会执行此校验。

配置 token 且上报启用时，接收端 URL 和 transport 按进程环境变量、集群配置、默认值解析。
作业中的 URL 或 transport 必须与这些可信值一致，否则配置解析失败。transport 比较忽略大小写。
URL 比较会把 scheme 和 host 转为小写，忽略末尾的斜杠，并把显式默认端口（http 的 `:80`、https 的 `:443`）
视为与不写端口的同一接收端。上报关闭时不做这次比较。请将接收端 URL
与 token 一起放入可信配置，不要仅在作业中配置 URL。Flink 在 JobManager 重新解析凭据时
也执行此校验，token 仍不会进入序列化的 JobGraph。未配置 token 时保留作业覆盖接收端的能力；
这项保护不等于对所有出站网络地址的通用限制。

血缘投递无条件是 best-effort，并且刻意不提供改变该行为的配置项。接收端或网络失败会在引擎
集成边界被捕获并记录 warning，因此不可能改变数据处理作业的结果。

### 环境变量名称

环境变量名称是配置项名称的大写形式：

| 配置项 | 环境变量 |
| --- | --- |
| `openlineage_enabled` | `OPENLINEAGE_ENABLED` |
| `openlineage_transport` | `OPENLINEAGE_TRANSPORT` |
| `openlineage_url` | `OPENLINEAGE_URL` |
| `openlineage_namespace` | `OPENLINEAGE_NAMESPACE` |
| `openlineage_auth_token` | `OPENLINEAGE_AUTH_TOKEN` |
| `openlineage_timeout_ms` | `OPENLINEAGE_TIMEOUT_MS` |
| `openlineage_retry_times` | `OPENLINEAGE_RETRY_TIMES` |
| `openlineage_run_facet` | `OPENLINEAGE_RUN_FACET` |
| `openlineage_run_properties` | `OPENLINEAGE_RUN_PROPERTIES` |
| `openlineage_heartbeat_min_interval_ms` | `OPENLINEAGE_HEARTBEAT_MIN_INTERVAL_MS` |
| `openlineage_producer` | `OPENLINEAGE_PRODUCER` |
| `openlineage_job_name_per_output` | `OPENLINEAGE_JOB_NAME_PER_OUTPUT` |

例如，可以通过进程环境或服务管理器注入 `OPENLINEAGE_URL` 和 `OPENLINEAGE_AUTH_TOKEN`。不要把真实
token 写入作业文件、仓库文件、命令历史或日志。

## 数据集命名

支持的连接器数据集标识采用以下规范形式。多表 source 和 sink 会为每张配置的表分别生成
数据集标识：

| 连接器 | Namespace | Name |
| --- | --- | --- |
| Paimon | `paimon://<catalog_name>/<database>` | `<table>` |
| Doris | `mysql://<fe_host>:<query_port>` | `<database>.<table>` |
| JDBC | `<scheme>://<host>:<port>` | `<database>.<table>` |

对于 JDBC extractor 处理的连接器，`base-url` 包含 JDBC URL 时可作为 `url` 的回退配置。
MySQL-CDC 从 `url`（或回退配置 `base-url`）解析连接地址，并将 `table-names` 中每个完整表名按 JDBC 命名规则展开为 dataset。`database-names` 仅过滤订阅范围，不补全或改写这些表名。

Paimon 的 `<catalog_name>` 来自连接器的 `catalog_name` 配置，数据集的 name 只有表名，不是
`database.table`。如果需要生成 Paimon 血缘，应显式设置 `catalog_name`；未设置时不会发射
Paimon 数据集。Doris 的 `fenodes` 通常是 HTTP Stream Load
端口，而血缘 namespace 使用 Doris query port。通用的 `default.default.default` 表路径不会
被发射。

使用模板路由的 sink（例如 `table = "${table_name}"`）同样不会产生数据集。模板在写入时按行替换，
本身从不指向真实的表；若原样发射，所有使用模板路由的作业会在血缘图上汇聚到同一个节点。仅仅
包含美元符号的名称（例如 `orders$archive`）是正常标识符，仍会被发射。

## Run facet 属性

除 `openlineage_run_properties` 配置的属性外，run facet 还会携带 `engine` 属性，标明上报该 run
的执行引擎。Flink 补充的标识见下面的 Flink 章节。Zeta 的标识由
[PR #12209](https://github.com/apache/seatunnel/pull/12209) 提供。

## Flink

### Flink 集群配置

Flink 使用 `openlineage.` 前缀读取集群级配置。Flink 1.20 及之后版本使用 `config.yaml`；旧版
`flink-conf.yaml` 文件名也支持：

```yaml
openlineage.enabled: true
openlineage.transport: http
openlineage.url: http://lineage.example/api/lineage
openlineage.namespace: seatunnel
openlineage.timeout_ms: 10000
openlineage.retry_times: 3
openlineage.run_facet: seatunnel_properties
openlineage.heartbeat_min_interval_ms: 3600000
openlineage.producer: https://seatunnel.apache.org/<version>
openlineage.auth_token: <placeholder-not-a-real-token>
```

上面的 `openlineage.auth_token` 只是占位符，不是凭据。不要把真实 token 粘贴到这个示例或这些文档中。真实 token 来自环境变量 `OPENLINEAGE_AUTH_TOKEN` 或集群配置，不能写在作业 `env {}` 中。

### 在集群上安装血缘产物

JobManager 从下面这一个可部署产物加载状态 hook。Maven 坐标包含 `shaded` classifier：

```xml
<dependency>
    <groupId>org.apache.seatunnel</groupId>
    <artifactId>seatunnel-lineage-flink</artifactId>
    <version>3.1.0-SNAPSHOT</version>
    <classifier>shaded</classifier>
</dependency>
```

把 `3.1.0-SNAPSHOT` 换成实际运行的 SeaTunnel 版本。在 SeaTunnel 源码目录中构建该 classifier：

```shell
./mvnw -pl seatunnel-lineage-flink -am package -DskipTests
```

产物路径为：

```text
seatunnel-lineage-flink/target/seatunnel-lineage-flink-<version>-shaded.jar
```

把该文件复制到 JobManager 的 `$FLINK_HOME/lib` 目录并重启 JobManager —— Flink 的 classpath 在启动时固定。
只放一份，升级时先删掉旧版本：`lib/` 里同时存在两个版本会让实际的 classpath 顺序变得不确定。

该产物把 Jackson、OpenLineage 模型、Apache HttpClient 以及 commons-logging 桥接一并 relocate 到
`org.apache.seatunnel.lineage.shaded` 之下。这一点很关键：`lib/` 位于父 classloader，放进去的类对该
集群上的**所有**作业可见，relocate 才能保证本产物不会改变那些作业看到的 Jackson 版本。不要用
SeaTunnel starter jar 代替它 —— 后者携带的是未 relocate 的同名依赖。

如果安装环境同时支持 Flink 1.20+ 和 legacy 部署，应在实际使用的两种配置文件布局中保持相同配置。

**未安装该产物时，开启血缘的作业会提交失败。** 这是刻意的设计——静默丢失血缘比拒绝启动更糟——
提交错误会指出缺失的类以及解决办法。若要在未安装的情况下提交作业，请设置
`openlineage_enabled=false`。

### Flink 上报的事件

只有运行时提供所需 API 时，Flink 才会注册状态 hook。Flink 侧血缘需要 Flink 1.16 或更高版本；在
SeaTunnel starter 中对应 Flink 1.20 路径，Flink 1.13 和 1.15 starter 不注册该 hook，作业行为
保持不变。

attached 且成功结束的作业（不带 `-d` 的 `flink run`）由提交客户端发送恰好一次 `COMPLETE`。只有当每一个 sink 的写入都能归属到这一个输出 dataset，并且 Flink 提供了 `SinkWriteCount` 和/或 `SinkWriteBytes` 时，该 `COMPLETE` 才会带上这些计数的 `outputStatistics`。如果同时存在 Console sink、extractor 失败，或还有第二张表，即使只抽出一个 lineage dataset，这些作业级计数也不会写入事件。detached 作业（`flink run -d`）仍由 JobManager 的 status hook 发送恰好一次 `COMPLETE`，不带统计，因为已经没有客户端可以读取 accumulators。attached 作业的 JobManager hook 不再发送 `COMPLETE`，因此两侧不会同时关闭同一次 run。

如果 attached 客户端仍然存活，但读不到 execution result，并且作业已经是 `FINISHED`，客户端仍会发送这一次不带统计的 `COMPLETE`。如果客户端进程在发出 `COMPLETE` 之前已经退出，JobManager hook 仍然不会补发：hook 只能看到 job ID，看不到客户端是否已经关闭这次 run，因此服务端再发一次 `COMPLETE` 可能造成重复终态。接受这一剩余的 run 保持打开的情况，是为了保证恰好一次终态事件。

客户端用自己的配置目录和环境解析 `START`、attached 的 `COMPLETE`，以及“作业根本没有启动”时的 `FAIL`。JobManager 再用自己的配置目录和环境重新解析 `RUNNING`、detached 的 `COMPLETE`、`FAIL` 和 `ABORT`。接收端 URL 要在两边都配置。接收端要求 token 时，token 也要在两边都配置；它不会写进提交的作业。

Token 保护不是集群级总开关。Flink 作业显式开启上报之后，JobManager 仍然按现有优先级解析其余非敏感字段：作业 `env {}`，然后是进程环境，然后是集群配置，因此作业仍然可以覆盖目标 URL。是否启用本身不会从进程环境或集群配置读取。这里不增加作业无法覆盖其余字段的集群侧设置。

`FAIL` 和 `ABORT` 由 status hook 上报，作业根本没有启动的情况除外：提交
失败时——没有可用 slot、凭据被拒绝、JobManager 无法加载 status hook，或者 local executor
拒绝 detached 提交——由客户端上报 `FAIL`，因为集群从未创建过这个作业，也就不会有 hook 运行。
当 Flink 把失败报告为已完成的 submission future 时，客户端在 `onJobSubmitted` 中发送该
`FAIL`；当 executor 在该回调之前同步抛出异常时，由 starter 的 catch 路径发送。

Flink 的作业级 accumulators 只会在每一个 sink 都解析到这一个输出 dataset 时写入 `outputStatistics`。多输出作业，或存在没有产生 dataset 的 sink 时，会省略这些计数，而不会把作业总数写到已上报的表上。detached 结果不暴露 accumulators，因此 detached 的 `COMPLETE` 不包含 `outputStatistics`。

run facet 除 `engine` 外还携带 `flink_job_id` 属性。runId 在作业提交前就已生成，那时还没有
Flink job ID，因此 `flink_job_id` 是把血缘 run 关联回 Flink UI 与 REST API 中那个作业的唯一
途径。

未结束的作业会周期性发送心跳事件，使接收端不会把仍在运行的作业误判为 producer 已死。Flink 由
JobManager 上的定时任务发送，不依赖 checkpoint。心跳受 `openlineage_heartbeat_min_interval_ms`
节流，设置为 `0` 时不再发送。
