---
title: 问题排查指南
---

# 问题排查指南

本页汇总了新手在安装、配置和运行 SeaTunnel 作业时最常遇到的报错及其已验证的解决办法。在提 GitHub Issue 之前，请先搜索本页和 [FAQ](faq.md)——你遇到的问题大概率已经有人踩过。

> 没找到你的报错？按照 [向社区寻求帮助](#向社区寻求帮助) 一节收集信息，然后通过 [GitHub Issues](https://github.com/apache/seatunnel/issues) 或 [Slack](https://s.apache.org/seatunnel-slack) 联系社区。

## 插件与依赖类报错

### `ClassNotFoundException` 或 `PluginClassNotFoundException`

**现象**：作业启动失败，出现类似堆栈：

```text
java.lang.ClassNotFoundException: org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceFactory
```

**原因**：连接器 jar 包不在 `${SEATUNNEL_HOME}/connectors/` 目录中。

**解决办法**：

1. 将连接器名称加入 `${SEATUNNEL_HOME}/config/plugin_config`（例如 `connector-jdbc`）。
2. 执行 `sh bin/install-plugin.sh`。
3. 确认 jar 包已存在于 `${SEATUNNEL_HOME}/connectors/`（2.3.5 之前版本为 `connectors/seatunnel/`），然后重新提交作业。

如果 jar 包已存在但仍报缺类，可能是连接器版本与 SeaTunnel 版本不匹配——所有连接器的版本必须与 SeaTunnel 发行版本一致。

### `No suitable driver` / 缺少 JDBC 驱动

**现象**：

```text
java.sql.SQLException: No suitable driver found for jdbc:mysql://...
```

**原因**：出于许可协议原因，JDBC 连接器不内置数据库厂商驱动。

**解决办法**：下载对应数据库的驱动 jar 包，放入 `${SEATUNNEL_HOME}/lib/`，然后重启作业。驱动放置方式在每个 JDBC 类连接器文档中都有说明，例如 [JDBC source](connectors/source/Jdbc.md)。

### `install-plugin.sh` 下载失败或速度慢

**解决办法**：

- 将脚本指向 Maven 镜像：`SEATUNNEL_MAVEN_REPOSITORY=https://<mirror>/maven2 sh bin/install-plugin.sh`
- 或者从 [Apache Maven 仓库](https://repo.maven.apache.org/maven2/org/apache/seatunnel/) 手动下载连接器 jar 包，放入 `${SEATUNNEL_HOME}/connectors/`。
- 首次最小化运行只需要 `connector-fake` 和 `connector-console`——编辑 `config/plugin_config` 注释掉其余插件即可。

详见 [部署文档](getting-started/locally/deployment.md)。

## 启动与连接类报错

### `JAVA_HOME is not set` 或 Java 版本不对

SeaTunnel 要求 **Java 11 或 Java 17**。请先验证环境：

```bash
echo $JAVA_HOME
java -version
```

注意：在 java.com 上点击"Java 下载"会装到最新版本，可能不受支持。建议从 [Adoptium Temurin](https://adoptium.net/temurin/releases/) 下载 Java 17 的 JDK，设置好 `JAVA_HOME` 后再启动 SeaTunnel。

### 端口 `5801` 被占用

**现象**：Zeta 集群启动失败，报 `Address already in use`。

**解决办法**：5801 是 Zeta 集群通信端口，在 `config/seatunnel.yaml` 中配置（`seatunnel.engine` → `port`）。停止占用该端口的进程或修改端口后重启；如果同时启用了 HTTP 服务，同样检查 HTTP 端口配置（默认 `8080`）。

### 向远程 Zeta 集群提交作业时报 `Connection refused`

**解决办法**：`bin/seatunnel.sh` 通过集群客户端端口（默认 `5801`）提交作业。请依次确认：

1. 集群正在运行（若启用了 HTTP 服务，可 `curl http://<master>:8080/overview` 验证）。
2. 客户端的 `config/seatunnel.yaml` 指向了正确的 master 地址。
3. 防火墙放行了客户端与集群之间的该端口。

详见 [SeaTunnel Engine (Zeta) 部署文档](engines/zeta/deployment.md)。

## 运行期报错

### Checkpoint 超时或作业频繁重启

**可能原因与解决办法**：

- Source 读取慢或下游 Sink 反压。通过 [Web UI](engines/zeta/web-ui.md) 或 REST API 检查吞吐，并在 `env` 块中调大 `parallelism`。
- Checkpoint 文件存储不可达——检查 `config/seatunnel.yaml` 中的 checkpoint 存储配置。
- 对大规模作业，调大 `checkpoint.interval` 以降低 checkpoint 压力。

### `OutOfMemoryError`

**解决办法**：

- 通过 `config/jvm_options`（服务端）和 `config/jvm_client_options`（客户端）增大 JVM 堆内存。
- 对内存消耗大的连接器调低 `parallelism`，或减小读取批次大小（查看连接器选项，例如 JDBC 的 `fetch_size`）。
- 大表读取场景，在连接器支持时启用自定义分片相关选项。

## CDC 类报错

### CDC 作业报 `Access denied` 或 binlog 相关错误

CDC 要求数据库账号具备正确的权限，例如 MySQL：

```sql
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'user'@'%';
```

同时确认 binlog 已开启（`log_bin = ON`）且账号可读取。各 CDC 连接器文档中有权限配置说明，例如 [MySQL CDC](connectors/source/MySQL-CDC.md)。

### 时区不匹配（数据相差 N 小时）

在连接器选项中设置服务器时区，例如 MySQL CDC 的 `server-time-zone = "Asia/Shanghai"`，并保持 JVM 与数据库时区一致。时区处理细节见各 CDC 连接器的选项说明。

### 对无主键表做 CDC

当 `exactly_once = true` 但表没有主键或非空唯一键时，作业可能在启动时失败。解决办法见 [FAQ 中关于主键的条目](faq.md)（`table-names-config.primaryKeys`、`snapshotSplitColumn`）。

## 向社区寻求帮助

当上述内容没有覆盖你的问题时，请提供以下信息：

1. SeaTunnel 版本（`bin/seatunnel.sh --version` 或发行包名称中的版本号）。
2. 使用的引擎（Zeta / Flink / Spark）和作业模式（batch / streaming）。
3. 完整的作业配置（去除密码）。
4. 客户端的完整堆栈，以及 master/worker 日志（如有）。
5. 你已经在本文档中尝试过的内容。
