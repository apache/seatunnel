---
sidebar_position: 10
---

# 连接器常见问题

本页说明常见的连接器启动故障，并按类别链接到各连接器的常见问题。

这些 FAQ 章节主要用于快速导航，并非第二套权威说明。如需准确的参数名、默认值和完整示例，请以连接器页面中的参数表及链接的详细章节为准。

关于 SeaTunnel 的通用问题（引擎部署、变量替换、调度等），请参阅[通用常见问题](../faq.md)。

---

## 为什么会出现 `API-06: Factory initialize failed`？

这个错误表示 SeaTunnel 在创建或准备连接器时失败。先查看提交输出中的完整
`Caused by` 异常链。如果 REST 响应只返回了简短错误，请查看处理该请求的引擎日志，
再根据内层异常选择排查方向。

| 内层异常 | 排查方向 |
| --- | --- |
| 找不到指定标识符对应的 Factory | 将提交配置中的连接器名称与日志列出的可用标识符对照。确认解析和运行作业的环境都安装了与 SeaTunnel 版本匹配的连接器包。 |
| `ClassNotFoundException`、`NoClassDefFoundError` 或 `NoSuchMethodError` | 找到异常指向的类或方法，核对相关节点上的驱动及依赖版本和存放位置。JDBC 连接器包和数据库厂商的驱动是独立的 JAR。 |
| 缺少必填参数或参数值无效 | 核对实际提交的配置，查看对应 SeaTunnel 版本下该连接器作为源端或目标端时的参数说明。 |
| 连接被拒绝、认证失败或 TLS 错误 | 从实际发起连接的进程所在环境检查网络连通性、权限和证书信任。 |

完整异常链示例见[运行日志排查](../engines/zeta/log-analysis-with-ai.md)，
依赖存放位置见[连接器依赖隔离加载机制](./connector-isolated-dependency.md)。

## CDC 连接器

CDC（Change Data Capture）连接器从数据库事务日志中读取实时变更事件（INSERT / UPDATE / DELETE）。

| 连接器 | 常见 FAQ 主题 |
|---|---|
| [MySQL CDC](./source/MySQL-CDC.md#常见问题) | 所需权限、binlog 配置、从库支持、无主键表、快照阶段、DDL 传播、`server-id` 冲突、快照性能、时区/字符集 |
| [PostgreSQL CDC](./source/PostgreSQL-CDC.md#常见问题) | 所需权限、逻辑解码插件、从库支持、无主键表、复制槽管理、复制延迟 |
| [Oracle CDC](./source/Oracle-CDC.md#常见问题) | LogMiner 权限、补充日志、CDB/PDB 多租户、无主键表、LogMiner 性能、支持的 Oracle 版本 |

---

## 消息队列连接器

| 连接器 | 常见 FAQ 主题 |
|---|---|
| [Kafka Source](./source/Kafka.md#常见问题) | `start_mode` 选项、按消息 key 过滤、支持的格式、SASL/Kerberos 认证、消费组 offset 提交 |
| [Kafka Sink](./sink/Kafka.md#常见问题) | 自动创建 Topic、`partition_key_fields` 行为、精确一次投递、SASL/Kerberos 认证、支持的格式 |

---

## Sink 连接器

### OLAP / 分析型存储

| 连接器 | 常见 FAQ 主题 |
|---|---|
| [Doris Sink](./sink/Doris.md#常见问题) | 自动建表、2PC 精确一次、"Label already exists" 错误、DELETE 传播、列名大小写、Stream Load 格式 |
| [StarRocks Sink](./sink/StarRocks.md#常见问题) | 自动建表、Upsert 与 DELETE 支持、`labelPrefix` 用法、列名大小写、`nodeUrls` 与 `base-url` |
| [ClickHouse Sink](./sink/Clickhouse.md#常见问题) | 自动建表、批量写入性能、支持的数据类型、"Table doesn't exist" 错误 |

### 关系型数据库

| 连接器 | 常见 FAQ 主题 |
|---|---|
| [JDBC Sink](./sink/Jdbc.md#故障排查) | 自动建表、XA 事务精确一次、Upsert / 主键配置、多表写入、缺少 JDBC 驱动 |

### 数据湖 / 文件系统

| 连接器 | 常见 FAQ 主题 |
|---|---|
| [Hive Sink](./sink/Hive.md#常见问题) | 支持的文件格式、分区表、Kerberos 认证、小文件问题、Schema 演进 |

---

## 查找答案的技巧

1. **连接器相关问题** → 直接进入对应连接器页面，滚动到 **FAQ** 章节。
2. **类型与 Schema 问题**（例如 JSON schema、Debezium schema、Oracle CLOB、MySQL TINYINT、ORC/Parquet 映射）→ 参阅[类型与 Schema 常见问题](./type-schema-faq.md)。
3. **文件与对象存储问题**（例如 MinIO/S3、小文件、save mode、多表文件路径）→ 参阅[文件与对象存储常见问题](./file-object-storage-faq.md)。
4. **跨 Sink 写入主题**（例如「`generate_sink_sql` 和 `query` 怎么选？」「`schema_save_mode` 是什么？」「`data_save_mode` 是否支持？」「`enable_upsert` 什么时候生效？」）→ 参阅 [Sink 写入模式与 Save Mode](./common-options/sink-write-modes.md)。
5. **其他跨连接器主题**（例如「SeaTunnel 是否支持 CDC？」）→ 参阅[通用常见问题](../faq.md)。
6. **仍未解决？** → 在 [GitHub Issues](https://github.com/apache/seatunnel/issues) 中搜索，或通过[邮件列表](https://lists.apache.org/list.html?dev@seatunnel.apache.org)联系社区。
