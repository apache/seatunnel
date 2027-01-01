import ChangeLog from '../changelog/connector-cdc-gaussdb.md';

# GaussDB CDC

> GaussDB CDC 源连接器

## 支持这些引擎

> SeaTunnel Zeta<br/>
> Flink <br/>

## 主要功能

- [ ] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)（初始快照需启用 `exactly_once`，恢复范围见下文）
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [x] [支持用户定义的拆分](../../introduction/concepts/connector-v2-features.md)

## 描述

GaussDB CDC 连接器通过 PostgreSQL 兼容的逻辑复制协议读取 GaussDB 数据库的快照数据和增量数据。

连接器原生读取 GaussDB 的 `mppdb_decoding` 逻辑解码格式，支持串行 JSON 输出，以及并行二进制、JSON、TEXT 输出和批量帧。只有 SeaTunnel checkpoint 完成后，连接器才会向服务端确认复制槽进度。

仓库中的自动化 E2E 仅使用 openGauss 验证共享的 `mppdb_decoding` 线路协议。这属于协议兼容性覆盖，不代表已通过特定华为 GaussDB 版本的认证。由于该公共 E2E 未配置真实 GaussDB 实例，发布验证还必须在真实 GaussDB 实例上执行。

请使用 PostgreSQL 兼容形式的 JDBC URL，例如 `jdbc:postgresql://host:port/database`。连接器仍支持 `pgoutput` 等与 PostgreSQL 兼容的 Debezium 插件，此时复用 PostgreSQL CDC 运行时。

选择 `mppdb_decoding` 时，所配置的 JDBC 驱动和复制端口必须提供 PostgreSQL 兼容的逻辑复制 API。如果该 API 不可用，连接器会在启动阶段失败，不会通过 SQL 轮询消费尚未完成 checkpoint 的 WAL。放入 `GaussDB-CDC` 插件目录的驱动还必须实现 GaussDB 的复制协议（例如 GaussDB 或 openGauss JDBC 驱动，它们保留了 `org.postgresql` 包名和 API）。原生 PostgreSQL JDBC 驱动可以完成快照，但无法进行流式读取：GaussDB 和 openGauss 的 `StandbyReplyMessage` 包含额外字段，会以 `insufficient data left in message` 拒绝该驱动发送的 standby 状态更新。

## 使用步骤

1. 在 GaussDB 实例上启用 logical WAL。

```sql
ALTER SYSTEM SET wal_level TO 'logical';
SELECT pg_reload_conf();
```

2. 确保 CDC 用户可以连接数据库、创建或使用逻辑复制槽，并具备逻辑复制所需权限。

3. 如果 update 和 delete 事件需要完整行数据，请将被采集表的 replica identity 设置为 `FULL`。

```sql
ALTER TABLE your_schema.your_table REPLICA IDENTITY FULL;
```

4. 每个并发 CDC 任务必须使用不同的 `slot.name`。复制槽应当不存在，或者已使用所配置的解码插件。

`mppdb_decoding` 会输出行变更，但不会输出 PostgreSQL `RELATION` 消息，因此必须保持 `schema-changes.enabled = false`。需要 Schema 演进时，请使用 `pgoutput`。

当未完成的事务阻塞 checkpoint 进度达到五分钟时，读取器会记录警告，包含事务 ID、等待时间、缓存事务数和缓存行数。每个读取器的警告最多每五分钟重复一次，即使没有新的 WAL 到达也会检查。请排查源端长事务和 COMMIT 消息是否正常到达。该诊断不会限制缓存内存、丢弃数据或推进 checkpoint 确认位置。

`max-buffered-changes` 限制单个读取器内所有未提交及被前序事务阻塞的事务所保留的记录数，不限制这些记录的解码总字节数或整个 Worker 堆内存。请结合变更前后元组大小以及其他任务占用后的可用内存设置记录数；宽 `text`/`bytea` 值即使尚未达到行数上限，也可能占用大量内存。原生复制帧及解码分配与该保留记录计数限制相互独立。达到上限时任务失败，并报告上限、当前事务 ID 和缓存数量；不会丢弃任何行，复制槽也不会确认到最后一次完成的 checkpoint 之后。由于恢复会重放相同的 WAL，超过上限的单个事务会再次失败：请在恢复作业前同时调大该上限和 Worker 堆内存，或拆分源端事务。

## Checkpoint 与恢复范围

使用 `mppdb_decoding` 时，checkpoint 偏移只确认已完整输出的事务前缀。在已提交事务仍在输出时取得的 checkpoint，恢复后会从较早的安全边界重放，可能再次输出该事务中已输出的行。因此增量阶段需要下游处理重复数据；初始快照的 `exactly_once` 选项不保证增量事件精确一次输出。

解码后的事件按每次 poll 一个源记录交给引擎，使启用的 checkpoint 能在行限速场景下于记录之间取得进展。一次更新仍在同一个源记录内输出正常的变更前后行。这不会为任意下游操作增加总耗时保证，也不改变持久化 LSN 映射、事务重放策略或 checkpoint 完成后确认复制槽的机制。

## 源端可选项

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| url | 字符串 | 是 | - | GaussDB 数据库 JDBC URL。请使用 PostgreSQL 兼容形式，例如 `jdbc:postgresql://localhost:5432/gaussdb_cdc?loggerLevel=OFF`。 |
| username | 字符串 | 是 | - | 连接数据库的用户名。 |
| password | 字符串 | 是 | - | 连接数据库的密码。 |
| database-names | 列表 | 否 | - | 需要监控的数据库名称。 |
| schema-name | 列表 | 否 | - | 需要监控的 Schema 名称。 |
| table-names | 列表 | 二选一 | - | 需要监控的表。请使用完整的 `database.schema.table` 格式，例如 `gaussdb_cdc.inventory.orders`。 |
| table-pattern | 字符串 | 二选一 | - | 需要监控的完整表名正则表达式。`table-names` 和 `table-pattern` 互斥。 |
| table-names-config | 列表 | 否 | - | 表级配置列表。无物理主键表可通过 `primaryKeys` 指定唯一键，也可通过 `snapshotSplitColumn` 指定快照拆分列。 |
| startup.mode | 枚举 | 否 | INITIAL | 启动模式。支持 `initial`、`snapshot-only`、`committed-offset`、`earliest` 和 `latest`。 |
| stop.mode | 枚举 | 否 | NEVER | 停止模式。当前支持值为 `never`。 |
| snapshot.split.size | 整型 | 否 | 8096 | 表快照的拆分大小，单位为行数。 |
| snapshot.fetch.size | 整型 | 否 | 1024 | 读取表快照时每次查询的最大条数。 |
| slot.name | 字符串 | 否 | seatunnel | 逻辑复制槽名称。同一个 GaussDB 实例上如果有多个 CDC 任务，请为每个任务配置不同的复制槽。 |
| decoding.plugin.name | 字符串 | 否 | mppdb_decoding | 逻辑解码插件名称。`mppdb_decoding` 使用 GaussDB 原生读取器；`pgoutput`、`decoderbufs`、`wal2json` 等 PostgreSQL 兼容的 Debezium 插件使用 PostgreSQL CDC 读取器。 |
| replication.port | 整型 | 否 | `url` 中的端口 | GaussDB 复制连接使用的独立端口。有效范围为 1 到 65535。 |
| parallel-decode-num | 整型 | 否 | 1 | `mppdb_decoding` 在 GaussDB 服务端使用的解码线程数。有效范围为 1 到 20；大于 1 时启用并行解码。 |
| decode-style | 字符串 | 否 | b | 并行 `mppdb_decoding` 输出格式：`b` 表示二进制，`j` 表示 JSON，`t` 表示 TEXT。仅在 `parallel-decode-num` 大于 1 时生效。 |
| sending-batch | 布尔 | 否 | false | 并行 `mppdb_decoding` 是否批量发送累积的记录。仅在 `parallel-decode-num` 大于 1 时生效。 |
| max-buffered-changes | 整型 | 否 | 100000 | `mppdb_decoding` 在事务及其之前所有事务提交前，读取器内存中最多缓存的行变更数。超过后任务失败，不会丢弃数据，也不会推进复制槽。 |
| require-replica-identity-full | 布尔 | 否 | true | 要求采集表使用 `REPLICA IDENTITY FULL`。只有在 UPDATE 和 DELETE 的变更前数据不完整也可以接受时，才应设置为 `false`。 |
| schema-changes.enabled | 布尔 | 否 | false | 启用 Schema 演进事件。该功能需要 `pgoutput` 等兼容插件；`mppdb_decoding` 不会输出所需的 `RELATION` 消息。 |
| server-time-zone | 字符串 | 否 | UTC | 数据库服务器会话时区。 |
| connect.timeout.ms | 时间间隔 | 否 | 30000 | 建立数据库连接的最大等待时间，单位为毫秒。 |
| connect.max-retries | 整型 | 否 | 3 | 建立数据库连接的最大重试次数。 |
| connection.pool.size | 整型 | 否 | 20 | JDBC 连接池大小。 |
| exactly_once | 布尔 | 否 | false | 在初始快照阶段启用精确一次语义。仅当 `startup.mode` 为 `initial` 时可用。 |
| format | 枚举 | 否 | DEFAULT | 输出格式。支持 `DEFAULT` 和 `COMPATIBLE_DEBEZIUM_JSON`。 |
| debezium | 配置 | 否 | - | 透传给内嵌 PostgreSQL CDC 引擎的 Debezium 配置。 |
| common-options |  | 否 | - | 源连接器通用参数，请参考 [Source Common Options](../common-options/source-common-options.md)。 |

## 任务示例

```hocon
env {
  execution.parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  GaussDB-CDC {
    plugin_output = "customers_gaussdb_cdc"
    username = "gaussdb"
    password = "gaussdb_password"
    database-names = ["gaussdb_cdc"]
    schema-name = ["inventory"]
    table-names = ["gaussdb_cdc.inventory.orders"]
    url = "jdbc:postgresql://localhost:5432/gaussdb_cdc?loggerLevel=OFF"
    decoding.plugin.name = "mppdb_decoding"
    slot.name = "seatunnel_gaussdb_cdc"
    parallel-decode-num = 4
    decode-style = "b"
    sending-batch = true
  }
}

sink {
  Console {
    plugin_input = "customers_gaussdb_cdc"
  }
}
```

## CDC 元数据字段

GaussDB CDC 暴露以下元数据字段，可配合 `Metadata` transform 使用：

| Field | Type | Description |
| --- | --- | --- |
| database | STRING | 源端数据库名称。 |
| table | STRING | 源端表名。 |
| rowKind | STRING | 变更类型，例如 insert、update 或 delete。 |
| ts_ms | LONG | 源端事件时间戳，单位为毫秒。使用 `mppdb_decoding` 时，该值为读取器释放已提交事务的时间，而非数据库提交时间，因此积压变更的延迟会被低估。 |
| delay | LONG | 事件时间与处理时间之间的延迟，单位为毫秒。 |

## Changelog

<ChangeLog />
