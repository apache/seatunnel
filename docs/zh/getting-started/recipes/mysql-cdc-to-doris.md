---
sidebar_position: 1
title: MySQL CDC 到 Doris
---

# MySQL CDC 到 Doris

当你想把 MySQL 的行级变更持续同步到 Doris，并让 Doris 始终保持最新状态时，可以直接使用这条链路。

## 前置条件

1. 先完成 [跑第一个任务](../locally/run-your-first-job.md)，确认本地基础链路正常。

2. 安装这条链路需要的插件。先看 [部署 > 下载连接器插件](../locally/deployment.md#下载连接器插件)，然后把 `config/plugin_config` 改成下面这样：

```plugin_config
--seatunnel-connectors--
connector-cdc-mysql
connector-doris
--end--
```

```bash
cd "${SEATUNNEL_HOME}"
sh bin/install-plugin.sh
ls connectors | grep -E 'connector-(cdc-mysql|doris)'
```

3. 如果你用的是 SeaTunnel Zeta，再把 MySQL JDBC 驱动放进 `${SEATUNNEL_HOME}/lib`，并确认 jar 已经落盘：

```bash
ls "${SEATUNNEL_HOME}/lib" | grep -E 'mysql-connector'
```

如果你用的是 Flink 或 Spark，就把同一个驱动 jar 放到对应引擎实际加载的插件目录里。

4. 先准备 MySQL 源表。这条教程依赖稳定主键，这样下游才能正确回放更新和删除事件。

```sql
CREATE DATABASE IF NOT EXISTS inventory;

CREATE TABLE IF NOT EXISTS inventory.orders (
  id BIGINT PRIMARY KEY,
  order_status VARCHAR(32),
  amount DECIMAL(10, 2),
  updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO inventory.orders (id, order_status, amount, updated_at) VALUES
  (1001, 'CREATED', 19.99, NOW()),
  (1002, 'CREATED', 29.99, NOW());
```

5. 按照 [MySQL CDC Source](../../connectors/source/MySQL-CDC.md) 的要求创建 CDC 用户并授权：

```sql
CREATE USER IF NOT EXISTS 'st_user_source'@'%' IDENTIFIED BY 'mysqlpw';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
ON *.* TO 'st_user_source'@'%';
FLUSH PRIVILEGES;
```

6. 检查 MySQL binlog 是否已经满足 CDC 要求：

```sql
SHOW VARIABLES WHERE variable_name IN ('log_bin', 'binlog_format', 'binlog_row_image');
```

期望值是 `log_bin = ON`、`binlog_format = ROW`、`binlog_row_image = FULL`。
如果还没有配置好，就修改 `my.cnf` 并重启 MySQL：

```ini
[mysqld]
server-id = 223344
log_bin = mysql-bin
binlog_format = ROW
binlog_row_image = FULL
```

7. 先准备 Doris 目标库。这篇教程保留 `schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"`，所以第一次启动时会用 MySQL 主键信息自动创建 `sync_demo.orders`。

```sql
CREATE DATABASE IF NOT EXISTS sync_demo;
```

## 最小配置

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  MySQL-CDC {
    plugin_output = "orders_cdc"
    parallelism = 1
    startup.mode = "initial"
    server-id = 5652
    username = "st_user_source"
    password = "mysqlpw"
    table-names = ["inventory.orders"]
    url = "jdbc:mysql://mysql:3306/inventory"
    # 示例值：请替换为你的 MySQL 源端会话时区
    server-time-zone = "Asia/Shanghai"
  }
}

sink {
  Doris {
    plugin_input = "orders_cdc"
    fenodes = "doris-fe:8030"
    username = "root"
    password = ""
    database = "sync_demo"
    table = "orders"
    sink.label-prefix = "orders-cdc"
    sink.enable-delete = true
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    # 示例值：请替换为你希望 Doris DATETIME 使用的目标时区
    sink.datetime-timezone = "Asia/Shanghai"
    doris.config = {
      format = "csv"
      column_separator = ","
    }
  }
}
```

## 时区设置

示例源表把 `updated_at` 声明为 `TIMESTAMP`，Doris sink 会把它写入 `DATETIME` 列。有两个选项会影响这个值的解析和写入：

- MySQL-CDC source 的 `server-time-zone`：SeaTunnel 读取 MySQL `TIMESTAMP` 值时使用的源端转换时区。设置该选项本身不会在 MySQL 中执行 `SET SESSION time_zone`，也不会修改 MySQL 的会话时区变量；请把它设置为与实际 MySQL 源端连接使用的时区一致。不设置时，SeaTunnel 使用 JVM 系统时区。
- Doris sink 的 `sink.datetime-timezone`：把 `TIMESTAMP_TZ` 值写入 Doris `DATETIME` 列时，按哪个时区转换成对应的本地日期时间（wall-clock 时间）。不设置时，SeaTunnel 使用 JVM 默认时区。

MySQL `TIMESTAMP` 在 SeaTunnel 中会映射为 `TIMESTAMP_TZ`，它表示一个确定的时间点。`sink.datetime-timezone` 决定把这个时间点按哪个时区的本地日期时间写入 Doris。因此这两个选项含义不同，取值也可以不同。例如，保持 `server-time-zone = "Asia/Shanghai"`，同时设置 `sink.datetime-timezone = "UTC"`，按 `Asia/Shanghai` 转换时区读取的时间就会以 UTC 本地时间写入 Doris。

最小配置里的 `Asia/Shanghai` 只是两个选项的示例值。请把 `server-time-zone` 替换为 SeaTunnel 读取源端 `TIMESTAMP` 时应使用的实际源端连接时区，把 `sink.datetime-timezone` 替换为你希望 Doris `DATETIME` 使用的目标时区。你可以在 MySQL 中执行 `SELECT @@session.time_zone, @@system_time_zone;` 查看实际会话时区，并确保 `server-time-zone` 与源端连接使用的时区一致；在 Doris 中可以执行 `SHOW VARIABLES LIKE 'time_zone';` 查看时区设置。

## 运行任务

把配置保存为 `config/mysql-cdc-to-doris.conf`，然后用本地模式启动 SeaTunnel：

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/mysql-cdc-to-doris.conf -m local
```

这是一条流式 CDC 作业，所以执行下面的验证 SQL 时，任务需要保持运行中。

## 验证结果

1. 启动作业，等首轮快照完成。
2. 在 MySQL 中执行下面几条变更：

```sql
INSERT INTO inventory.orders (id, order_status, amount, updated_at)
VALUES (1003, 'CREATED', 39.99, NOW());

UPDATE inventory.orders
SET order_status = 'PAID', updated_at = NOW()
WHERE id = 1001;

DELETE FROM inventory.orders
WHERE id = 1002;
```

3. 在 Doris 中查询最新结果：

```sql
SELECT COUNT(*) FROM sync_demo.orders;
SELECT id, order_status, amount FROM sync_demo.orders ORDER BY id;
```

此时你应该能看到 `1001` 变成 `PAID`，`1003` 成功插入，`1002` 已经消失。如果 MySQL 的新增、更新、删除都能体现在 Doris 里，这条链路就是通的。

4. 用一条已知的源端时间点检查时区转换。先在 MySQL 中显式设置**写入会话**的时区，并写入一个固定的 `TIMESTAMP` 值：

```sql
SET SESSION time_zone = '+08:00';

UPDATE inventory.orders
SET updated_at = '2026-06-26 00:08:32'
WHERE id = 1001;
```

在 `+08:00` 的写入会话中，`2026-06-26 00:08:32` 和 UTC 时间 `2026-06-25 16:08:32` 是同一个时间点。写入会话只用于把字面值编码成这个时间点；`server-time-zone` 是 SeaTunnel 读取 MySQL `TIMESTAMP` 时使用的源端转换时区，不需要和写入会话相同。然后查询 Doris：

```sql
SELECT id, updated_at FROM sync_demo.orders WHERE id = 1001;
```

在示例配置 `server-time-zone = "Asia/Shanghai"`（MySQL-CDC 的转换时区）和上面的 `+08:00` 写入会话前提下，Doris 中 `updated_at` 的期望值取决于你的 `sink.datetime-timezone`（下表只是示例）：

| `sink.datetime-timezone` | Doris `updated_at` 期望值 |
|---|---|
| `Asia/Shanghai` | `2026-06-26 00:08:32` |
| `UTC` | `2026-06-25 16:08:32` |

请把示例时区替换成你自己的配置。如果 `sink.datetime-timezone` 是其他时区，期望值就是同一时间点（UTC `2026-06-25 16:08:32`）在该时区下的本地日期时间。如果 Doris 显示的值不符合预期，请先根据执行 `UPDATE` 时使用的显式写入会话算出输入时间点，再检查 `server-time-zone` 是否设置为 SeaTunnel 读取该 MySQL `TIMESTAMP` 时应使用的实际源端连接时区，以及 `sink.datetime-timezone` 是否是你希望 Doris `DATETIME` 使用的时区。

## 常见坑

- MySQL 没开 binlog，或者 binlog 不是 `ROW` 格式。
- CDC 用户缺少复制相关权限。
- `server-id` 和其他 MySQL 副本或 CDC 作业冲突。
- 多个运行中的任务复用了同一个 `sink.label-prefix`，导致 Doris stream load 冲突。
- 开启了删除同步，但 Doris 目标表模型不支持预期的删除行为。
- 源表没有稳定主键，导致 Doris 自动建表和下游 upsert 结果都不稳定。
- 没有设置 `server-time-zone` 或 `sink.datetime-timezone`，或者设置的值和数据库实际时区不一致，导致 `updated_at` 按错误的时区转换。两个选项都未设置时会回退到 SeaTunnel 的 JVM 默认时区；如果 MySQL 源端连接、JVM 和 Doris 目标时区不一致，写入 Doris `DATETIME` 的 `TIMESTAMP` 值就可能发生偏移。请显式设置两个选项，并按[验证结果](#验证结果)检查实际值。

## 相关文档

- [MySQL CDC Source](../../connectors/source/MySQL-CDC.md)
- [Doris Sink](../../connectors/sink/Doris.md)
- [SeaTunnel 引擎快速开始](../locally/quick-start-seatunnel-engine.md)
