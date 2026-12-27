---
sidebar_position: 7
title: MySQL CDC 到 StarRocks
---

# MySQL CDC 到 StarRocks

当你想把 MySQL 的行级变更持续同步到 StarRocks，并让 StarRocks 的 Primary Key 表始终保持最新状态时，可以使用这条链路。本文已在 SeaTunnel 3.1.0、MySQL 8.0 和 StarRocks 4.2.0 上验证。

## 前置条件

1. 先完成 [跑第一个任务](../locally/run-your-first-job.md)，确认本地基础链路正常。

2. 安装这条链路需要的插件。先看 [部署 > 下载连接器插件](../locally/deployment.md#下载连接器插件)，然后把 `config/plugin_config` 改成下面这样：

```plugin_config
--seatunnel-connectors--
connector-cdc-mysql
connector-starrocks
--end--
```

```bash
cd "${SEATUNNEL_HOME}"
sh bin/install-plugin.sh
ls connectors | grep -E 'connector-(cdc-mysql|starrocks)'
```

3. 如果你用的是 SeaTunnel Zeta，把 MySQL JDBC 驱动放进 `${SEATUNNEL_HOME}/lib`。MySQL-CDC source 和 StarRocks sink 都需要这个驱动：

```bash
ls "${SEATUNNEL_HOME}/lib" | grep -E 'mysql-connector'
```

如果缺少 jar，就下载 `mysql-connector-java-8.0.28.jar` 放到 `lib`。如果你用的是 Flink 或 Spark，就把同一个 jar 放到对应引擎实际加载的插件目录里。

4. 准备 MySQL 源表。这条链路依赖稳定主键，这样下游才能正确回放更新和删除事件。

```sql
CREATE DATABASE IF NOT EXISTS inventory;

CREATE TABLE IF NOT EXISTS inventory.orders (
  id BIGINT PRIMARY KEY,
  order_no VARCHAR(64),
  amount DECIMAL(10, 2),
  status VARCHAR(16),
  updated_at DATETIME
);

INSERT INTO inventory.orders (id, order_no, amount, status, updated_at) VALUES
  (1, 'A001', 100.00, 'NEW', '2026-01-01 10:00:00'),
  (2, 'A002', 200.00, 'NEW', '2026-01-01 10:05:00');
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

期望值是 `log_bin = ON`、`binlog_format = ROW`、`binlog_row_image = FULL`。如果还没有配置好，就修改 `my.cnf` 并重启 MySQL：

```ini
[mysqld]
server-id = 223344
log_bin = mysql-bin
binlog_format = ROW
binlog_row_image = FULL
```

7. 创建 StarRocks 目标库和 Primary Key 表。`enable_upsert_delete` 只支持 Primary Key 模型。

```sql
CREATE DATABASE IF NOT EXISTS sync_demo;

CREATE TABLE IF NOT EXISTS sync_demo.orders (
  id BIGINT,
  order_no VARCHAR(64),
  amount DECIMAL(10, 2),
  status VARCHAR(16),
  updated_at DATETIME
) ENGINE=OLAP
PRIMARY KEY (id)
DISTRIBUTED BY HASH(id) BUCKETS 1
PROPERTIES ("replication_num" = "1");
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
    server-time-zone = "Asia/Shanghai"
  }
}

sink {
  StarRocks {
    plugin_input = "orders_cdc"
    nodeUrls = ["starrocks-fe:8030"]
    base-url = "jdbc:mysql://starrocks-fe:9030/"
    username = "root"
    password = ""
    database = "sync_demo"
    table = "orders"
    enable_upsert_delete = true
  }
}
```

`nodeUrls` 指向 StarRocks FE 的 HTTP 端口（`8030`），`base-url` 指向 FE 的 MySQL 协议端口（`9030`）。

## 运行任务

把配置保存为 `config/mysql-cdc-to-starrocks.conf`，然后用本地模式启动 SeaTunnel：

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/mysql-cdc-to-starrocks.conf -m local
```

这是一条流式 CDC 作业，所以执行下面的验证 SQL 时，任务需要保持运行中。

## 验证结果

1. 启动作业，等首轮快照完成。
2. 在 MySQL 中执行下面几条变更：

```sql
UPDATE inventory.orders
SET status = 'PAID', amount = 120.00
WHERE id = 1;

DELETE FROM inventory.orders
WHERE id = 2;

INSERT INTO inventory.orders (id, order_no, amount, status, updated_at)
VALUES (3, 'A003', 300.00, 'NEW', '2026-01-01 10:10:00');
```

3. 在 StarRocks 中查询最新结果：

```sql
SELECT COUNT(*) FROM sync_demo.orders;
SELECT id, order_no, amount, status, updated_at
FROM sync_demo.orders
ORDER BY id;
```

此时你应该能看到 `id=1` 的记录变成 `PAID`、金额为 `120.00`，`id=3` 的记录为 `NEW`，并且 `id=2` 已经消失。如果 MySQL 的新增、更新、删除都能体现在 StarRocks 里，这条链路就是通的。

## 常见坑

- `No suitable driver found for jdbc:mysql://...`：把 `mysql-connector-java-8.0.28.jar` 放到 `${SEATUNNEL_HOME}/lib`，不要放到 `connectors/`。
- StarRocks 表不是 Primary Key 模型，或者没有开启 `enable_upsert_delete`，导致删除事件不生效。
- `nodeUrls` 和 `base-url` 端口写错。`nodeUrls` 用 FE HTTP 的 `8030`，`base-url` 用 FE MySQL 协议的 `9030`。
- MySQL 没开 binlog，或者 binlog 不是 `ROW` 格式、`binlog_row_image` 不是 `FULL`。
- CDC 用户缺少复制相关权限。
- `server-id` 和其他 MySQL 副本或 CDC 作业冲突。
- 目标表不存在。启动任务前先建表，或者确认 sink 的 schema save mode 能正确创建表。

## 相关文档

- [MySQL CDC Source](../../connectors/source/MySQL-CDC.md)
- [StarRocks Sink](../../connectors/sink/StarRocks.md)
- [SeaTunnel 引擎快速开始](../locally/quick-start-seatunnel-engine.md)
