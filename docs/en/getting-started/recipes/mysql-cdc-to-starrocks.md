---
sidebar_position: 7
title: MySQL CDC to StarRocks
---

# MySQL CDC to StarRocks

Use this recipe when you want to capture row-level changes from MySQL and keep a StarRocks Primary Key table updated continuously. It was validated with SeaTunnel 3.1.0, MySQL 8.0, and StarRocks 4.2.0.

## Prerequisites

1. Finish [Run your first job](../locally/run-your-first-job.md) and make sure local execution works.

2. Install the plugins required by this recipe. Follow [Deployment > Download The Connector Plugins](../locally/deployment.md#download-the-connector-plugins), then keep only the plugins below in `config/plugin_config`:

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

3. Put the MySQL JDBC driver into `${SEATUNNEL_HOME}/lib` for SeaTunnel Zeta. Both the MySQL CDC source and the StarRocks sink use this driver:

```bash
ls "${SEATUNNEL_HOME}/lib" | grep -E 'mysql-connector'
```

If the jar is missing, download `mysql-connector-java-8.0.28.jar` and copy it into `lib`. If you use Flink or Spark, put the same jar in the engine plugin directory that your runtime loads.

4. Prepare the MySQL source table. A stable primary key is required so updates and deletes can be replayed downstream.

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

5. Create the MySQL CDC user and grant the privileges required by the [MySQL CDC source](../../connectors/source/MySQL-CDC.md):

```sql
CREATE USER IF NOT EXISTS 'st_user_source'@'%' IDENTIFIED BY 'mysqlpw';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
ON *.* TO 'st_user_source'@'%';
FLUSH PRIVILEGES;
```

6. Verify that MySQL binlog is ready for CDC:

```sql
SHOW VARIABLES WHERE variable_name IN ('log_bin', 'binlog_format', 'binlog_row_image');
```

The expected values are `log_bin = ON`, `binlog_format = ROW`, and `binlog_row_image = FULL`. If they are not set yet, update `my.cnf` and restart MySQL:

```ini
[mysqld]
server-id = 223344
log_bin = mysql-bin
binlog_format = ROW
binlog_row_image = FULL
```

7. Create the StarRocks target database and Primary Key table. `enable_upsert_delete` only works with the Primary Key model.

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

## Minimal configuration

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

`nodeUrls` points to the StarRocks FE HTTP port (`8030`). `base-url` points to the FE MySQL protocol port (`9030`).

## Run the job

Save the config as `config/mysql-cdc-to-starrocks.conf`, then start SeaTunnel in local mode:

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/mysql-cdc-to-starrocks.conf -m local
```

This is a streaming CDC job, so keep it running while you execute the validation SQL below.

## Validation result

1. Start the job and wait for the initial snapshot to finish.
2. Change the source rows in MySQL:

```sql
UPDATE inventory.orders
SET status = 'PAID', amount = 120.00
WHERE id = 1;

DELETE FROM inventory.orders
WHERE id = 2;

INSERT INTO inventory.orders (id, order_no, amount, status, updated_at)
VALUES (3, 'A003', 300.00, 'NEW', '2026-01-01 10:10:00');
```

3. Query StarRocks and confirm that the latest state is visible there:

```sql
SELECT COUNT(*) FROM sync_demo.orders;
SELECT id, order_no, amount, status, updated_at
FROM sync_demo.orders
ORDER BY id;
```

You should now see row `1` with `status = PAID` and `amount = 120.00`, row `3` with `status = NEW`, and no remaining row `2`. If inserts, updates, and deletes from MySQL are reflected in StarRocks, the pipeline is working.

## Common pitfalls

- `No suitable driver found for jdbc:mysql://...`: put `mysql-connector-java-8.0.28.jar` in `${SEATUNNEL_HOME}/lib`, not in `connectors/`.
- The StarRocks table is not a Primary Key table, or `enable_upsert_delete` is not enabled, so deletes are not applied.
- `nodeUrls` and `base-url` use the wrong ports. Use `8030` for FE HTTP and `9030` for the FE MySQL protocol.
- MySQL binlog is not enabled or is not using `ROW` format with `FULL` row images.
- The CDC user is missing replication privileges.
- `server-id` conflicts with another MySQL replica or CDC job.
- The target table does not exist. Create it before starting the job, or verify that the sink's schema save mode can create it correctly.

## Related docs

- [MySQL CDC source](../../connectors/source/MySQL-CDC.md)
- [StarRocks sink](../../connectors/sink/StarRocks.md)
- [SeaTunnel Engine quick start](../locally/quick-start-seatunnel-engine.md)
