---
sidebar_position: 1
title: MySQL CDC to Doris
---

# MySQL CDC to Doris

Use this recipe when you want to capture row-level changes from MySQL and keep a Doris table updated continuously.

## Prerequisites

1. Finish [Run your first job](../locally/run-your-first-job.md) and make sure local execution works.

2. Install the plugins required by this recipe. Follow [Deployment > Download The Connector Plugins](../locally/deployment.md#download-the-connector-plugins), then keep only the plugins below in `config/plugin_config`:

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

3. If you use SeaTunnel Zeta, download the MySQL JDBC driver and place it in `${SEATUNNEL_HOME}/lib`, then confirm the jar is visible:

```bash
ls "${SEATUNNEL_HOME}/lib" | grep -E 'mysql-connector'
```

If you use Flink or Spark instead of Zeta, put the same driver jar into the engine plugin directory that your runtime loads.

4. Prepare the MySQL source table. This recipe relies on a stable primary key so that updates and deletes can be replayed correctly downstream.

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

5. Create the MySQL CDC user and grant the same privileges required by the [MySQL CDC source](../../connectors/source/MySQL-CDC.md):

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

The expected values are `log_bin = ON`, `binlog_format = ROW`, and `binlog_row_image = FULL`.
If they are not set yet, update `my.cnf` and restart MySQL:

```ini
[mysqld]
server-id = 223344
log_bin = mysql-bin
binlog_format = ROW
binlog_row_image = FULL
```

7. Prepare the Doris target database. This recipe keeps `schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"`, so SeaTunnel will create `sync_demo.orders` automatically from the MySQL primary-key metadata on first startup.

```sql
CREATE DATABASE IF NOT EXISTS sync_demo;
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
    # Example value: replace with your MySQL source session time zone.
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
    # Example value: replace with the time zone for Doris DATETIME values.
    sink.datetime-timezone = "Asia/Shanghai"
    doris.config = {
      format = "csv"
      column_separator = ","
    }
  }
}
```

## Time zone settings

The example source table declares `updated_at` as `TIMESTAMP`, and the Doris sink writes it to a `DATETIME` column. Two options control how that value is interpreted:

- `server-time-zone` on the MySQL-CDC source configures the source conversion zone SeaTunnel uses when reading MySQL `TIMESTAMP` values. Setting this option does not itself execute `SET SESSION time_zone` on MySQL or change the MySQL session time zone variable; set it to match the actual zone of your MySQL source connection. If it is not set, SeaTunnel uses the JVM system time zone.
- `sink.datetime-timezone` on the Doris sink selects the wall-clock conversion for `TIMESTAMP_TZ` values written to Doris `DATETIME` columns. If it is not set, SeaTunnel uses the JVM default time zone.

MySQL `TIMESTAMP` values are represented as SeaTunnel `TIMESTAMP_TZ`, which carries a specific instant. `sink.datetime-timezone` decides how that instant is rendered as a Doris `DATETIME` wall-clock value. The two options therefore describe different things and can have different values. For example, with `server-time-zone = "Asia/Shanghai"` and `sink.datetime-timezone = "UTC"`, times read with the `Asia/Shanghai` conversion zone are written to Doris as UTC wall-clock times.

`Asia/Shanghai` in the minimal configuration is only an example for both options. Replace `server-time-zone` with the actual source connection zone SeaTunnel should use for conversion, and `sink.datetime-timezone` with the target zone you want for Doris `DATETIME` values. In MySQL, check the actual session settings with `SELECT @@session.time_zone, @@system_time_zone;` and make sure `server-time-zone` matches the zone used by your source connection. In Doris, check the setting with `SHOW VARIABLES LIKE 'time_zone';`.

## Run the job

Save the config as `config/mysql-cdc-to-doris.conf`, then start SeaTunnel in local mode:

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/mysql-cdc-to-doris.conf -m local
```

Keep the job running while you execute the validation SQL below, because this is a streaming CDC pipeline.

## Validation result

1. Start the job and wait for the initial snapshot to finish.
2. Change the source rows in MySQL:

```sql
INSERT INTO inventory.orders (id, order_status, amount, updated_at)
VALUES (1003, 'CREATED', 39.99, NOW());

UPDATE inventory.orders
SET order_status = 'PAID', updated_at = NOW()
WHERE id = 1001;

DELETE FROM inventory.orders
WHERE id = 1002;
```

3. Query Doris and confirm that the latest state is visible there:

```sql
SELECT COUNT(*) FROM sync_demo.orders;
SELECT id, order_status, amount FROM sync_demo.orders ORDER BY id;
```

You should now see row `1001` with status `PAID`, row `1003` with status `CREATED`, and no remaining row `1002`. If inserts, updates, and deletes from MySQL are reflected in Doris, the pipeline is working.

4. Check the time zone conversion with one known source instant. In MySQL, set an explicit **writer session** time zone and write a fixed `TIMESTAMP` value:

```sql
SET SESSION time_zone = '+08:00';

UPDATE inventory.orders
SET updated_at = '2026-06-26 00:08:32'
WHERE id = 1001;
```

In a `+08:00` writer session, `2026-06-26 00:08:32` is the same instant as `2026-06-25 16:08:32` UTC. The writer session only turns the literal into that instant; `server-time-zone` is the source conversion zone SeaTunnel uses when reading the MySQL `TIMESTAMP` and does not have to be the same session. Query Doris:

```sql
SELECT id, updated_at FROM sync_demo.orders WHERE id = 1001;
```

With `server-time-zone = "Asia/Shanghai"` in the example config ((the MySQL-CDC conversion zone)) and the `+08:00` writer session above, the expected Doris `updated_at` value depends on your `sink.datetime-timezone` (the values below are examples):

| `sink.datetime-timezone` | Expected Doris `updated_at` |
|---|---|
| `Asia/Shanghai` | `2026-06-26 00:08:32` |
| `UTC` | `2026-06-25 16:08:32` |

Replace the example zones with your own values. For any other `sink.datetime-timezone`, the expected value is the same instant (`2026-06-25 16:08:32` UTC) rendered in that zone. If Doris does not show the expected value, first compute the input instant from the explicit writer session used for the `UPDATE`, then check that `server-time-zone` is set to the actual source connection zone SeaTunnel should use when reading the MySQL `TIMESTAMP`, and that `sink.datetime-timezone` is the zone you want for the Doris `DATETIME` column.

## Common pitfalls

- MySQL binlog is not enabled or is not using `ROW` format.
- The CDC user is missing replication privileges.
- The `server-id` conflicts with another MySQL replica or another CDC job.
- `sink.label-prefix` is reused across multiple running jobs, which can cause Doris stream load conflicts.
- Delete propagation is enabled, but the Doris table model does not support the expected delete behavior.
- The source table has no stable primary key, so Doris auto-create and downstream upsert behavior are not deterministic.
- `server-time-zone` or `sink.datetime-timezone` is omitted or does not match your databases, so `updated_at` is converted with the wrong zone. When these options are unset, both fall back to the SeaTunnel JVM default zone, and MySQL `TIMESTAMP` values stored in Doris `DATETIME` columns can shift if the source connection, JVM, and Doris target zones differ. Set both options explicitly and verify the result with [Validation result](#validation-result).

## Related docs

- [MySQL CDC source](../../connectors/source/MySQL-CDC.md)
- [Doris sink](../../connectors/sink/Doris.md)
- [SeaTunnel Engine quick start](../locally/quick-start-seatunnel-engine.md)
