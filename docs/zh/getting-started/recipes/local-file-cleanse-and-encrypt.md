---
title: 本地 CSV 清洗、校验与加密输出
---

# 本地 CSV 清洗、校验与加密输出

这条场景教程面向外部合作方或上游每日落盘的订单 CSV 文件在入湖/入仓前的预处理场景，演示一条零外部数据库、零外部集群依赖的本地批处理链路：使用 `LocalFile` Source 读取本地 CSV 订单文件，通过 `DataValidator` 对每行数据做质量校验并将脏数据路由到错误表，通过 `TableFilter` 将正常流与隔离流拆分，再对正常流执行 `Sql` 规范化清洗和 `FieldEncrypt`（`AES_GCM`）邮箱加密，最终通过两个 `LocalFile` Sink 分别输出按日期分区的 JSON 文件和独立的脏数据隔离区 JSON 文件。

## 前置条件

1. 先使用 **Apache SeaTunnel 3.1.0 及以上版本**完成 [跑第一个任务](../locally/run-your-first-job.md)（已基于官方 Apache SeaTunnel `3.1.0` 二进制发行包完成端到端验证；早期 2.3.x 版本尚未在 `FieldEncrypt` 中支持 `AES_GCM`）。本教程适用于 Linux 或 macOS 上的 SeaTunnel Zeta 本地模式。将 `SEATUNNEL_HOME` 设置为 SeaTunnel 发行包的解压目录，不需要检出源码。
2. 安装与发行包版本一致的 `connector-file-local`。参照 [部署文档](../locally/deployment.md)，在 `config/plugin_config` 中包含以下条目，并保留环境中其他任务需要的连接器：

```plugin_config
--seatunnel-connectors--
connector-file-local
--end--
```

3. 安装连接器并确认 jar 已就位（`DataValidator`、`TableFilter`、`Sql`、`FieldEncrypt` 均为发行包内置 Transform）：

```bash
cd "${SEATUNNEL_HOME}"
sh bin/install-plugin.sh
ls connectors | grep 'connector-file-local'
```

4. 准备一个未使用的本地工作目录（例如 `/tmp/seatunnel-csv-recipe`），并确保 SeaTunnel 进程对该目录具有读写权限。

## 准备源数据

创建独立的测试输入目录并写入样例 CSV 文件：

```bash
mkdir -p /tmp/seatunnel-csv-recipe/input
cat <<'EOF' > /tmp/seatunnel-csv-recipe/input/orders.csv
order_id,customer_name,email,amount,status,order_date
1001," Alice Chen ",alice@example.com,99.50,completed,2026-08-23
1002,Bob Li,bob@example.com,199.00,pending,2026-08-23
1003,Carol Wang,carol@example.com,49.90,COMPLETED,2026-08-24
1004,David Wu,david@example.com,350.00,paid,2026-08-24
1005,Eve Zhou,eve@example.com,-15.00,cancelled,2026-08-24
1006,Frank Sun,not-an-email,88.00,paid,2026-08-24
EOF
```

这六条订单跨越两个日期，并特意包含两条不符合质量规则的记录：

- 订单 `1001` 的 `customer_name` 带首尾空格、`status` 为小写，用于演示 SQL 清洗规范化。
- 订单 `1005` 的 `amount` 为负数（`-15.00`），会触发 `RANGE` 校验失败。
- 订单 `1006` 的 `email` 格式非法（`not-an-email`），会触发内置 `EMAIL` UDF 校验失败。

## 完整配置

将以下内容保存到 SeaTunnel 发行包内的 `config/local-file-cleanse-and-encrypt.conf`。

:::caution 请替换示例加密密钥

`base64:AAAAAAAAAAAAAAAAAAAAAA==` 仅是用于本地演示的全零 16 字节占位密钥。在任何真实环境中都应生成独立的随机 16、24 或 32 字节 Base64 编码 AES 密钥，不要将真实密钥提交到代码仓库。

:::

```hocon
env {
  job.name = "local_csv_cleanse_and_encrypt"
  job.mode = "BATCH"
  parallelism = 1
}

source {
  LocalFile {
    plugin_output = "raw_orders"
    path = "/tmp/seatunnel-csv-recipe/input/orders.csv"
    file_format_type = "csv"
    csv_use_header_line = true
    schema {
      table = "orders"
      fields {
        order_id = bigint
        customer_name = string
        email = string
        amount = "decimal(10, 2)"
        status = string
        order_date = string
      }
    }
  }
}

transform {
  DataValidator {
    plugin_input = ["raw_orders"]
    plugin_output = "validated_orders"
    row_error_handle_way = "ROUTE_TO_TABLE"
    row_error_handle_way.error_table = "invalid_orders"
    field_rules = [
      {
        field_name = "customer_name"
        rule_type = "NOT_NULL"
        custom_message = "customer_name must not be null"
      },
      {
        field_name = "amount"
        rule_type = "RANGE"
        min_value = "0"
        min_inclusive = true
        custom_message = "amount must be non-negative"
      },
      {
        field_name = "email"
        rule_type = "UDF"
        function_name = "EMAIL"
        custom_message = "invalid email format"
      }
    ]
  }

  TableFilter {
    plugin_input = ["validated_orders"]
    plugin_output = "valid_orders"
    table_pattern = "^orders$"
  }

  TableFilter {
    plugin_input = ["validated_orders"]
    plugin_output = "quarantine_orders"
    table_pattern = "^invalid_orders$"
  }

  Sql {
    plugin_input = ["valid_orders"]
    plugin_output = "normalized_orders"
    query = """
      select
        order_id,
        trim(customer_name) as customer_name,
        email,
        amount,
        upper(status) as order_status,
        order_date
      from valid_orders
    """
  }

  FieldEncrypt {
    plugin_input = ["normalized_orders"]
    plugin_output = "protected_orders"
    fields = ["email"]
    algorithm = "AES_GCM"
    key = "base64:AAAAAAAAAAAAAAAAAAAAAA=="
    mode = "encrypt"
  }
}

sink {
  LocalFile {
    plugin_input = ["protected_orders"]
    path = "/tmp/seatunnel-csv-recipe/output/valid_orders"
    tmp_path = "/tmp/seatunnel-csv-recipe/tmp/valid"
    file_format_type = "json"
    have_partition = true
    partition_by = ["order_date"]
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }

  LocalFile {
    plugin_input = ["quarantine_orders"]
    path = "/tmp/seatunnel-csv-recipe/output/quarantine_orders"
    tmp_path = "/tmp/seatunnel-csv-recipe/tmp/quarantine"
    file_format_type = "json"
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```

为什么这里使用两个 `TableFilter`：`DataValidator` 在 `ROUTE_TO_TABLE` 模式下会向下游输出两张 Schema 不同的表（`orders` 与 `invalid_orders`）。先按表名分流，才能让正常流安全执行 `Sql`、`FieldEncrypt` 和按 `order_date` 分区写入，同时让固定五列结构的错误表直接落盘到独立隔离目录，避免因字段缺失报错。

:::caution 隔离区记录包含未加密的明文 PII

由于 `DataValidator` 执行在 `FieldEncrypt` **之前**，被路由到 `quarantine_orders` 的错误记录会在 `original_data` 中保留未加密的原始字段。例如订单 `1005` 因 `amount` 校验失败被隔离，其有效邮箱 `eve@example.com` 会以明文形式写入 `quarantine_orders`。处理真实用户数据时，请严格限制隔离目录的访问权限、启用存储静态加密，或在路由异常行之前先完成加密/脱敏。

:::

## 运行任务

先执行离线配置检查，再以 Zeta 本地模式运行批处理任务：

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --check --config ./config/local-file-cleanse-and-encrypt.conf -m local
./bin/seatunnel.sh --config ./config/local-file-cleanse-and-encrypt.conf -m local
```

等待任务完成，统计摘要应显示 `Total Read Count : 6`、`Total Write Count : 6`（其中 `4` 条正常记录分两个日期分区写入 `valid_orders`，`2` 条异常记录写入 `quarantine_orders`）、`Total Failed Count : 0`。

:::caution 重复运行会追加数据

两个 Sink 均使用 `APPEND_DATA`：对相同的输出路径重复运行会继续写入新文件并产生重复记录。再次验证前请使用新的输出目录。

:::

## 验证结果

### 检查输出目录结构

```bash
find /tmp/seatunnel-csv-recipe/output -type f | sort
```

预期目录布局如下：

```text
/tmp/seatunnel-csv-recipe/output/
├── quarantine_orders/
│   └── <generated-file>.json
└── valid_orders/
    ├── order_date=2026-08-23/
    │   └── <generated-file>.json
    └── order_date=2026-08-24/
        └── <generated-file>.json
```

具体文件名由事务 ID 与子任务编号决定。

### 检查清洗并加密后的正常记录

查看 `valid_orders` 下的 JSON 输出：

```bash
cat /tmp/seatunnel-csv-recipe/output/valid_orders/order_date=2026-08-23/*.json
cat /tmp/seatunnel-csv-recipe/output/valid_orders/order_date=2026-08-24/*.json
```

基于样例 CSV 运行一次后，两个日期分区下应各产出 2 条记录（共 4 条）：

| 分区目录 | `order_id` | `customer_name` | `email` | `amount` | `order_status` |
| --- | --- | --- | --- | --- | --- |
| `order_date=2026-08-23` | `1001` | `Alice Chen` | Base64 AES-GCM 密文 | `99.50` | `COMPLETED` |
| `order_date=2026-08-23` | `1002` | `Bob Li` | Base64 AES-GCM 密文 | `199.00` | `PENDING` |
| `order_date=2026-08-24` | `1003` | `Carol Wang` | Base64 AES-GCM 密文 | `49.90` | `COMPLETED` |
| `order_date=2026-08-24` | `1004` | `David Wu` | Base64 AES-GCM 密文 | `350.00` | `PAID` |

- `is_partition_field_write_in_file` 默认为 `false`，因此 `order_date` 体现在分区目录名中，不会重复写入每条 JSON 记录；如果下游读取器需要文件中也包含 `order_date`，可显式设置 `is_partition_field_write_in_file = true`。
- `FieldEncrypt` 使用 `AES_GCM` 时会为每个值生成随机 12 字节 IV，因此每次运行的 Base64 密文各不相同。如需验证解密还原，可将输出 JSON 再接入 `mode = "decrypt"`、`algorithm = "AES_GCM"` 且使用相同 `key` 的 `FieldEncrypt` Transform。

### 检查隔离区中的异常记录

查看 `quarantine_orders` 下的 JSON 输出：

```bash
cat /tmp/seatunnel-csv-recipe/output/quarantine_orders/*.json
```

应包含 2 条错误记录，其中 `source_table_path` 为 `"orders"`，`original_data` 保存未加密的原始整行 JSON（因此订单 `1005` 会以明文保留 `"email":"eve@example.com"`），`validation_errors` 记录失败规则明细：

- 订单 `1005`：`[{"error_message":"amount must be non-negative","field_name":"amount"}]`
- 订单 `1006`：`[{"error_message":"invalid email format","field_name":"email"}]`

## 常见排查点

- 如果修改了 `schema.table` 或 `row_error_handle_way.error_table`，但未同步调整两个 `TableFilter` 的 `table_pattern`（`^orders$` 与 `^invalid_orders$`），数据会在分流阶段被过滤掉。
- 如果把 `orders` 和 `invalid_orders` 一起送入按 `order_date` 分区的同一个 `LocalFile` Sink，会因错误表固定结构中不含 `order_date` 字段而失败。
- 如果漏配 `csv_use_header_line = true`，CSV 表头会被当成数据行解析，导致 `order_id` 解析 `bigint` 报错。
- 在 Windows 上运行 `LocalFile` Sink 时，由于底层通过 Hadoop `RawLocalFileSystem` 创建目录，需要配置包含 `winutils.exe` 的 `HADOOP_HOME`（或 `hadoop.home.dir`）；Linux/macOS 可直接运行。

## 相关文档

- [LocalFile Source](../../connectors/source/LocalFile.md)
- [DataValidator Transform](../../transforms/data-validator.md)
- [TableFilter Transform](../../transforms/table-filter.md)
- [SQL Transform](../../transforms/sql.md)
- [FieldEncrypt Transform](../../transforms/encrypt.md)
- [LocalFile Sink](../../connectors/sink/LocalFile.md)
