---
title: 药品库存 CSV 到 PostgreSQL
---

# 药品库存 CSV 到 PostgreSQL

本教程展示一个小型批处理 ETL 流程：使用 `LocalFile` 读取模拟药品库存 CSV 文件，通过 `Sql` Transform 计算库存状态和库存金额，再使用 `Jdbc` Sink 将处理后的记录写入 PostgreSQL。样例仅包含虚构的产品和库存数据，不包含患者、处方医生、药房客户或商业账户信息。

## 前置条件

1. Apache SeaTunnel **3.1.0 或更高版本**，使用 Zeta 引擎并以本地模式运行。本教程采用当前版本的连接器配置方式。
2. 本地运行的 PostgreSQL 14 或更高版本，以及拥有目标表创建和数据插入权限的数据库用户。
3. 安装与 SeaTunnel 发行版版本一致的 `connector-file-local` 和 `connector-jdbc` 插件。在 `${SEATUNNEL_HOME}/config/plugin_config` 中添加以下两项（保留环境中已有的其他连接器配置）：

~~~text
--seatunnel-connectors--
connector-file-local
connector-jdbc
--end--
~~~

然后安装插件：

~~~bash
cd "${SEATUNNEL_HOME}"
sh bin/install-plugin.sh
ls connectors | grep -E 'connector-file-local|connector-jdbc'
~~~

4. 下载与 PostgreSQL 服务端和 Java 运行环境兼容的 PostgreSQL JDBC 驱动。对于 Zeta 引擎，将驱动 JAR 放在运行 SeaTunnel 的机器上的 `${SEATUNNEL_HOME}/lib/` 目录中。如果 SeaTunnel 进程已经启动，请重启进程以加载驱动。SeaTunnel 不会捆绑所有厂商的 JDBC 驱动。

## 准备模拟 CSV 数据

创建工作目录和样例输入文件：

~~~bash
mkdir -p /tmp/seatunnel-pharmacy-demo/{data,config}
cat <<'EOF' > /tmp/seatunnel-pharmacy-demo/data/pharmacy_inventory.csv
product_id,product_name,quantity,reorder_level,unit_price
MED-001,Paracetamol 500mg,120,30,2.50
MED-002,Amoxicillin 500mg,18,25,8.75
MED-003,Saline 0.9%,0,10,4.20
MED-004,Vitamin D3 1000 IU,55,20,6.40
MED-005,Ibuprofen 200mg,7,15,3.10
EOF
~~~

库存状态按以下顺序判断：

| 条件 | `stock_status` |
| --- | --- |
| `quantity = 0` | `OUT_OF_STOCK` |
| `quantity < reorder_level` | `LOW_STOCK` |
| 其他情况 | `IN_STOCK` |

`inventory_value` 按 `quantity * unit_price` 计算，并转换为 `DECIMAL(12, 2)`。

## 准备 PostgreSQL

首次使用时创建演示数据库（数据库已经存在时跳过此步骤）：

~~~bash
psql -U postgres -d postgres -c "CREATE DATABASE pharmacy_demo;"
~~~

连接到 `pharmacy_demo` 数据库并创建目标表：

~~~sql
CREATE TABLE IF NOT EXISTS public.inventory_summary (
  product_id VARCHAR(20) PRIMARY KEY,
  product_name VARCHAR(120) NOT NULL,
  quantity INTEGER NOT NULL CHECK (quantity >= 0),
  reorder_level INTEGER NOT NULL CHECK (reorder_level >= 0),
  unit_price NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),
  stock_status VARCHAR(20) NOT NULL,
  inventory_value NUMERIC(12, 2) NOT NULL
);
~~~

例如，将 DDL 保存为 `create_tables.sql`，然后执行：

~~~bash
psql -U postgres -d pharmacy_demo -f create_tables.sql
~~~

## 完整 SeaTunnel 配置

将以下配置保存为 `/tmp/seatunnel-pharmacy-demo/config/inventory-to-postgresql.conf`。将示例用户名和密码替换为本地 PostgreSQL 实例的凭据。不要提交真实凭据。

~~~hocon
env {
  job.name = "pharmacy_inventory_csv_to_postgresql"
  job.mode = "BATCH"
  parallelism = 1
}

source {
  LocalFile {
    plugin_output = "pharmacy_inventory"
    path = "/tmp/seatunnel-pharmacy-demo/data/pharmacy_inventory.csv"
    file_format_type = "csv"
    csv_use_header_line = true
    encoding = "UTF-8"

    schema {
      table = "pharmacy_inventory"
      fields {
        product_id = string
        product_name = string
        quantity = int
        reorder_level = int
        unit_price = "decimal(10, 2)"
      }
    }
  }
}

transform {
  Sql {
    plugin_input = ["pharmacy_inventory"]
    plugin_output = "inventory_enriched"
    query = """
      SELECT
        product_id,
        product_name,
        quantity,
        reorder_level,
        unit_price,
        CASE
          WHEN quantity = 0 THEN 'OUT_OF_STOCK'
          WHEN quantity < reorder_level THEN 'LOW_STOCK'
          ELSE 'IN_STOCK'
        END AS stock_status,
        CAST(quantity * unit_price AS DECIMAL(12, 2)) AS inventory_value
      FROM pharmacy_inventory
    """
  }
}

sink {
  Jdbc {
    plugin_input = ["inventory_enriched"]
    url = "jdbc:postgresql://localhost:5432/pharmacy_demo"
    driver = "org.postgresql.Driver"
    username = "postgres"
    password = "change_me"

    generate_sink_sql = true
    database = "pharmacy_demo"
    table = "public.inventory_summary"
    schema_save_mode = "ERROR_WHEN_SCHEMA_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
    batch_size = 1000
  }
}
~~~

`plugin_output` 和 `plugin_input` 用于连接 Source、Transform 和 Sink 三个阶段。Source Schema 将 SQL 关系表名声明为 `pharmacy_inventory`，SQL 查询通过该表名读取字段并计算两个新列。

## 检查并运行任务

在演示工作目录中执行以下命令：

~~~bash
cd /tmp/seatunnel-pharmacy-demo
"${SEATUNNEL_HOME}/bin/seatunnel.sh" --check --config ./config/inventory-to-postgresql.conf -m local
"${SEATUNNEL_HOME}/bin/seatunnel.sh" --config ./config/inventory-to-postgresql.conf -m local
~~~

第一条命令检查配置，第二条命令通过 Zeta 本地模式提交批处理任务。首次运行前请确保目标表为空。

## 验证 PostgreSQL 输出

连接到 `pharmacy_demo` 数据库并执行：

~~~sql
SELECT
  product_id,
  product_name,
  quantity,
  reorder_level,
  unit_price,
  stock_status,
  inventory_value
FROM public.inventory_summary
ORDER BY product_id;
~~~

预期结果：

| product_id | quantity | reorder_level | stock_status | inventory_value |
| --- | ---: | ---: | --- | ---: |
| MED-001 | 120 | 30 | IN_STOCK | 300.00 |
| MED-002 | 18 | 25 | LOW_STOCK | 157.50 |
| MED-003 | 0 | 10 | OUT_OF_STOCK | 0.00 |
| MED-004 | 55 | 20 | IN_STOCK | 352.00 |
| MED-005 | 7 | 15 | LOW_STOCK | 21.70 |

预期值也可以独立核对：例如，`120 * 2.50 = 300.00`；当库存数量为零时，状态为 `OUT_OF_STOCK`，库存金额为 `0.00`。

## 再次运行

Sink 使用 `APPEND_DATA`，目标表的 `product_id` 是主键。使用同一份样例数据再次运行前，只清空这个演示表：

~~~sql
TRUNCATE TABLE public.inventory_summary;
~~~

然后重新运行任务。不要对包含需要保留的数据的表执行此重置操作。

## 常见问题

- 两个连接器插件和 PostgreSQL JDBC 驱动必须与 SeaTunnel 发行版及 Java 运行环境兼容。
- 对于 Zeta 引擎，PostgreSQL JDBC 驱动应放在 `${SEATUNNEL_HOME}/lib/`，而不是源码目录中。
- 任务读取配置中显示的绝对 CSV 路径。如果样例文件存放在其他位置，请同步修改该路径。
- 如果未先清空目标表就再次运行，可能会因 `product_id` 主键冲突而失败。
- 改造示例时，请保持 `schema.table`、Source 的 `plugin_output`、SQL 的 `plugin_input` 与 SQL `FROM` 关系表名一致。

## 相关文档

- [LocalFile Source](../../connectors/source/LocalFile.md)
- [SQL Transform](../../transforms/sql.md)
- [JDBC Sink](../../connectors/sink/Jdbc.md)
- [场景教程总览](./overview.md)
