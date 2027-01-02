---
title: Pharmacy Inventory CSV to PostgreSQL
---

# Pharmacy Inventory CSV to PostgreSQL

This recipe demonstrates a small batch ETL pipeline for pharmacy inventory: read a synthetic CSV file with `LocalFile`, derive stock status and inventory value with the `Sql` transform, and write the enriched rows to PostgreSQL with the `Jdbc` sink. The fixture contains synthetic product and stock data only; it does not contain patient, prescriber, pharmacy-customer, or commercial account data.

## Prerequisites

1. Apache SeaTunnel **3.1.0 or later** with the Zeta engine, running in local mode. This recipe uses the current connector configuration style.
2. PostgreSQL 14 or later, running locally, and a database user that can create the target table and insert rows.
3. Install the `connector-file-local` and `connector-jdbc` plugins for the same SeaTunnel release. Add both entries to `${SEATUNNEL_HOME}/config/plugin_config` (preserve any other connector entries already needed by your environment):

~~~text
--seatunnel-connectors--
connector-file-local
connector-jdbc
--end--
~~~

Then install the plugins:

~~~bash
cd "${SEATUNNEL_HOME}"
sh bin/install-plugin.sh
ls connectors | grep -E 'connector-file-local|connector-jdbc'
~~~

4. Download a PostgreSQL JDBC driver compatible with your PostgreSQL server and Java runtime. For the Zeta engine, place the driver JAR in `${SEATUNNEL_HOME}/lib/` on the machine running SeaTunnel, then restart the SeaTunnel process if it was already running. SeaTunnel does not bundle every vendor JDBC driver.

## Prepare the synthetic CSV

Create the working directory and sample input file:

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

The stock-status rule is evaluated in this order:

| Condition | `stock_status` |
| --- | --- |
| `quantity = 0` | `OUT_OF_STOCK` |
| `quantity < reorder_level` | `LOW_STOCK` |
| Otherwise | `IN_STOCK` |

`inventory_value` is calculated as `quantity * unit_price` and cast to `DECIMAL(12, 2)`.

## Prepare PostgreSQL

Create the demo database once (skip this step when it already exists):

~~~bash
psql -U postgres -d postgres -c "CREATE DATABASE pharmacy_demo;"
~~~

Connect to `pharmacy_demo` and create the target table:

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

For example, save the DDL as `create_tables.sql` and run:

~~~bash
psql -U postgres -d pharmacy_demo -f create_tables.sql
~~~

## Complete SeaTunnel configuration

Save this configuration as `/tmp/seatunnel-pharmacy-demo/config/inventory-to-postgresql.conf`. Replace the sample username and password with credentials for your local PostgreSQL instance. Do not commit real credentials.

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

The `plugin_output` and `plugin_input` identifiers connect the source, transform, and sink. The source schema declares the SQL relation name as `pharmacy_inventory`; the SQL query uses that relation to derive the two output columns.

## Check and run the job

Run these commands from the demo working directory:

~~~bash
cd /tmp/seatunnel-pharmacy-demo
"${SEATUNNEL_HOME}/bin/seatunnel.sh" --check --config ./config/inventory-to-postgresql.conf -m local
"${SEATUNNEL_HOME}/bin/seatunnel.sh" --config ./config/inventory-to-postgresql.conf -m local
~~~

The first command validates the configuration. The second submits the batch job to the local Zeta engine. Use a clean target table for the first run.

## Verify the PostgreSQL output

Run this query against the `pharmacy_demo` database:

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

Expected rows:

| product_id | quantity | reorder_level | stock_status | inventory_value |
| --- | ---: | ---: | --- | ---: |
| MED-001 | 120 | 30 | IN_STOCK | 300.00 |
| MED-002 | 18 | 25 | LOW_STOCK | 157.50 |
| MED-003 | 0 | 10 | OUT_OF_STOCK | 0.00 |
| MED-004 | 55 | 20 | IN_STOCK | 352.00 |
| MED-005 | 7 | 15 | LOW_STOCK | 21.70 |

The expected values are also easy to check independently: for example, `120 * 2.50 = 300.00`, and a zero quantity produces `OUT_OF_STOCK` with an inventory value of `0.00`.

## Re-running the recipe

The sink uses `APPEND_DATA` and the target table has a primary key on `product_id`. Before rerunning the same fixture, clear only this demo table:

~~~sql
TRUNCATE TABLE public.inventory_summary;
~~~

Then run the job again. Do not use this reset step on a table containing data you need to keep.

## Common pitfalls

- Both connector plugins and the PostgreSQL JDBC driver must match the SeaTunnel distribution and Java runtime.
- For Zeta, the PostgreSQL JDBC driver belongs in `${SEATUNNEL_HOME}/lib/`, not in the source tree.
- The job reads the absolute CSV path shown in the configuration. Update that path if you store the fixture elsewhere.
- A second run without truncating the target table can fail on the `product_id` primary-key constraint.
- Keep `schema.table`, the source `plugin_output`, the SQL `plugin_input`, and the SQL `FROM` relation aligned when adapting the example.

## Related documentation

- [LocalFile source](../../connectors/source/LocalFile.md)
- [SQL transform](../../transforms/sql.md)
- [JDBC sink](../../connectors/sink/Jdbc.md)
- [Scenario recipe overview](./overview.md)
