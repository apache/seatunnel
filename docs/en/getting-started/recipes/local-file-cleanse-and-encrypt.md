---
title: Local CSV Cleanse, Validate, and Encrypt
---

# Local CSV Cleanse, Validate, and Encrypt

Use this recipe to standardize daily partner or upstream order CSV drops before downstream lake or warehouse ingestion, using a self-contained local batch pipeline with no external databases or clusters. It reads customer orders from a local CSV file, validates every row with `DataValidator`, splits valid records from quarantined error records with `TableFilter`, normalizes fields with `Sql`, encrypts the `email` column with `FieldEncrypt` (`AES_GCM`), and writes date-partitioned JSON files alongside a separate JSON quarantine directory using `LocalFile` sinks.

## Prerequisites

1. Finish [Run your first job](../locally/run-your-first-job.md) using **Apache SeaTunnel 3.1.0 or later** (validated end-to-end against the official Apache SeaTunnel `3.1.0` binary distribution; earlier 2.3.x releases do not include `AES_GCM` support in `FieldEncrypt`). This recipe uses SeaTunnel Zeta in local mode on Linux or macOS. Set `SEATUNNEL_HOME` to your extracted SeaTunnel distribution directory; a source checkout is not required.
2. Install `connector-file-local` for the same SeaTunnel version as the distribution. Follow [Deployment](../locally/deployment.md) and include the following entry in `config/plugin_config` while preserving any other connectors your environment needs:

```plugin_config
--seatunnel-connectors--
connector-file-local
--end--
```

3. Install the connector and confirm the jar is present (the built-in transforms `DataValidator`, `TableFilter`, `Sql`, and `FieldEncrypt` are included in the distribution):

```bash
cd "${SEATUNNEL_HOME}"
sh bin/install-plugin.sh
ls connectors | grep 'connector-file-local'
```

4. Prepare an unused local working directory (for example `/tmp/seatunnel-csv-recipe`) that the SeaTunnel process can read and write.

## Prepare source data

Create an isolated input directory and write the sample CSV file:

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

The six rows span two dates and include two intentional quality violations:

- Row `1001` has leading/trailing spaces in `customer_name` and lowercase `status` to demonstrate SQL normalization.
- Row `1005` has a negative `amount` (`-15.00`), violating the `RANGE` rule.
- Row `1006` has a malformed `email` (`not-an-email`), violating the built-in `EMAIL` UDF rule.

## Complete configuration

Save the following as `config/local-file-cleanse-and-encrypt.conf` under your SeaTunnel distribution.

:::caution Replace the demo encryption key

`base64:AAAAAAAAAAAAAAAAAAAAAA==` is a zero-filled 16-byte placeholder key for local demonstration only. Generate a dedicated random 16-, 24-, or 32-byte Base64-encoded AES key for any real environment and avoid committing secret keys to version control.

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

Why the pipeline uses two `TableFilter` stages: `DataValidator` with `ROUTE_TO_TABLE` emits two tables with different schemas (`orders` and `invalid_orders`). Splitting them lets the valid branch run `Sql`, `FieldEncrypt`, and `partition_by = ["order_date"]`, while the quarantine branch writes the fixed five-column error schema directly to its own directory without failing on missing columns.

:::caution Quarantined records contain plaintext PII

Because `DataValidator` runs **before** `FieldEncrypt`, any row routed to `quarantine_orders` preserves the original unencrypted fields inside `original_data`. For example, order `1005` fails the `amount` rule while its valid email address (`eve@example.com`) is written in plaintext to `quarantine_orders`. When processing real user data, restrict access to the quarantine directory, encrypt it at rest, or apply encryption/masking before routing invalid rows.

:::

## Run the job

Validate the configuration first, then run the batch job in Zeta local mode:

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --check --config ./config/local-file-cleanse-and-encrypt.conf -m local
./bin/seatunnel.sh --config ./config/local-file-cleanse-and-encrypt.conf -m local
```

Wait for the job summary to report `Total Read Count : 6`, `Total Write Count : 6` (`4` valid records written to `valid_orders` across two date partitions and `2` quarantined records written to `quarantine_orders`), and `Total Failed Count : 0`.

:::caution Repeated runs append data

Both sinks use `APPEND_DATA`: rerunning the job against the same output paths writes additional files with duplicate records. Use fresh output directories when running another validation pass.

:::

## Validation result

### Check the output directory layout

```bash
find /tmp/seatunnel-csv-recipe/output -type f | sort
```

The expected layout is:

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

Exact filenames depend on the transaction ID and subtask index.

### Check valid encrypted records

Inspect the JSON lines under `valid_orders`:

```bash
cat /tmp/seatunnel-csv-recipe/output/valid_orders/order_date=2026-08-23/*.json
cat /tmp/seatunnel-csv-recipe/output/valid_orders/order_date=2026-08-24/*.json
```

For a single run on the sample CSV, expect four records split evenly across the two partitions:

| Partition | `order_id` | `customer_name` | `email` | `amount` | `order_status` |
| --- | --- | --- | --- | --- | --- |
| `order_date=2026-08-23` | `1001` | `Alice Chen` | Base64 AES-GCM ciphertext | `99.50` | `COMPLETED` |
| `order_date=2026-08-23` | `1002` | `Bob Li` | Base64 AES-GCM ciphertext | `199.00` | `PENDING` |
| `order_date=2026-08-24` | `1003` | `Carol Wang` | Base64 AES-GCM ciphertext | `49.90` | `COMPLETED` |
| `order_date=2026-08-24` | `1004` | `David Wu` | Base64 AES-GCM ciphertext | `350.00` | `PAID` |

- `is_partition_field_write_in_file` defaults to `false`, so `order_date` is represented by the partition directory name rather than repeated inside each JSON object. Set `is_partition_field_write_in_file = true` if downstream readers also need `order_date` inside the JSON lines.
- `FieldEncrypt` with `AES_GCM` generates a fresh random 12-byte IV per value, so the Base64 ciphertext differs across runs. To verify decryption, read the JSON output back through a `FieldEncrypt` transform configured with `mode = "decrypt"`, `algorithm = "AES_GCM"`, and the same `key`.

### Check quarantined invalid records

Inspect the JSON lines under `quarantine_orders`:

```bash
cat /tmp/seatunnel-csv-recipe/output/quarantine_orders/*.json
```

Expect two error records with `source_table_path = "orders"`, the full input row serialized in `original_data` (unencrypted, so order `1005` retains `"email":"eve@example.com"` in plaintext), and the failed rule details in `validation_errors`:

- Order `1005`: `[{"error_message":"amount must be non-negative","field_name":"amount"}]`
- Order `1006`: `[{"error_message":"invalid email format","field_name":"email"}]`

## Common pitfalls

- Changing `schema.table` or `row_error_handle_way.error_table` without updating the two `TableFilter` `table_pattern` regexes (`^orders$` and `^invalid_orders$`) causes records to be filtered out before reaching the sinks.
- Routing both `orders` and `invalid_orders` into the same partitioned `LocalFile` sink fails because `invalid_orders` uses the fixed error schema and does not contain `order_date`.
- Omitting `csv_use_header_line = true` treats the CSV header row as data and fails parsing `order_id` as `bigint`.
- Running `LocalFile` sink on Windows requires `HADOOP_HOME` (or `hadoop.home.dir`) configured with `winutils.exe` because the file sink creates directories through Hadoop's `RawLocalFileSystem`.

## Related docs

- [LocalFile source](../../connectors/source/LocalFile.md)
- [DataValidator transform](../../transforms/data-validator.md)
- [TableFilter transform](../../transforms/table-filter.md)
- [SQL transform](../../transforms/sql.md)
- [FieldEncrypt transform](../../transforms/encrypt.md)
- [LocalFile sink](../../connectors/sink/LocalFile.md)
