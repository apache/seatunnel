import ChangeLog from '../changelog/connector-doris.md';

# Doris

> Doris sink connector

## Support Doris Version

- exactly-once & cdc supported  `Doris version is >= 1.1.x`
- Array data type supported  `Doris version is >= 1.2.x`
- Map data type will be support in `Doris version is 2.x`

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key Features

- [x] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table write](../../introduction/concepts/connector-v2-features.md)
- [x] [timer flush](../../introduction/concepts/connector-v2-features.md)

## Description

Used to send data to Doris. Both support streaming and batch mode.
The internal implementation of Doris sink connector is cached and imported by stream load in batches.

## Using Dependency

### For Spark/Flink Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/mysql/mysql-connector-java) has been placed in directory `${SEATUNNEL_HOME}/plugins/`.

### For SeaTunnel Zeta Engine

> 1. You need to ensure that the [jdbc driver jar package](https://mvnrepository.com/artifact/mysql/mysql-connector-java) has been placed in directory `${SEATUNNEL_HOME}/lib/`.

## Sink Options

|              Name              |  Type   | Required |           Default            |                                                                                                                                      Description                                                                                                                                       |
|--------------------------------|---------|----------|------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| fenodes                        | String  | Yes      | -                            | `Doris` cluster fenodes address, the format is `"fe_ip:fe_http_port, ..."`                                                                                                                                                                                                             |
| benodes                        | String  | No       | -                            | `Doris` BE http address list used when `direct_to_be=true`, the format is `"be_ip:be_http_port, ..."`                                                                                                                                                                                   |
| direct_to_be                   | bool    | No       | false                        | Whether to send stream load write requests directly to `benodes`. This is an opt-in mode and does not change the default FE path.                                                                                                                                                       |
| query-port                     | int     | No       | 9030                         | `Doris` Fenodes query_port                                                                                                                                                                                                                                                             |
| username                       | String  | Yes      | -                            | `Doris` user username                                                                                                                                                                                                                                                                  |
| password                       | String  | Yes      | -                            | `Doris` user password                                                                                                                                                                                                                                                                  |
| database                       | String  | No       | -                            | The database name of `Doris` table, use `${database_name}` to represent the upstream database name. When omitted, the upstream table's database name is used                                                                                                                              |
| table                          | String  | No       | -                            | The table name of `Doris` table,  use `${table_name}` to represent the upstream table name. When omitted, the upstream table's name is used                                                                                                                                             |
| table.identifier               | String  | No       | -                            | Deprecated table identifier. Please use `database` and `table` instead.                                                                                                                                                                                                                 |
| sink.label-prefix              | String  | Yes      | -                            | The label prefix used by stream load imports. In the 2pc scenario, global uniqueness is required to ensure the EOS semantics of SeaTunnel.                                                                                                                                             |
| sink.enable-2pc                | bool    | No       | false                        | Whether to enable two-phase commit (2pc), the default is false. For two-phase commit, please refer to [here](https://doris.apache.org/docs/data-operate/transaction?_highlight=two&_highlight=phase#stream-load-2pc).                                                              |
| sink.csv.async-batch           | bool    | No       | false                        | Prepare the next non-2PC CSV batch while uploading the preceding batch. |
| sink.visibility-timeout-ms     | long    | No       | 300000                       | Maximum time in milliseconds to wait for a 2PC load to reach the VISIBLE state on Doris FE after a successful stream-load commit. ABORTED and CANCELLED remain terminal failures. Must be greater than 0.                                                                            |
| sink.enable-delete             | bool    | No       | false                        | Whether to enable deletion. This option requires Doris table to enable batch delete function (0.15+ version is enabled by default), and only supports Unique model. you can get more detail at this [link](https://doris.apache.org/docs/dev/data-operate/delete/batch-delete-manual/) |
| sink.check-interval            | int     | No       | 10000                        | check exception with the interval while loading                                                                                                                                                                                                                      |
| sink.max-retries               | int     | No       | 3                            | the max retry times if writing records to database failed                                                                                                                                                                                                            |
| sink.buffer-size               | int     | No       | 256 * 1024                   | the buffer size to cache data for stream load.                                                                                                                                                                                                                       |
| sink.buffer-count              | int     | No       | 3                            | the buffer count to cache data for stream load.                                                                                                                                                                                                                      |
| doris.batch.size               | int     | No       | 1024                         | the batch size of the write to doris each http request, when the row reaches the size or checkpoint is executed, the data of cached will write to server.                                                                                                            |
| needs_unsupported_type_casting | boolean | No       | false                        | Whether to enable the unsupported type casting, such as Decimal64 to Double                                                                                                                                                                                          |
| case_sensitive                 | boolean | No       | true                         | Whether to preserve the original case of table and column names. When set to false, table and column names will be converted to lowercase.                                                                                                                            |
| sink.datetime-timezone         | string  | No       | JVM default                  | Session zone ID (a `java.time.ZoneId`-compatible ID such as `Asia/Shanghai` or `+08:00`) used to convert `TIMESTAMP_TZ` values to wall-clock strings for Doris `DATETIME` columns. When unset, the JVM default zone is used (legacy behavior). Set this to the Doris session zone to avoid JVM-default coupling. When the option is unset and the table has `TIMESTAMP_TZ` columns, the writer logs a warning that names the columns and the JVM zone in use. |
| schema_save_mode               | Enum    | no       | CREATE_SCHEMA_WHEN_NOT_EXIST | the schema save mode, please refer to `schema_save_mode` below                                                                                                                                                                                                       |
| data_save_mode                 | Enum    | no       | APPEND_DATA                  | the data save mode, please refer to `data_save_mode` below                                                                                                                                                                                                           |
| save_mode_create_template      | string  | no       | see below                    | see below                                                                                                                                                                                                                                                            |
| custom_sql                     | String  | no       | -                            | When data_save_mode selects CUSTOM_PROCESSING, you should fill in the CUSTOM_SQL parameter. This parameter usually fills in a SQL that can be executed. SQL will be executed before synchronization tasks.                                                           |
| default-database               | String  | no       | information_schema           | The database used by the Doris catalog when it opens the JDBC connection (`query-port`) for save mode operations such as creating tables.                                                                                                                             |
| multi_table_sink_replica       | int     | no       | 1                            | The number of sink writer replicas per table in a multi-table job. Must be at least 1.                                                                                                                                                                               |
| doris.config                   | map     | yes      | -                            | Stream Load data description parameters passed to Doris. The most common keys are `format` (`json` or `csv`), `read_json_by_line` (`true`/`false`), `column_separator`, `line_delimiter`, and `partitions`. See the Doris Stream Load documentation for the full key set.               |

## Redirect Behavior

By default, Doris sink sends Stream Load requests to the FE nodes configured by `fenodes`.

When `direct_to_be=true`, SeaTunnel uses `benodes` for the Stream Load data write path.

If `sink.enable-2pc=true` at the same time:

- pre-commit data write requests use `benodes`
- 2PC commit/abort control requests still use `fenodes`

This mixed path keeps the default FE control path while allowing the data path to bypass unstable FE redirect scenarios.

### Data Visibility Wait (2PC)

After a 2PC stream load is committed, Doris can report the transaction as COMMITTED before the loaded rows are actually queryable (VISIBLE). When `sink.enable-2pc=true`, the commit phase polls the FE `get_load_state` endpoint with the stream load label and waits until the load reaches the VISIBLE state before the checkpoint completes; `ABORTED` and `CANCELLED` are treated as terminal failures. Use `sink.visibility-timeout-ms` to bound this wait (default 300000 ms). The polling loop and the underlying control HTTP requests are both bounded, so an unresponsive FE cannot block checkpoint completion forever.

### schema_save_mode [Enum]

Before the synchronous task is turned on, different treatment schemes are selected for the existing surface structure of the target side.  
Option introduction：  
`RECREATE_SCHEMA` ：Will create when the table does not exist, delete and rebuild when the table is saved        
`CREATE_SCHEMA_WHEN_NOT_EXIST` ：Will Created when the table does not exist, skipped when the table is saved        
`ERROR_WHEN_SCHEMA_NOT_EXIST` ：Error will be reported when the table does not exist  
`IGNORE` ：Ignore the treatment of the table

### data_save_mode [Enum]

Before the synchronous task is turned on, different processing schemes are selected for data existing data on the target side.  
Option introduction：  
`DROP_DATA`： Preserve database structure and delete data. By default the complete target table is truncated. When `doris.config.partitions` contains a comma-separated list of formal Doris partition names, only those partitions are truncated and subsequent Stream Load writes are restricted to the same partitions. Every target in a multi-table job must contain the configured partition names. Doris rejects cleanup when a partition does not exist. Partition values and temporary partitions are not supported.
`APPEND_DATA`：Preserve database structure, preserve data  
`CUSTOM_PROCESSING`：User defined processing  
`ERROR_WHEN_DATA_EXISTS`：When there is data, an error is reported

### save_mode_create_template

We use templates to automatically create Doris tables,
which will create corresponding table creation statements based on the type of upstream data and schema type,
and the default template can be modified according to the situation.

Default template:

```sql
CREATE TABLE IF NOT EXISTS `${database}`.`${table}` (
${rowtype_primary_key},
${rowtype_fields}
) ENGINE=OLAP
 UNIQUE KEY (${rowtype_primary_key})
COMMENT '${comment}'
DISTRIBUTED BY HASH (${rowtype_primary_key})
 PROPERTIES (
"replication_allocation" = "tag.location.default: 1",
"in_memory" = "false",
"storage_format" = "V2",
"disable_auto_compaction" = "false"
)
```

If a custom field is filled in the template, such as adding an `id` field

```sql
CREATE TABLE IF NOT EXISTS `${database}`.`${table}`
(   
    id,
    ${rowtype_fields}
) ENGINE = OLAP UNIQUE KEY (${rowtype_primary_key})
    COMMENT '${comment}'
    DISTRIBUTED BY HASH (${rowtype_primary_key})
    PROPERTIES
(
    "replication_num" = "1"
);
```

The connector will automatically obtain the corresponding type from the upstream to complete the filling,
and remove the id field from `rowtype_fields`. This method can be used to customize the modification of field types and attributes.

You can use the following placeholders

- database: Used to get the database in the upstream schema
- table_name: Used to get the table name in the upstream schema
- rowtype_fields: Used to get all the fields in the upstream schema, we will automatically map to the field
  description of Doris
- rowtype_primary_key: Used to get the primary key in the upstream schema (maybe a list)
- rowtype_unique_key: Used to get the unique key in the upstream schema (maybe a list)
- rowtype_duplicate_key: Used to get the duplicate key in the upstream schema (only for doris source, maybe a list)
- comment: Used to get the table comment in the upstream schema

## Data Type Mapping

| Doris Data Type |           SeaTunnel Data Type           |
|-----------------|-----------------------------------------|
| BOOLEAN         | BOOLEAN                                 |
| TINYINT         | TINYINT                                 |
| SMALLINT        | SMALLINT<br/>TINYINT                    |
| INT             | INT<br/>SMALLINT<br/>TINYINT            |
| BIGINT          | BIGINT<br/>INT<br/>SMALLINT<br/>TINYINT |
| LARGEINT        | BIGINT<br/>INT<br/>SMALLINT<br/>TINYINT |
| FLOAT           | FLOAT                                   |
| DOUBLE          | DOUBLE<br/>FLOAT                        |
| DECIMAL         | DECIMAL<br/>DOUBLE<br/>FLOAT            |
| DATE            | DATE                                    |
| DATETIME        | TIMESTAMP                               |
| CHAR            | STRING                                  |
| VARCHAR         | STRING                                  |
| STRING          | STRING                                  |
| ARRAY           | ARRAY                                   |
| MAP             | MAP                                     |
| JSON            | STRING                                  |
| VARIANT         | STRING                                  |
| IPV4<br/>IPV6   | STRING                                  |
| HLL             | Not supported yet                       |
| BITMAP          | Not supported yet                       |
| QUANTILE_STATE  | Not supported yet                       |
| STRUCT          | Not supported yet                       |

#### Supported import data formats

The supported formats include CSV and JSON

When writing to Doris `VARIANT` columns from SeaTunnel `STRING` fields, the field value should be a
valid JSON document.

## Tuning Guide
For non-2PC CSV jobs, enable `sink.csv.async-batch` to overlap preparing a batch and sending the preceding batch. Each writer can retain two batch buffers of up to 16 MiB each. If a batch exceeds the buffer limit, it uses the existing streaming upload path. Switching paths can temporarily allocate up to 16 MiB more per writer to copy the buffered portion. Account for the memory budget across all writers before enabling the option.

Appropriately increasing the value of `sink.buffer-size` and `doris.batch.size` can increase the write performance.

In stream mode, if the `doris.batch.size` and `checkpoint.interval` are both configured with a large value, The last data to arrive may have a large delay(The delay time is the checkpoint interval).

This is because the total amount of data arriving at the end may not exceed the threshold specified by `doris.batch.size`. Therefore, commit can only be triggered by checkpoint before the volume of received data does not exceed this threshold. Therefore, you should select an appropriate `checkpoint.interval`.

Otherwise, if you enable the 2pc by the property `sink.enable-2pc=true`.The `sink.buffer-size` will have no effect. So only the checkpoint can trigger the commit.

### Timer flush on Zeta

This engine-level feature is supported only by Zeta. Spark and Flink do not inject `FlushSignal` records. On Zeta, configure `sink.flush.interval` in the `env` block to finish the current Stream Load before `doris.batch.size` is reached.

Timer flush is registered only when `sink.enable-2pc=false`. It is intentionally disabled when `sink.enable-2pc=true` because flushing and opening a new Stream Load between checkpoints would break the 2PC transaction boundary and exactly-once guarantee. The initial timer flush implementation therefore provides at-least-once delivery only.

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 300000
  sink.flush.interval = 5000
}

sink {
  Doris {
    fenodes = "doris-fe:8030"
    username = root
    password = ""
    database = "mydb"
    table = "mytable"
    sink.label-prefix = "timer-flush"
    sink.enable-2pc = false
    doris.batch.size = 10000
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

## Troubleshooting 307 Temporary Redirect

If the job fails with `HTTP/1.1 307 Temporary Redirect`, check the following items first:

1. Whether the SeaTunnel worker can reach the redirected Doris BE address
2. Whether Doris FE is under heavy load, timeout, or Full GC pressure
3. Whether a proxy, SLB, ingress, or gateway rewrites or blocks the redirect path

If your environment already has reachable Doris BE HTTP addresses, you can configure `benodes` and set `direct_to_be=true` to bypass FE redirect on the data write path.

## Task Example

### Simple

> The following example describes writing multiple data types to Doris, and users need to create corresponding tables downstream

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
  checkpoint.interval = 10000
}

source {
  FakeSource {
    row.num = 10
    map.size = 10
    array.size = 10
    bytes.length = 10
    string.length = 10
    schema = {
      fields {
        c_map = "map<string, array<int>>"
        c_array = "array<int>"
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_decimal = "decimal(16, 1)"
        c_null = "null"
        c_bytes = bytes
        c_date = date
        c_timestamp = timestamp
      }
    }
    }
}

sink {
  Doris {
    fenodes = "doris_cdc_e2e:8030"
    username = root
    password = ""
    database = "test"
    table = "e2e_table_sink"
    sink.label-prefix = "test-cdc"
    sink.enable-2pc = "true"
    sink.enable-delete = "true"
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

### Direct To BE

```hocon
sink {
  Doris {
    fenodes = "fe1:8030,fe2:8030"
    benodes = "be1:8040,be2:8040"
    direct_to_be = true
    username = root
    password = ""
    database = "test"
    table = "e2e_table_sink"
    sink.label-prefix = "test-direct-be"
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

### Direct To BE With 2PC

```hocon
sink {
  Doris {
    fenodes = "fe1:8030,fe2:8030"
    benodes = "be1:8040,be2:8040"
    direct_to_be = true
    username = root
    password = ""
    database = "test"
    table = "e2e_table_sink"
    sink.label-prefix = "test-direct-be-2pc"
    sink.enable-2pc = true
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

### CDC(Change Data Capture) Event

> This example defines a SeaTunnel synchronization task that automatically generates data through FakeSource and sends it to Doris Sink,FakeSource simulates CDC data with schema, score (int type),Doris needs to create a table sink named test.e2e_table_sink and a corresponding table for it.

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
  checkpoint.interval = 10000
}

source {
  FakeSource {
    schema = {
      fields {
        pk_id = bigint
        name = string
        score = int
        sex = boolean
        number = tinyint
        height = float
        sight = double
        create_time = date
        update_time = timestamp
      }
    }
    rows = [
      {
        kind = INSERT
        fields = [1, "A", 100, true, 1, 170.0, 4.3, "2020-02-02", "2020-02-02T02:02:02"]
      },
      {
        kind = INSERT
        fields = [2, "B", 100, true, 1, 170.0, 4.3, "2020-02-02", "2020-02-02T02:02:02"]
      },
      {
        kind = INSERT
        fields = [3, "C", 100, true, 1, 170.0, 4.3, "2020-02-02", "2020-02-02T02:02:02"]
      },
      {
        kind = UPDATE_BEFORE
        fields = [1, "A", 100, true, 1, 170.0, 4.3, "2020-02-02", "2020-02-02T02:02:02"]
      },
      {
        kind = UPDATE_AFTER
        fields = [1, "A_1", 100, true, 1, 170.0, 4.3, "2020-02-02", "2020-02-02T02:02:02"]
      },
      {
        kind = DELETE
        fields = [2, "B", 100, true, 1, 170.0, 4.3, "2020-02-02", "2020-02-02T02:02:02"]
      }
    ]
  }
}

sink {
  Doris {
    fenodes = "doris_cdc_e2e:8030"
    username = root
    password = ""
    database = "test"
    table = "e2e_table_sink"
    sink.label-prefix = "test-cdc"
    sink.enable-2pc = "true"
    sink.enable-delete = "true"
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}

```

### Use JSON format to import data

```hocon
sink {
    Doris {
        fenodes = "e2e_dorisdb:8030"
        username = root
        password = ""
        database = "test"
        table = "e2e_table_sink"
        sink.enable-2pc = "true"
        sink.label-prefix = "test_json"
        doris.config = {
            format="json"
            read_json_by_line="true"
        }
    }
}
```

### Use CSV format to import data

CSV uses a tab when the `column_separator` option is omitted. Set `column_separator` explicitly to use a different delimiter.

```hocon
sink {
    Doris {
        fenodes = "e2e_dorisdb:8030"
        username = root
        password = ""
        database = "test"
        table = "e2e_table_sink"
        sink.enable-2pc = "true"
        sink.label-prefix = "test_csv"
        doris.config = {
          format = "csv"
          column_separator = ","
        }
    }
}
```

### Case-Sensitive Configuration

```hocon
sink {
    Doris {
        fenodes = "e2e_dorisdb:8030"
        username = root
        password = ""
        database = "Test_DB"  # Original case will be preserved
        table = "Test_Table"  # Original case will be preserved
        case_sensitive = true # Default value, preserves original case
        sink.enable-2pc = "true"
        sink.label-prefix = "test_case_sensitive"
        doris.config = {
          format = "json"
          read_json_by_line = "true"
        }
    }
}
```

### Custom SQL Pre-processing

When `data_save_mode = "CUSTOM_PROCESSING"`, the SQL set in `custom_sql` is executed on the target
Doris cluster before the synchronization task reads data. This lets you prepare, clean, or seed the
target table out-of-band of the connector's normal write path. The connector still writes through
Stream Load afterwards.

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 100
    schema = {
      fields {
        F_ID = bigint
        F_INT = int
        F_BIGINT = bigint
      }
    }
  }
}

sink {
  Doris {
    fenodes = "doris_e2e:8030"
    username = root
    password = ""
    database = "e2e_sink"
    table = "doris_e2e_unique_table"
    data_save_mode = "CUSTOM_PROCESSING"
    custom_sql = "INSERT INTO e2e_sink.doris_e2e_unique_table (F_ID, F_INT, F_BIGINT) VALUES (1, 123, 1234567890123);"
    sink.enable-2pc = true
    sink.label-prefix = "test_custom_sql"
    save_mode_create_template = """CREATE TABLE IF NOT EXISTS `${database}`.`${table}` (${rowtype_fields}) ENGINE=OLAP UNIQUE KEY (`F_ID`) DISTRIBUTED BY HASH (`F_ID`) PROPERTIES ("replication_allocation" = "tag.location.default: 1")"""
    doris.config = {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

### CDC With Schema Change

This example shows MySQL-CDC streaming into Doris with `schema-changes.enabled = true` so that
column additions, type widening, and other DDL changes from the upstream MySQL source are applied
to the target Doris table.

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 2000
}

source {
  MySQL-CDC {
    server-id = 5652-5657
    username = "st_user_source"
    password = "mysqlpw"
    table-names = ["shop.products"]
    url = "jdbc:mysql://mysql_cdc_e2e:3306/shop"

    schema-changes.enabled = true
  }
}

sink {
  Doris {
    fenodes = "doris_cdc_e2e:8030"
    username = "root"
    password = ""
    database = "shop"
    table = "products"
    sink.label-prefix = "test-cdc"
    sink.enable-2pc = true
    sink.enable-delete = true
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

### Multiple table

#### example1

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  Mysql-CDC {
    url = "jdbc:mysql://127.0.0.1:3306/seatunnel"
    username = "root"
    password = "******"
    
    table-names = ["seatunnel.role","seatunnel.user","galileo.Bucket"]
  }
}

transform {
}

sink {
  Doris {
    fenodes = "doris_cdc_e2e:8030"
    username = root
    password = ""
    database = "${database_name}_test"
    table = "${table_name}_test"
    sink.label-prefix = "test-cdc"
    sink.enable-2pc = "true"
    sink.enable-delete = "true"
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

#### example2

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Jdbc {
    driver = oracle.jdbc.driver.OracleDriver
    url = "jdbc:oracle:thin:@localhost:1521/XE"
    user = testUser
    password = testPassword

    table_list = [
      {
        table_path = "TESTSCHEMA.TABLE_1"
      },
      {
        table_path = "TESTSCHEMA.TABLE_2"
      }
    ]
  }
}

transform {
}

sink {
  Doris {
    fenodes = "doris_cdc_e2e:8030"
    username = root
    password = ""
    database = "${schema_name}_test"
    table = "${table_name}_test"
    sink.label-prefix = "test-cdc"
    sink.enable-2pc = "true"
    sink.enable-delete = "true"
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

## FAQ

### Does Doris Sink support automatic table creation?

Yes. Use the `schema_save_mode` and `save_mode_create_template` sections above as the canonical
reference for the exact behavior, defaults, and DDL customization path.

### How does exactly-once work with Doris Sink?

Doris Sink uses Stream Load with two-phase commit (2PC) for exactly-once semantics:

```hocon
sink {
  Doris {
    fenodes = "doris-fe:8030"
    username = root
    password = ""
    database = "mydb"
    table = "mytable"
    sink.enable-2pc = "true"
    sink.label-prefix = "unique-job-label"
    doris.config {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

The `sink.label-prefix` must be unique per job to avoid label conflicts when retrying or restarting. Sub-writers of one job are disambiguated automatically by the connector.

With `sink.enable-2pc = true`, each checkpoint also stores the commit information of its pre-committed transactions. When the Zeta engine restores a job from a checkpoint, automatically or with `-r`, it commits the transactions of that checkpoint again, so a commit that failed or never ran is not lost. A transaction that Doris reports as already committed or visible counts as committed. An aborted or cancelled transaction fails the restore. A transaction that Doris reports as not found also fails the restore: Doris removes a finished transaction together with its label once they expire, so it can no longer tell whether the transaction was committed or aborted. To go on after that, check the rows in Doris and start the job without the checkpoint.

### Why do I get a "Label already exists" error?

Doris uses Stream Load labels to detect and reject duplicate submissions. The connector appends a stable per-source-table discriminator to every sub-writer's label, and non-2PC labels also include a timestamp and a process-wide sequence. This keeps the sub-writers of a multi-table job distinct and lets a restarted writer abort its own pre-committed transactions. Doris's default label limit is 128 characters; the connector budgets generated ASCII labels against this default. The connector keeps existing ASCII prefixes unchanged when they fit the suffix budget (107 characters in 2PC mode, 92 in non-2PC mode). Longer ASCII prefixes keep a readable beginning followed by a SHA-256 digest of the complete writer prefix, including its table and source identity. This bounds the generated label without truncating its checkpoint or uniqueness suffix. Invalid-character and server-specific Unicode label handling is unchanged. Recovery preserves the exact prefix from older state and also cleans the new active prefix when they differ, so repeated recovery before the first upgraded checkpoint does not leave its pre-committed transaction behind. For normalized labels, use the actual generated prefix from the stream-load logs when identifying loads. If a conflict still occurs, abort uncommitted transactions in Doris before restarting: `CANCEL LOAD WHERE LABEL LIKE 'your-prefix%'`.

### Does Doris Sink support DELETE propagation from CDC sources?

Yes. Set `sink.enable-delete = "true"` to propagate DELETE operations from CDC sources (e.g., MySQL CDC) to Doris. This requires the target table to use the Unique Key model in Doris.

### Are Doris column names case-sensitive?

See the case-sensitivity example above for the exact behavior. By default (`case_sensitive = true`)
the connector preserves the original case of `database` and `table`. Set `case_sensitive = false`
to fold the table and column names to lowercase before they reach Doris (the `database` name
keeps its original case). If upstream field names still do not
match the Doris schema, normalize them at the source stage (e.g. with a `Rename` transform) or
align the target schema explicitly rather than relying on undocumented options.

### What data format does Doris Stream Load use?

Doris Sink requires an explicit Stream Load `format` in `doris.config` (`json` or `csv`);
there is no default and the job fails to start without it:

```hocon
doris.config {
  format = "json"
  read_json_by_line = "true"
}
```

CSV format is also supported but requires careful delimiter configuration.

## Changelog

<ChangeLog />
