import ChangeLog from '../changelog/connector-starrocks.md';

# StarRocks

> StarRocks 数据接收器

## 引擎支持

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 主要特性

- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)（Zeta 流式作业开启 `sink.enable-2pc = true`）
- [x] [CDC](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [x] [定时刷新](../../introduction/concepts/connector-v2-features.md)

## 描述

该接收器用于将数据写入到StarRocks中。支持批和流两种模式。
StarRocks数据接收器内部实现采用了缓存，通过stream load将数据批导入。

## 依赖

### 对于 Spark/Flink

> 1. 你需要下载 [jdbc driver jar package](https://mvnrepository.com/artifact/mysql/mysql-connector-java) 并添加到目录 `${SEATUNNEL_HOME}/plugins/`.

### 对于 SeaTunnel Zeta

> 1. 你需要下载 [jdbc driver jar package](https://mvnrepository.com/artifact/mysql/mysql-connector-java) 并添加到目录 `${SEATUNNEL_HOME}/lib/`.

## 接收器选项

|             名称              |   类型    | 是否必须 |             默认值              | 说明                                                                                                                  |
|-----------------------------|---------|------|------------------------------|---------------------------------------------------------------------------------------------------------------------|
| nodeUrls                    | list    | 是    | -                            | `StarRocks` 集群地址，格式为 `["fe_ip:fe_http_port", ...]`                                                                 |
| base-url                    | string  | 是    | -                            | JDBC URL 样式的连接信息。如：`jdbc:mysql://localhost:9030/`、`jdbc:mysql://localhost:9030` 或 `jdbc:mysql://localhost:9030/db` |
| username                    | string  | 是    | -                            | 目标 `StarRocks` 用户名                                                                                                  |
| password                    | string  | 是    | -                            | 目标 `StarRocks` 密码                                                                                                   |
| database                    | string  | 是    | -                            | 目标 StarRocks 表所在的数据库名称                                                                                             |
| table                       | string  | 否    | -                            | 目标 StarRocks 表名。如果没有设置，则表名与上游表名相同                                                                                 |
| labelPrefix                 | string  | 否    | -                            | StarRocks Stream Load 作业标签前缀                                                                                        |
| batch_max_rows              | int     | 否    | 1024                         | 批量写入时，当缓存行数达到 `batch_max_rows`、字节数达到 `batch_max_bytes`，或时间达到 `checkpoint.interval` 时，数据会刷新到 StarRocks        |
| batch_max_bytes             | long    | 否    | 5 * 1024 * 1024              | 批量写入时，当缓存行数达到 `batch_max_rows`、字节数达到 `batch_max_bytes`，或时间达到 `checkpoint.interval` 时，数据会刷新到 StarRocks        |
| sink.enable-2pc             | boolean | 否    | false                        | 在 Zeta 流式作业中启用 StarRocks Stream Load 两阶段提交。                                                                         |
| max_retries                 | int     | 否    | -                            | 未启用两阶段提交时，刷新失败后的重试次数。                                                                                               |
| retry_backoff_multiplier_ms | int     | 否    | -                            | 用作生成下一次退避延迟的乘数                                                                                                      |
| max_retry_backoff_ms        | int     | 否    | -                            | 向 StarRocks 发送重试请求前的等待时长                                                                                            |
| enable_upsert_delete        | boolean | 否    | false                        | 是否开启 upsert/delete 事件同步，仅支持主键模型表                                                                                   |
| save_mode_create_template   | string  | 否    | 参见表下方的说明                     | 自动建表模板，详见表下方说明                                                                                                      |
| starrocks.config            | map     | 否    | -                            | Stream Load `data_desc` 参数                                                                                           |
| http_socket_timeout_ms      | int     | 否    | 180000                       | HTTP socket 超时时间，默认为 3 分钟                                                                                           |
| label_state_timeout_ms      | long    | 否    | 180000                       | 当 Stream Load 返回非终态结果（`Publish Timeout`、`Label Already Exists`、复用 label 的失败）时，接收器轮询 `get_load_state` 以确认事务状态的总时长，超时后刷新失败并由作业从 checkpoint 重放。默认 3 分钟，应小于作业的 checkpoint 超时时间。取值必须大于 0：非正值会在作业启动时被 sink 的选项校验拒绝。 |
| schema_save_mode            | Enum    | 否    | CREATE_SCHEMA_WHEN_NOT_EXIST | 同步任务启动前，针对目标端已存在的表结构选择不同处理方式                                                                                       |
| data_save_mode              | Enum    | 否    | APPEND_DATA                  | 同步任务启动前，针对目标端已存在的数据选择不同处理方式                                                                                         |
| table_options               | Map     | 否    | -                            | SaveMode 自动建表时合并进 CREATE TABLE PROPERTIES 的 Sink 专属表属性，详见表下方说明                                                      |
| custom_sql                  | String  | 否    | -                            | 当 `data_save_mode` 设置为 `CUSTOM_PROCESSING` 时必须配置。该 SQL 会在同步任务启动前执行                                                |
| multi_table_sink_replica    | int     | 否    | 1                            | 多表写入作业中每张表使用的写入器副本数，最小为 1                                                                                           |

### save_mode_create_template

StarRocks数据接收器使用模板，在需求需要的时候也可以修改模板，并结合上游数据类型和结构生成表的创建语句来自动创建StarRocks表。无论是单表还是多表作业，只要 schema save mode 需要创建目标表，就会使用该模板。

默认模板如下：

```sql
CREATE TABLE IF NOT EXISTS `${database}`.`${table}` (
${rowtype_primary_key},
${rowtype_fields}
) ENGINE=OLAP
PRIMARY KEY (${rowtype_primary_key})
COMMENT '${comment}'
DISTRIBUTED BY HASH (${rowtype_primary_key})PROPERTIES (
"replication_num" = "1"
)
```

在模板中添加自定义字段，比如说加上`id`字段的修改模板如下：

```sql
CREATE TABLE IF NOT EXISTS `${database}`.`${table}`
(   
    id,
    ${rowtype_fields}
) ENGINE = OLAP 
    COMMENT '${comment}'
    DISTRIBUTED BY HASH (${rowtype_primary_key})
    PROPERTIES
(
    "replication_num" = "1"
);
```

StarRocks数据接收器根据上游数据自动获取相应的信息来填充模板，并且会移除`rowtype_fields`中的id字段信息。使用此方法可用来为自定义字段修改类型及相关属性。

可以使用的占位符有：

- database: 上游数据模式的库名称
- table_name: 上游数据模式的表名称
- rowtype_fields: 上游数据模式的所有字段信息，连接器会将字段信息自动映射到StarRocks对应的类型
- rowtype_primary_key: 上游数据模式的主键信息，结果可能是列表
- rowtype_unique_key: 上游数据模式的唯一键信息，结果可能是列表
- comment: 上游数据模式的注释信息

### table [string]

选项参数 `database` 和 `table` 共同确定接收上游数据的目标 StarRocks 表。

如果未设置 `table`，则使用上游表名。

table选项参数可以填入一任意表名，这个名字最终会被用作目标表的表名，并且支持变量（`${table_name}`，`${schema_name}`）。
替换规则如下：`${schema_name}` 将替换传递给目标端的 SCHEMA 名称，`${table_name}` 将替换传递给目标端的表名。

例如：
1. test_${schema_name}_${table_name}_test
2. sink_sinktable
3. ss_${table_name}

### schema_save_mode [Enum]

在同步任务打开之前，针对目标端已存在的表结构选择不同的处理方法。可选值有：  
`RECREATE_SCHEMA` ：不存在的表会直接创建，已存在的表会删除并根据参数重新创建  
`CREATE_SCHEMA_WHEN_NOT_EXIST` ：忽略已存在的表，不存在的表会直接创建  
`ERROR_WHEN_SCHEMA_NOT_EXIST` ：当有不存在的表时会直接报错  
`IGNORE` ：忽略对表的处理

### data_save_mode [Enum]

在同步任务打开之前，针对目标端已存在的数据选择不同的处理方法。可选值有：
`DROP_DATA`： 保存数据库结构，但是会删除表中存量数据
`APPEND_DATA`：保存数据库结构和相关的表存量数据
`CUSTOM_PROCESSING`：自定义处理
`ERROR_WHEN_DATA_EXISTS`：当对应表存在数据时直接报错

### custom_sql [String]

当data_save_mode设置为CUSTOM_PROCESSING时，必须同时设置CUSTOM_SQL参数。CUSTOM_SQL的值为可执行的SQL语句，在同步任务开启前SQL将会被执行。

### table_options [Map]

Sink 在 SaveMode 自动建表（DDL）时附加的表级属性。仅在 `schema_save_mode` 触发建表时生效，例如 `CREATE_SCHEMA_WHEN_NOT_EXIST`、`RECREATE_SCHEMA`；**不影响** Stream Load 写入，也**不会**对已存在表执行 `ALTER TABLE`。

在默认 `save_mode_create_template`（未配置或与内置默认值相同）下，`table_options` 会合并进模板 `PROPERTIES` 子句；**同名 key 以 `table_options` 为准**。属性名请参考 [StarRocks CREATE TABLE 文档](https://docs.starrocks.io/docs/sql-reference/sql-statements/table_bucket_part_index/CREATE_TABLE/#properties)；SeaTunnel 不做白名单，非法属性由 StarRocks 执行 DDL 时报错。

若配置了**与内置默认值不同**的 `save_mode_create_template`，则不能与 `table_options` 同时使用（任务提交时校验失败）；此时请将属性直接写入模板。

非法组合会在 `StarRocksSinkFactory` 的 option 规则阶段提前校验（`--check` 与作业提交），而非仅在 StarRocks 执行 CREATE TABLE 时失败。

示例：

```hocon
sink {
  StarRocks {
    base-url = "jdbc:mysql://127.0.0.1:9030"
    nodeUrls = ["127.0.0.1:8030"]
    username = "root"
    password = "secret"
    database = "test"
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    table_options = {
      replication_num = "3"
      storage_format = "V2"
    }
  }
}
```

### Zeta 流式作业的精确一次写入

默认使用普通 Stream Load，提供至少一次语义。要实现精确一次写入，作业需要支持重放的数据源、可恢复的 checkpoint，以及 StarRocks 2.4 及以上版本提供的 [Stream Load 事务接口](https://docs.starrocks.io/zh/docs/loading/Stream_Load_transaction_interface/)。在 `StarRocks` 接收器配置块中加入以下配置。示例使用 JSON，也可将格式改为 `CSV`。

```hocon
sink.enable-2pc = true
starrocks.config.format = "JSON"
```

每个有数据的写入器在一个 checkpoint 周期内使用一个事务。批量刷新和定时刷新只向该事务追加数据。写入器在 checkpoint 时预提交，聚合提交器在 checkpoint 完成后提交，StarRocks 发布事务后数据才可见。原子性仅限单个写入器写入的单张表。

- 事务内的 `load` 请求失败时，Writer 会报错。为避免重复追加，接收器不按 `max_retries` 重发该批数据。作业重启后从上一个已完成的 checkpoint 重放。
- 恢复时，聚合提交器使用原 label 重新提交事务。已提交或已可见的事务视为成功。事务已回滚或结果无法确认时，恢复失败。
- 根据每个写入器的累计写入量和耗时调整 checkpoint 间隔，避免超出 StarRocks 事务大小和超时限制。预提交事务和 label 的保留时间需覆盖 checkpoint 完成和故障恢复所需的时间。
- 变更表结构前需先完成一次 checkpoint。写入器有缓冲数据或尚未预提交的事务时会拒绝执行 DDL。

### 非终态 Stream Load 结果

以下重试策略适用于 `sink.enable-2pc = false`。

当 Stream Load 返回 `Publish Timeout`、`Label Already Exists`、复用 label 的失败或无法识别的状态时，事务结果尚未确认：发布超时的导入之后仍可能被中止（例如前端重启后）。接收器不会立即释放该批数据，而是持续查询该批次 label 的 `get_load_state`，直到状态变为终态：

- `VISIBLE`/`COMMITTED`：事务已确认，释放该批数据。
- `ABORTED`：该批数据未持久化，使用新 label 重新发送。
- 其他状态（`PREPARE`、`UNKNOWN`、响应不可读）：持续轮询直到超过 `label_state_timeout_ms`，随后刷新失败，作业从上一个 checkpoint 重放该批数据。

该轮询在 checkpoint 路径上同步执行，且 sink 的重试循环最多会重复 `max_retries + 1` 次，最坏阻塞时间约为 `(max_retries + 1) * label_state_timeout_ms`。请将 `label_state_timeout_ms` 配置为小于作业的 checkpoint 超时时间，使未决事务尽早以 checkpoint 失败的形式暴露，而不是长时间阻塞 barrier。

由于失败的刷新会从 checkpoint 重放，同一窗口内先前已可见的批次可能被再次提交。Sink 保持至少一次语义：DUPLICATE KEY 表在重放后可能出现重复行，Primary Key 表可以吸收这些重复。

### Zeta 定时刷新

该引擎级能力仅由 Zeta 支持。可以在 `env` 块中配置 `sink.flush.interval`，使尚未达到 `batch_max_rows` 和 `batch_max_bytes` 的缓冲数据也能定时通过 StarRocks Stream Load 写出。Spark 和 Flink 不会触发该定时刷新。

:::tip

启用两阶段提交后，定时刷新只向当前事务追加数据，数据暂不可见。默认模式下，每次刷新使用普通 Stream Load，作业重启后可能重复提交数据。

:::

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 300000
  sink.flush.interval = 5000
}

sink {
  StarRocks {
    nodeUrls = ["starrocks-fe:8030"]
    base-url = "jdbc:mysql://starrocks-fe:9030/mydb"
    username = "root"
    password = "secret"
    database = "mydb"
    table = "mytable"
    batch_max_rows = 10000
    batch_max_bytes = 104857600
  }
}
```

## 数据类型映射

| StarRocks数据类型 | SeaTunnel数据类型 |
|---------------|---------------|
| BOOLEAN       | BOOLEAN       |
| TINYINT       | TINYINT       |
| SMALLINT      | SMALLINT      |
| INT           | INT           |
| BIGINT        | BIGINT        |
| FLOAT         | FLOAT         |
| DOUBLE        | DOUBLE        |
| DECIMAL       | DECIMAL       |
| DATE          | DATE          |
| TIME          | STRING        |
| DATETIME      | TIMESTAMP     |
| STRING        | STRING        |
| ARRAY         | ARRAY         |
| MAP           | MAP           |
| BYTES         | STRING        |

#### 支持导入的数据格式

StarRocks数据接收器支持的格式有CSV和JSON格式。默认导入格式为 JSON，由 `starrocks.config.format` 选项（`CSV` 或 `JSON`）控制；选择 CSV 时，需设置 `starrocks.config.column_separator`（以及 Stream Load 的行分隔符属性）以匹配数据布局。

## 任务示例

### 简单示例

> 接下来给出一个示例，该示例包含多种数据类型的数据写入，且用户需要为目标端下游创建相应表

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
  StarRocks {
    nodeUrls = ["e2e_starRocksdb:8030"]
    base-url = "jdbc:mysql://e2e_starRocksdb:9030/"
    username = "root"
    password = "secret"
    database = "test"
    table = "e2e_table_sink"
    batch_max_rows = 10
    starrocks.config = {
      format = "JSON"
      strip_outer_array = true
    }
  }
}
```

### 支持写入cdc变更事件（INSERT/UPDATE/DELETE）示例

```hocon
sink {
  StarRocks {
    nodeUrls = ["e2e_starRocksdb:8030"]
    base-url = "jdbc:mysql://e2e_starRocksdb:9030/"
    username = "root"
    password = "secret"
    database = "test"
    table = "e2e_table_sink"
    // 支持upsert/delete事件的同步（需要将选项参数enable_upsert_delete设置为true），仅支持表引擎为主键模型
    enable_upsert_delete = true
  }
}
```

### JSON格式数据导入示例

```
sink {
  StarRocks {
    nodeUrls = ["e2e_starRocksdb:8030"]
    base-url = "jdbc:mysql://e2e_starRocksdb:9030/"
    username = "root"
    password = "secret"
    database = "test"
    table = "e2e_table_sink"
    batch_max_rows = 10
    starrocks.config = {
      format = "JSON"
      strip_outer_array = true
    }
  }
}

```

### CSV格式数据导入示例

```
sink {
  StarRocks {
    nodeUrls = ["e2e_starRocksdb:8030"]
    base-url = "jdbc:mysql://e2e_starRocksdb:9030/"
    username = "root"
    password = "secret"
    database = "test"
    table = "e2e_table_sink"
    batch_max_rows = 10
    starrocks.config = {
      format = "CSV"
      column_separator = "\\x01"
      row_delimiter = "\\x02"
    }
  }
}
```

### 使用save_mode的示例

```
sink {
  StarRocks {
    nodeUrls = ["e2e_starRocksdb:8030"]
    base-url = "jdbc:mysql://e2e_starRocksdb:9030/"
    username = "root"
    password = "secret"
    database = "test"
    table = "test_${schema_name}_${table_name}"
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode="APPEND_DATA"
    batch_max_rows = 10
    starrocks.config = {
      format = "CSV"
      column_separator = "\\x01"
      row_delimiter = "\\x02"
    }
  }
}
```

### CDC 与 Schema 变更

下面的示例演示 MySQL-CDC 以 `schema-changes.enabled = true` 的方式写入 StarRocks，这样上游 MySQL 的 DDL 变更
（新增列、类型加宽等）会同步应用到目标 StarRocks 主键表上。

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 2000
}

source {
  MySQL-CDC {
    username = "st_user_source"
    password = "mysqlpw"
    table-names = ["shop.products", "shop.orders", "shop.customers"]
    url = "jdbc:mysql://mysql_cdc_e2e:3306/shop"

    schema-changes.enabled = true
  }
}

sink {
  StarRocks {
    nodeUrls = ["starrocks_cdc_e2e:8040"]
    base-url = "jdbc:mysql://starrocks_cdc_e2e:9030/shop"
    username = "root"
    password = ""
    database = "shop"
    table = "${table_name}"
    max_retries = 3
    enable_upsert_delete = true
    schema_save_mode = "RECREATE_SCHEMA"
    data_save_mode = "DROP_DATA"
    save_mode_create_template = """
    CREATE TABLE IF NOT EXISTS shop.`${table_name}` (
        ${rowtype_primary_key},
        ${rowtype_fields}
    ) ENGINE=OLAP
    PRIMARY KEY (${rowtype_primary_key})
    DISTRIBUTED BY HASH (${rowtype_primary_key})
    PROPERTIES (
        "replication_num" = "1",
        "in_memory" = "false",
        "enable_persistent_index" = "true",
        "replicated_storage" = "true",
        "compression" = "LZ4"
    )
    """
  }
}
```

### MySQL-CDC 与定时刷新

下面的示例在流式作业中配置了 `sink.flush.interval`，使 StarRocks Sink 每隔 500 ms 刷新一次缓冲区，
不再受 `batch_max_rows` 和 `batch_max_bytes` 的限制。

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 300000
  sink.flush.interval = 500
}

source {
  MySQL-CDC {
    server-id = 5670
    username = "st_user_source"
    password = "mysqlpw"
    table-names = ["shop.products"]
    url = "jdbc:mysql://mysql_starrocks_timer_flush_e2e:3306/shop"
  }
}

sink {
  StarRocks {
    nodeUrls = ["starrocks_timer_flush_e2e:8030"]
    base-url = "jdbc:mysql://starrocks_timer_flush_e2e:9030/timer_flush"
    username = root
    password = ""
    database = "timer_flush"
    table = "starrocks_timer_flush"
    labelPrefix = "timer-flush-"
    batch_max_rows = 100000
    batch_max_bytes = 104857600
    schema_save_mode = "IGNORE"
    data_save_mode = "APPEND_DATA"
    starrocks.config = {
      format = "JSON"
    }
  }
}
```

### 多表

#### 示例1

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  Mysql-CDC {
    base-url = "jdbc:mysql://127.0.0.1:3306/seatunnel"
    username = "root"
    password = "******"

    table-names = ["seatunnel.role","seatunnel.user","galileo.Bucket"]
  }
}

transform {
}

sink {
  StarRocks {
    nodeUrls = ["e2e_starRocksdb:8030"]
    base-url = "jdbc:mysql://e2e_starRocksdb:9030/"
    username = root
    password = ""
    database = "${database_name}_test"
    table = "${table_name}_test"
    ...

    // 支持 upsert/delete 事件同步（enable_upsert_delete=true），仅支持 PrimaryKey 模型。
    enable_upsert_delete = true
  }
}
```

#### 示例2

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
  StarRocks {
    nodeUrls = ["e2e_starRocksdb:8030"]
    base-url = "jdbc:mysql://e2e_starRocksdb:9030/"
    username = root
    password = ""
    database = "${schema_name}_test"
    table = "${table_name}_test"
    ...

    // 支持 upsert/delete 事件同步（enable_upsert_delete=true），仅支持 PrimaryKey 模型。
    enable_upsert_delete = true
  }
}
```

## 常见问题

### StarRocks Sink 支持自动建表吗？

支持。通过 `schema_save_mode` 参数控制建表行为：

- `CREATE_SCHEMA_WHEN_NOT_EXIST`：表不存在时创建，已存在则跳过。
- `RECREATE_SCHEMA`：每次任务启动时删除并重建表。
- `ERROR_WHEN_SCHEMA_NOT_EXIST`：表不存在时抛出异常。
- `IGNORE`：跳过所有建表逻辑。

SeaTunnel 会根据上游 schema 自动推断 StarRocks 列类型。

### StarRocks Sink 是否支持 Upsert 和 DELETE 操作？

支持。设置 `enable_upsert_delete = true` 可以传播 Upsert 和 DELETE 事件，目标 StarRocks 表必须使用**主键模型（Primary Key）**。来自 CDC 数据源的 DELETE 事件在开启此选项后可正确传播。

### StarRocks Sink 中的 `labelPrefix` 是做什么的？

`labelPrefix` 设置接收器生成的 Stream Load label 前缀。为每个作业使用不同的前缀，便于在 StarRocks 中识别该作业的事务。

```hocon
sink {
  StarRocks {
    nodeUrls = ["starrocks-fe:8030"]
    base-url = "jdbc:mysql://starrocks-fe:9030/"
    username = "root"
    password = "secret"
    database = "mydb"
    table = "mytable"
    labelPrefix = "unique-job-label"
  }
}
```

仅设置 `labelPrefix` 无法启用精确一次写入。请在具备可重放数据源和可恢复 checkpoint 的 Zeta 流式作业中设置 `sink.enable-2pc = true`。

### StarRocks 列名是否区分大小写？

StarRocks 列名默认不区分大小写。请确认上游字段名与目标 StarRocks 列名的映射关系，避免意外的字段不匹配。

### `nodeUrls` 和 `base-url` 有什么区别？

- `nodeUrls`：StarRocks FE 节点的 HTTP 地址，用于 Stream Load 数据写入。
- `base-url`：指向 StarRocks FE 节点的 JDBC URL，用于建表、查询 schema 等 DDL 操作。

两者均为必填项。

## 变更日志

<ChangeLog />
