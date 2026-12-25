import ChangeLog from '../changelog/connector-jdbc.md';

# Snowflake

> JDBC Snowflake Sink 连接器

## 支持以下引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

通过 JDBC 向 Snowflake 写入数据。Sink 支持批处理和流式作业、并发写入，以及 CDC 事件。当缓冲行数达到 `batch_size`、定时刷新间隔 `batch_interval_ms` 到达或触发 checkpoint 时，批次会被刷新。

## 数据库依赖

> 请下载 "Maven" 对应的支持列表，并将其复制到 `$SEATUNNEL_HOME/plugins/jdbc/lib/` 工作目录下<br/>
> 例如 Snowflake 数据源：cp snowflake-connector-java-xxx.jar $SEATUNNEL_HOME/plugins/jdbc/lib/

## 关键特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)（通过基于主键的 insert-or-update）
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [x] [定时刷新](../../introduction/concepts/connector-v2-features.md)

## 支持的数据源信息

| 数据源 | 支持版本                                  | 驱动                                       | Url                                          | Maven                                                          |
|--------|-------------------------------------------|--------------------------------------------|----------------------------------------------|----------------------------------------------------------------|
| Snowflake | 不同的依赖版本有不同的驱动程序类。    | net.snowflake.client.jdbc.SnowflakeDriver | jdbc:snowflake://<account_name>.snowflakecomputing.com | [下载](https://mvnrepository.com/artifact/net.snowflake/snowflake-jdbc) |

## 数据类型映射

|                             Snowflake 数据类型                            | SeaTunnel 数据类型 |
|-----------------------------------------------------------------------------|--------------------|
| BOOLEAN                                                                     | BOOLEAN            |
| TINYINT<br/>SMALLINT<br/>BYTEINT                                            | SHORT              |
| INT<br/>INTEGER                                                             | INT                |
| BIGINT                                                                      | LONG               |
| DECIMAL<br/>NUMERIC<br/>NUMBER<br/>                                         | DECIMAL(p, s)      |
| DECIMAL(p, s)（p > 38 时）                                                  | DECIMAL(38, s - (p - 38))（最小为 0） |
| REAL<br/>FLOAT4                                                             | FLOAT              |
| DOUBLE<br/>DOUBLE PRECISION<br/>FLOAT8<br/>FLOAT                            | DOUBLE             |
| CHAR<br/>CHARACTER<br/>VARCHAR<br/>STRING<br/>TEXT<br/>OBJECT               | STRING             |
| VARIANT                                                                     | JSON               |
| DATE                                                                        | DATE               |
| TIME                                                                        | TIME               |
| DATETIME<br/>TIMESTAMP<br/>TIMESTAMP_NTZ                                    | TIMESTAMP          |
| TIMESTAMP_LTZ<br/>TIMESTAMP_TZ                                              | TIMESTAMP_TZ       |
| BINARY<br/>VARBINARY                                                        | BYTES              |
| GEOGRAPHY<br/>GEOMETRY                                                      | STRING             |

SeaTunnel 自动生成插入语句时，会使用 `PARSE_JSON` 包装 JSON 字段，使其 JSON 结构存入 Snowflake `VARIANT`。Snowflake 不允许在 `VALUES` 子句中使用 `PARSE_JSON`，因此当 Schema 包含 JSON 字段时，SeaTunnel 会生成 `INSERT INTO ... SELECT` 形式的语句。使用自定义 `query` 时，SeaTunnel 无法改写该语句，需要自行用 `PARSE_JSON(?)` 包装每个 JSON 占位符，并使用 `INSERT INTO ... SELECT` 形式，例如 `INSERT INTO t (id, payload) SELECT ?, PARSE_JSON(?)`。该检查只判断 query 中是否出现 `PARSE_JSON`，不会校验每个 JSON 占位符是否都已包装。如果 Sink Schema 包含 JSON 字段且自定义 `query` 中没有出现 `PARSE_JSON`，Sink 会在创建时（作业提交阶段）失败并在报错信息中列出 JSON 字段，而不是把转义后的字符串写入 `VARIANT` 列。

当 Sink 自动建表时，`p > 38` 的 SeaTunnel `DECIMAL(p, s)` 列会被收缩为精度 38，小数位按超出量同步缩减。SeaTunnel `BYTES` 列会建为 Snowflake `GEOMETRY`。

## 选项

| 名称                          |  类型   | 是否必填 | 默认值 | 描述                                                                                                                                                                                |
|-------------------------------|---------|----------|---------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                           | String  | 是       | -       | JDBC 连接 URL，例如 `jdbc:snowflake://<account_name>.snowflakecomputing.com`。                                                                                                       |
| driver                        | String  | 是       | -       | JDBC 驱动类名，Snowflake 使用 `net.snowflake.client.jdbc.SnowflakeDriver`。                                                                                                          |
| schema_save_mode              | Enum    | 否       | CREATE_SCHEMA_WHEN_NOT_EXIST | 写入前如何处理目标表结构：`RECREATE_SCHEMA`、`CREATE_SCHEMA_WHEN_NOT_EXIST`、`ERROR_WHEN_SCHEMA_NOT_EXIST`、`IGNORE`。Snowflake 自动建表时，`p > 38` 的 `DECIMAL(p, s)` 列会被收缩为精度 38。 |
| data_save_mode                | Enum    | 否       | APPEND_DATA | 写入前如何处理已有数据：`DROP_DATA`、`APPEND_DATA`、`CUSTOM_PROCESSING`（执行配置的 `custom_sql`）、`ERROR_WHEN_DATA_EXISTS`。                                                                       |
| generate_sink_sql             | Boolean | 否       | false   | 根据 `database`、`table` 和 `primary_keys` 自动生成写入 SQL，而不是使用自定义 `query`。为 `true` 时 `database` 变为必填；请不要设置 `query`，以便使用自动生成的 SQL——非空的 `query` 仍然优先生效。                                          |
| username                      | String  | 否       | -       | Snowflake 账户用户名。                                                                                                                                                              |
| password                      | String  | 否       | -       | Snowflake 账户密码。                                                                                                                                                                |
| query                         | String  | 否       | -       | 写入上游数据的 SQL。优先级高于 `database`/`table` 自动生成的 SQL；设置后会关闭基于目录的优化（无法自动生成 upsert）。                                                              |
| database | String | `generate_sink_sql = true` 时必填 | - | 目标数据库。生成写入 SQL 时与 `table` 一起使用。 |
| table                         | String  | 否       | -       | 目标表名。与 `database` 一起配合 `generate_sink_sql` 生成写入语句。                                                                                                                  |
| primary_keys                  | Array   | 否       | -       | 主键列。`generate_sink_sql = true` 且 `enable_upsert = true` 时用于构建 upsert（insert-or-update）语句。                                                                             |
| connection_check_timeout_sec  | Int     | 否       | 30      | 连接校验超时时间（秒）。                                                                                                                                                            |
| max_retries                   | Int     | 否       | 0       | `executeBatch` 失败的重试次数。                                                                                                                                                    |
| batch_size                    | Int     | 否       | 1000    | 触发 flush 的缓冲行数；同时在 `checkpoint.interval` 时也会 flush。                                                                                                                  |
| batch_interval_ms             | Long    | 否       | 0       | 两次 flush 之间的最大时间间隔（毫秒）。`0` 关闭按时间间隔的 flush。                                                                                                                  |
| max_commit_attempts           | Int     | 否       | 3       | 事务提交失败的重试次数。                                                                                                                                                            |
| transaction_timeout_sec       | Int     | 否       | -1      | 事务超时时间（秒），`-1` 表示永不超时。                                                                                                                                              |
| auto_commit                   | Boolean | 否       | true    | 是否自动提交每个批次。                                                                                                                                                              |
| properties                    | Map     | 否       | -       | 额外的 JDBC 连接参数。`properties` 与 `url` 包含相同键时优先级由驱动决定。                                                                                                          |
| common-options                |         | 否       | -       | Sink 插件通用参数，详见 [Sink 通用选项](../common-options/sink-common-options.md)。                                                                                                |
| enable_upsert                 | Boolean | 否       | true    | 在 `primary_keys` 已配置且 `generate_sink_sql = true` 时，生成 upsert 语句。Snowflake 方言没有原生 upsert 语句，upsert 通过客户端侧 insert-or-update 实现；若输入无重复主键，可设为 `false` 使用更快的纯插入路径。                                          |
| is_primary_key_updated        | Boolean | 否       | true    | 客户端侧 insert-or-update 执行更新部分时，是否更新主键列。                                                                                                                                                  |
| support_upsert_by_insert_only | Boolean | 否       | false   | 在目标表允许的情况下，以纯插入语句执行 upsert。                                                                                                                                                             |
| upsert_batch_key_ordered      | Boolean | 否       | false   | 标准 upsert 在刷盘前按主键排序，以减少锁顺序死锁；默认关闭，且不会改变自定义 query 的顺序。                                                                                                                                    |

## 说明

- 想完全控制 `INSERT` 语句和参数顺序时使用 `query`。
- 让 SeaTunnel 自动生成 insert、update、delete SQL 时，使用 `database`、`table` 和 `primary_keys`（配合 `generate_sink_sql = true`）。
- Snowflake sink 使用普通 JDBC 批量写入，不提供精确一次保证。
- 不要把 Snowflake 凭据写在共享示例、日志或截图中。

## 任务示例

### 简单示例

此示例从 `FakeSource` 读取 16 行数据并插入到 Snowflake 的 `test_table` 表中。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    parallelism = 1
    plugin_output = "fake"
    row.num = 16
    schema = {
      fields {
        name = "string"
        age = "int"
      }
    }
  }
}

sink {
  Jdbc {
    url = "jdbc:snowflake://<account_name>.snowflakecomputing.com"
    driver = "net.snowflake.client.jdbc.SnowflakeDriver"
    username = "USER"
    password = "PASSWORD"
    query = "insert into test_table(name, age) values(?, ?)"
  }
}
```

运行作业前，请先在 Snowflake 中创建目标数据库和表。

### CDC 事件

配置 `database`、`table` 和 `primary_keys`，SeaTunnel 就能为 CDC 事件生成对应的 `INSERT`/`UPDATE`/`DELETE` SQL。

```hocon
sink {
  Jdbc {
    url = "jdbc:snowflake://<account_name>.snowflakecomputing.com"
    driver = "net.snowflake.client.jdbc.SnowflakeDriver"
    username = "USER"
    password = "PASSWORD"
    generate_sink_sql = true
    database = "test"
    table = "sink_table"
    primary_keys = ["id", "name"]
  }
}
```

## 变更日志

<ChangeLog />
