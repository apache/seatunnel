import ChangeLog from '../changelog/connector-cdc-postgres.md';

# PostgreSQL CDC

> PostgreSQL CDC 源连接器

## 支持的引擎

> SeaTunnel Zeta<br/>
> Flink <br/>

## 主要特性

- [ ] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行性](../../introduction/concepts/connector-v2-features.md)
- [x] [支持用户定义的拆分](../../introduction/concepts/connector-v2-features.md)

## 描述

PostgreSQL CDC 连接器允许从 PostgreSQL 数据库读取快照数据和增量数据。本文档介绍如何配置 PostgreSQL CDC 连接器。

部分 PostgreSQL 兼容数据库（例如 HighGo）在 `information_schema.tables` 中会对同一张物理表返回多行重复记录。
连接器在表发现阶段会按完整的 `catalog.schema.table` 标识去重，这些重复行会被忽略，任务可正常启动。

当类型名未命中缓存且多个 schema 中存在同名类型时，未限定 schema 的类型名会解析为源连接的
`search_path` 中可见的类型。此改动不影响已缓存的类型名。

## 支持的数据源信息

| 数据源      |                     支持的版本                      |        驱动        |                  Url                  |                                  Maven                                   |
|------------|-----------------------------------------------------|---------------------|---------------------------------------|--------------------------------------------------------------------------|
| PostgreSQL | 不同的依赖版本有不同的驱动类。                       | org.postgresql.Driver | jdbc:postgresql://localhost:5432/test | [下载](https://mvnrepository.com/artifact/org.postgresql/postgresql) |
| PostgreSQL | 如果您想在 PostgreSQL 中操作 GEOMETRY/GEOGRAPHY 类型。        | org.postgresql.Driver | jdbc:postgresql://localhost:5432/test | [下载](https://mvnrepository.com/artifact/net.postgis/postgis-jdbc)  |

## 使用依赖

### 安装 Jdbc 驱动

#### 对于 Spark/Flink 引擎

> 1. 您需要确保 [jdbc 驱动 jar 包](https://mvnrepository.com/artifact/org.postgresql/postgresql) 已放置在目录 `${SEATUNNEL_HOME}/plugins/` 中。

#### 对于 SeaTunnel Zeta 引擎

> 1. 您需要确保 [jdbc 驱动 jar 包](https://mvnrepository.com/artifact/org.postgresql/postgresql) 已放置在目录 `${SEATUNNEL_HOME}/lib/` 中。

请下载并将 PostgreSQL 驱动放入 `${SEATUNNEL_HOME}/lib/` 目录。例如：cp postgresql-xxx.jar `$SEATUNNEL_HOME/lib/`

> 以下是启用 PostgreSQL 中的 CDC（变化数据捕获）的步骤：

1. 确保 wal_level 设置为 logical：通过在 postgresql.conf 配置文件中添加 "wal_level = logical" 来修改，重启 PostgreSQL 服务器以使更改生效。
   或者，您可以使用 SQL 命令直接修改配置：

```sql
ALTER SYSTEM SET wal_level TO 'logical';
SELECT pg_reload_conf();
```

2. 将指定表的 REPLICA 策略更改为 FULL，除非 `require-replica-identity-full` 设置为 `false`。

```sql
ALTER TABLE your_table_name REPLICA IDENTITY FULL;
```

## 数据类型映射

|                                  PostgreSQL 数据类型                                   |                                                              SeaTunnel 数据类型                                                               |
|-----------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------|
| BOOL<br/>                                                                               | BOOLEAN                                                                                                                                        |
| _BOOL<br/>                                                                              | ARRAY&LT;BOOLEAN&GT;                                                                                                                           |
| BYTEA<br/>                                                                              | BYTES                                                                                                                                          |
| _BYTEA<br/>                                                                             | ARRAY&LT;TINYINT&GT;                                                                                                                           |
| INT2<br/>SMALLSERIAL<br/>INT4<br/>SERIAL<br/>                                           | INT                                                                                                                                            |
| _INT2<br/>_INT4<br/>                                                                    | ARRAY&LT;INT&GT;                                                                                                                               |
| INT8<br/>BIGSERIAL<br/>                                                                 | BIGINT                                                                                                                                         |
| _INT8<br/>                                                                              | ARRAY&LT;BIGINT&GT;                                                                                                                            |
| FLOAT4<br/>                                                                             | FLOAT                                                                                                                                          |
| _FLOAT4<br/>                                                                            | ARRAY&LT;FLOAT&GT;                                                                                                                             |
| FLOAT8<br/>                                                                             | DOUBLE                                                                                                                                         |
| _FLOAT8<br/>                                                                            | ARRAY&LT;DOUBLE&GT;                                                                                                                            |
| NUMERIC(指定列的列大小>0)                                                               | DECIMAL(指定列的列大小, 获取指定列小数点右侧的位数)                                                                                             |
| NUMERIC(指定列的列大小<0)                                                               | DECIMAL(38, 18)                                                                                                                                |
| BPCHAR<br/>CHARACTER<br/>VARCHAR<br/>TEXT<br/>GEOMETRY<br/>GEOGRAPHY<br/>JSON<br/>JSONB | STRING                                                                                                                                         |
| _BPCHAR<br/>_CHARACTER<br/>_VARCHAR<br/>_TEXT                                           | ARRAY&LT;STRING&GT;                                                                                                                            |
| TIMESTAMP<br/>                                                                          | TIMESTAMP                                                                                                                                      |
| TIME<br/>                                                                               | TIME                                                                                                                                           |
| DATE<br/>                                                                               | DATE                                                                                                                                           |
| 其他数据类型                                                                            | 尚不支持                                                                                                                                       |

## 源选项

|                      名称                   | 类型       | 必需 | 默认  | 描述                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
|-------------------------------------------|----------|------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                                       | String   | 是   | -        | JDBC 连接的 URL。该值不能为空或仅包含空白字符。参考案例：`jdbc:postgresql://localhost:5432/postgres_cdc?loggerLevel=OFF`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| username                                  | String   | 是   | -        | 连接 PostgreSQL 数据库服务器时使用的用户名。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| password                                  | String   | 是   | -        | 连接到数据库服务器时使用的密码。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| database-names                            | List     | 是   | -        | 需要监控的数据库名称。第一个值会作为 Debezium 的 `database.dbname` 使用，缺失时任务启动失败。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| schema-name                               | List     | 否   | -        | 需要监控的数据库 Schema 名称，例如：`["inventory"]`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| table-names                               | List     | 二选一 | -        | 需要监控的表。请使用完整的 `database.schema.table` 格式，例如：`postgres_cdc.inventory.orders`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| table-pattern                             | String   | 二选一 | -        | 需要监控的表名正则表达式。正则需要匹配完整表名，例如：`postgres_cdc\\.inventory\\..*`。`table-names` 和 `table-pattern` 互斥。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| table-names-config                        | List     | 否   | -        | 表级配置列表。例如：`[{"table": "db1.schema1.table1","primaryKeys": ["key1"],"snapshotSplitColumn": "key2"}]`。无物理主键表可通过 `primaryKeys` 指定唯一键。`snapshotSplitColumn` 必须是唯一键，否则 SeaTunnel 会忽略该配置并自动选择拆分列。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| startup.mode                              | Enum     | 否   | INITIAL  | PostgreSQL CDC 消费者的可选启动模式，有效枚举为 `initial`、`snapshot-only`、`committed-offset`、`earliest` 和 `latest`。<br/> `initial`: 启动时同步历史数据，然后同步增量数据。<br/> `snapshot-only`: 仅同步启动时的历史数据，然后以有界任务结束，不进入 WAL 流读取。<br/> `committed-offset`: 跳过快照数据，从配置的复制槽已提交 LSN 开始读取 WAL。该模式要求显式配置 `slot.name`，如果复制槽不存在或没有可用的已提交 LSN，则启动失败。<br/> `earliest`: 从可能的最早偏移量启动。<br/> `latest`: 从最新偏移量启动。 |
| stop.mode                                 | Enum     | 否   | NEVER    | PostgreSQL CDC 消费者的可选停止模式。唯一有效的枚举值是 `never`：一旦进入增量阶段，数据源会持续读取 WAL 变更，不会自行停止。                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| snapshot.split.size                       | Integer  | 否   | 8096     | 表快照的拆分大小（行数），捕获的表在读取表快照时被拆分成多个拆分。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| snapshot.fetch.size                       | Integer  | 否   | 1024     | 读取表快照时每次轮询的最大获取大小。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| incremental.parallelism                   | Integer  | 否   | 1        | 增量（WAL）阶段并行读取器的数量。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| slot.name                                 | String   | 否   | seatunnel | PostgreSQL 逻辑解码槽名称。同一个 PostgreSQL 实例上如果有多个 CDC 任务，请为每个任务配置不同的 `slot.name`。                                                                                                                                                                                                                                                                                                                                                      |
| sslmode                                   | String   | 否   | -        | Debezium PostgreSQL 复制连接与数据连接的 SSL 模式，可选值：`disable`、`require`、`verify-ca`、`verify-full`。需显式开启：仅在配置该参数时才会写入 `database.sslmode`，并覆盖 `debezium.database.sslmode`。未配置时不修改 `database.sslmode`（不会沿用 JDBC `url` 中的 `sslmode` 查询参数），若配置了 `debezium.database.sslmode` 则以其为准，否则实际默认值为 Debezium 默认的 `disable`。 |
| publication.name                          | String   | 否   | -        | 使用 `pgoutput` 插件时的 PostgreSQL 发布（Publication）名称，未配置时默认为 `dbz_publication`。Publication 用于在数据库服务端定义允许逻辑复制输出的表名单（仅作表范围过滤，不记录消费进度）。仅当 `decoding.plugin.name = "pgoutput"`（默认）时生效。                                                                                                                                                                                                                                                                                                                                                                                                                           |
| publication.autocreate.mode               | String   | 否   | -        | 控制连接器如何创建或使用 `publication.name` 指定的发布（仅 `pgoutput` 插件生效，默认 `all_tables`）：<br/> `all_tables`：若发布不存在，自动执行 `CREATE PUBLICATION ... FOR ALL TABLES`（需要数据库 Superuser 权限），数据库会输出全库所有表的变更。<br/> `filtered`：若发布不存在，仅针对当前任务监控的表自动执行 `CREATE PUBLICATION ... FOR TABLE ...`（需要当前库 `CREATE` 权限及监控表的 Owner 权限），数据库仅输出监控表的变更。多个任务使用 `filtered` 时请配置不同的 `publication.name`，避免互相覆盖表清单。<br/> `disabled`：不自动创建或修改发布，直接使用数据库中已存在的 `publication.name`（不存在则报错）。适合生产环境由管理员预先建好 `FOR TABLE` 发布的最小权限场景；多个任务可安全共用同一个已包含所需表的发布。 |
| decoding.plugin.name                      | String   | 否   | pgoutput | 安装在服务器上的 Postgres 逻辑解码插件的名称，支持的值有 decoderbufs、wal2json、wal2json_rds、wal2json_streaming、wal2json_rds_streaming 和 pgoutput。                                                                                                                                                                                                                                                                                                                                                                                                                          |
| server-time-zone                          | String   | 否   | JVM 系统时区 | 数据库服务器中的会话时区。如果未设置，则使用 ZoneId.systemDefault() 来确定服务器时区。                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| connect.timeout.ms                        | Long     | 否   | 30000    | 连接器在尝试连接到数据库服务器后应等待的最大时间，以防超时。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| connect.max-retries                       | Integer  | 否   | 3        | 连接器应重试建立数据库服务器连接的最大重试次数。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| connection.pool.size                      | Integer  | 否   | 20       | JDBC 连接池大小。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| chunk-key.even-distribution.factor.upper-bound | Double   | 否   | 100      | 块键分布因子的上限。此因子用于确定表数据是否均匀分布。如果计算出的分布因子小于或等于此上限（即 (MAX(id) - MIN(id) + 1) / 行数），则将优化表块以实现均匀分布。否则，如果分布因子更大，则将认为该表分布不均匀，并且如果估计的分片数量超过 `sample-sharding.threshold` 指定的值，则将使用基于采样的分片策略。默认值为 100.0。 |
| chunk-key.even-distribution.factor.lower-bound | Double   | 否   | 0.05     | 块键分布因子的下限。此因子用于确定表数据是否均匀分布。如果计算出的分布因子大于或等于此下限（即 (MAX(id) - MIN(id) + 1) / 行数），则将优化表块以实现均匀分布。否则，如果分布因子更小，则将认为该表分布不均匀，并且如果估计的分片数量超过 `sample-sharding.threshold` 指定的值，则将使用基于采样的分片策略。默认值为 0.05。  |
| sample-sharding.threshold                 | Integer  | 否   | 1000     | 此配置指定触发采样分片策略的估计分片数量阈值。当分布因子超出由 `chunk-key.even-distribution.factor.upper-bound` 和 `chunk-key.even-distribution.factor.lower-bound` 指定的范围，且估计的分片数量（计算为近似行数 / 块大小）超过此阈值时，将使用采样分片策略。这可以帮助更有效地处理大数据集。默认值为 1000 个分片。                                                                                   |
| inverse-sampling.rate                     | Integer  | 否   | 1000     | 在采样分片策略中使用的采样率的倒数。例如，如果此值设置为 1000，则意味着在采样过程中应用 1/1000 的采样率。此选项提供了控制采样粒度的灵活性，从而影响最终的分片数量。在处理非常大数据集时，较低的采样率尤为有用。默认值为 1000。                                                                                                                                                              |
| split.allow-sampling                      | Boolean  | 否   | true     | 是否允许基于采样的分片策略。当设置为 false 时，无论预估分片数是否超过阈值，系统都将回退到非均匀分片方式（迭代查询方式）。默认值为 true。 |
| enable_concurrent_read                    | Boolean  | 否   | true     | 是否在快照阶段启用基于分片的并发读取。当设置为 false 时，source 会跳过分片分析，并以单个 split 读取整张表，适合没有索引的表。默认值为 true。 |
| exactly_once                              | Boolean  | 否   | false    | 在快照阶段启用精确一次语义。仅当 `startup.mode` 为 `initial` 或 `snapshot-only` 时可用。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| format                                    | Enum     | 否   | DEFAULT  | PostgreSQL CDC 的可选输出格式，有效枚举为 `DEFAULT`、`COMPATIBLE_DEBEZIUM_JSON`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| require-replica-identity-full             | Boolean  | 否   | true     | 要求表具有 REPLICA IDENTITY FULL。设置为 false 时，允许表使用其他副本标识设置，但 UPDATE/DELETE 事件可能不包含之前的状态。此选项仅应用于仅追加的表（例如 outbox 模式）。默认为 true 以保持向后兼容性。                                                                                                                                                                                                                                                                                                             |
| schema-changes.enabled                    | Boolean  | 否   | false    | 启用 Schema 演进事件。PostgreSQL CDC 当前仅支持 `ADD COLUMN`，并且要求 `decoding.plugin.name = "pgoutput"`。PostgreSQL 发送下一条 RELATION 消息时才能感知该变更，通常发生在该表 DDL 后的第一条行变更之前。 |
| schema-changes.include                    | List     | 否   | -        | Schema 演进启用后，仅向下游发送列出的事件类型。当前支持的操作请使用 `add.column`（或分组别名 `update.columns`）。为空表示允许全部受支持的类型。 |
| schema-changes.exclude                    | List     | 否   | -        | 不向下游发送列出的 Schema change 事件类型。先应用 include，再应用 exclude；同一类型同时出现时 exclude 优先。 |
| debezium                                  | Config   | 否   | -        | 将 [Debezium 的属性](https://github.com/debezium/debezium/blob/v1.9.8.Final/documentation/modules/ROOT/pages/connectors/postgresql.adoc#connector-configuration-properties) 传递给用于捕获 PostgreSQL 服务器数据更改的 Debezium 嵌入式引擎。                                                                                                                                                                                                                                                                                                                                |
| common-options                            |          | 否   | -        | 源插件的公共参数，请参阅 [源公共选项](../common-options/source-common-options.md) 获取详细信息。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |

## 任务示例

### 简单

> 支持多表读取

```


env {
  # You can set engine configuration here
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
  read_limit.bytes_per_second=7000000
  read_limit.rows_per_second=400
}

source {
  Postgres-CDC {
    plugin_output = "customers_postgres_cdc"
    username = "postgres"
    password = "postgres"
    database-names = ["postgres_cdc"]
    table-names = ["postgres_cdc.inventory.postgres_cdc_table_1", "postgres_cdc.inventory.postgres_cdc_table_2"]
    url = "jdbc:postgresql://postgres_cdc_e2e:5432/postgres_cdc?loggerLevel=OFF"
    decoding.plugin.name = "decoderbufs"
    slot.name = "seatunnel_postgres_cdc"
  }
}

transform {

}

sink {
  jdbc {
    plugin_input = "customers_postgres_cdc"
    url = "jdbc:postgresql://postgres_cdc_e2e:5432/postgres_cdc?loggerLevel=OFF"
    driver = "org.postgresql.Driver"
    username = "postgres"
    password = "postgres"

    generate_sink_sql = true
    # You need to configure both database and table
    database = postgres_cdc
    schema = "inventory"
    tablePrefix = "sink_"
    primary_keys = ["id"]
  }
}
```

### ADD COLUMN Schema 演进

PostgreSQL 不会把原始 `ALTER TABLE` SQL 文本写入逻辑复制流。使用 `pgoutput` 时，SeaTunnel 会从
RELATION 消息中检测变化后的表结构，在后续行事件之前发出 `ADD COLUMN` 事件，并更新下游表结构。
因此，执行 DDL 后该表必须再发生一条行变更，连接器才能感知 Schema 变化。

新增列的类型为用户自定义的枚举、范围或多范围（multirange）类型时，类型名采用 PostgreSQL 在 DDL
中的写法，即 `format_type(oid, NULL)` 的结果：需要加引号的名称保留引号（`"JobStatus"`、`"order"`），
所在 schema 不在源连接 `search_path` 中的类型会带上 schema（`inv.mood`）。PostgreSQL Sink 会在
`ALTER TABLE ... ADD` 中使用这个名称，因此 Sink 数据库中必须已存在该类型：名称带 schema 时须位于
同名 schema 下，否则须能通过 Sink 连接的 `search_path` 找到。写入枚举值时，请在 Sink 的 `url` 中
添加 `stringtype=unspecified`。默认情况下 Debezium 不会输出用户自定义范围类型列的值，因此该列会
被添加，但值保持为 NULL。如果无法从 `pg_type` 读取列类型名，或某列的类型已不存在，作业会以错误 `POSTGRES-05`
失败。复合类型、域（domain）类型以及用户自定义类型的数组仍使用不带引号和 schema 的类型名。

如果 RELATION 消息包含 `ADD COLUMN` 之外的行 Schema 变更，作业会在处理新 Schema 的数据行之前
失败。恢复同一 Checkpoint 时仍会再次遇到该变更；只有升级到支持该变更的连接器，或完成受控的
Schema 迁移并重新启动作业后，才能继续处理。

```hocon
source {
  Postgres-CDC {
    # ...
    decoding.plugin.name = "pgoutput"
    schema-changes.enabled = true
    schema-changes.include = ["add.column"]
  }
}
```

### 支持自定义表的主键

```
source {
  Postgres-CDC {
    plugin_output = "customers_postgres_cdc"
    username = "postgres"
    password = "postgres"
    database-names = ["postgres_cdc"]
    table-names = ["postgres_cdc.inventory.full_types_no_primary_key"]
    url = "jdbc:postgresql://postgres_cdc_e2e:5432/postgres_cdc?loggerLevel=OFF"
    decoding.plugin.name = "decoderbufs"
    exactly_once = true
    slot.name = "seatunnel_postgres_cdc"
    table-names-config = [
      {
        table = "postgres_cdc.inventory.full_types_no_primary_key"
        primaryKeys = ["id"]
      }
    ]
  }
}
```

### 配置 publication

在云数据库（RDS）或权限受控的生产环境中，CDC 账号通常没有数据库 Superuser 权限，无法自动执行 `CREATE PUBLICATION ... FOR ALL TABLES`。此时可由管理员预先在 PostgreSQL 中按表创建发布：

```sql
CREATE PUBLICATION seatunnel_pub FOR TABLE inventory.postgres_cdc_table_1;
```

然后在任务中指定 `publication.name = "seatunnel_pub"` 与 `publication.autocreate.mode = "disabled"`：

```hocon
source {
  Postgres-CDC {
    username = "postgres"
    password = "postgres"
    database-names = ["postgres_cdc"]
    table-names = ["postgres_cdc.inventory.postgres_cdc_table_1"]
    url = "jdbc:postgresql://localhost:5432/postgres_cdc"
    slot.name = "seatunnel_postgres_cdc"
    publication.name = "seatunnel_pub"
    publication.autocreate.mode = "disabled"
  }
}
```

若同时使用 `debezium.heartbeat.action.query`，且 `publication.autocreate.mode` 为 `disabled` 或 `filtered`，请确保心跳表也包含在发布中。

### 配置 Debezium 心跳

对于低流量表，Postgres 逻辑解码槽的位置只有在 WAL 中发生行变更时才会推进。使用 Debezium 心跳让槽位持续推进，便于 checkpoint 定期记录偏移，并让复制延迟可观测。心跳表必须提前在 Postgres 服务端创建。

```hocon
source {
  Postgres-CDC {
    username = "postgres"
    password = "postgres"
    database-names = ["postgres_cdc"]
    schema-name = ["inventory"]
    table-names = ["postgres_cdc.inventory.postgres_cdc_table_1"]
    url = "jdbc:postgresql://postgres_cdc_e2e:5432/postgres_cdc?loggerLevel=OFF"
    decoding.plugin.name = "decoderbufs"
    slot.name = "seatunnel_postgres_cdc"
    debezium {
      heartbeat.interval.ms = 100
      heartbeat.action.query = "INSERT INTO inventory.heartbeat (ts) VALUES (NOW())"
    }
  }
}
```

### 仅运行一次性快照

当任务只需要执行初始快照并停止（不进入 WAL 流式读取）时，使用 `startup.mode = "snapshot-only"`。该模式适合一次性数据回填。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
  checkpoint.interval = 5000
}

source {
  Postgres-CDC {
    username = "postgres"
    password = "postgres"
    database-names = ["postgres_cdc"]
    schema-name = ["inventory"]
    table-names = ["postgres_cdc.inventory.postgres_cdc_table_1"]
    url = "jdbc:postgresql://postgres_cdc_e2e:5432/postgres_cdc?loggerLevel=OFF"
    decoding.plugin.name = "decoderbufs"
    slot.name = "seatunnel_postgres_cdc"
    startup.mode = "snapshot-only"
  }
}

sink {
  Jdbc {
    url = "jdbc:postgresql://postgres_cdc_e2e:5432/postgres_cdc?loggerLevel=OFF"
    driver = "org.postgresql.Driver"
    username = "postgres"
    password = "postgres"
    generate_sink_sql = true
    database = postgres_cdc
    table = inventory.sink_postgres_cdc_table_1
    primary_keys = ["id"]
  }
}
```

`snapshot-only` 模式下，connector 完全跳过 WAL 流式读取；如果快照读取需要独立的复制槽，请配置 `slot.name`。

`snapshot-only` 任务从 checkpoint 或 savepoint 恢复时，只读取 checkpoint 中记录的表：checkpoint 之后新建或新加入 `table-names` 的表不会被读取；如果 checkpoint 中仍有未读快照数据的某张表已不在配置中或已不存在，恢复会失败，报错中会列出这些表。只有数据库名、schema 名和表名（包括大小写）完全相同时，checkpoint 中的表才与配置的表匹配。恢复时在 `snapshot-only` 与其他启动模式之间切换同样会被拒绝。需要修改读取的表或启动模式时，请提交新作业。

### 读取没有主键的表

根据源表能够提供的保证来选择合适的路径：

- **仅追加（append-only）场景**：源表不会产生 UPDATE/DELETE 事件，保持 `exactly_once = false` 且不声明主键，源端会退回到尽力而为的行标识。在没有可用主键的情况下，connector 无法安全地应用 UPDATE/DELETE 事件。
- **存在唯一非主键列**：通过 `table-names-config.primaryKeys` 显式声明该列，并设置 `exactly_once = true`，让快照阶段与 WAL 阶段都使用同一配置主键作为稳定的行标识。该列在数据库中必须为 NOT NULL：可空列不会用于切分快照，开启 `exactly_once = true` 时作业会在启动时失败。

```hocon
source {
  Postgres-CDC {
    username = "postgres"
    password = "postgres"
    database-names = ["postgres_cdc"]
    schema-name = ["inventory"]
    table-names = ["postgres_cdc.inventory.full_types_no_primary_key"]
    url = "jdbc:postgresql://postgres_cdc_e2e:5432/postgres_cdc?loggerLevel=OFF"
    decoding.plugin.name = "decoderbufs"
    table-names-config = [
      {
        table = "postgres_cdc.inventory.full_types_no_primary_key"
        primaryKeys = ["id"]
      }
    ]
    exactly_once = true
    slot.name = "seatunnel_postgres_cdc"
  }
}
```

没有可用的主键时，connector 无法安全地应用 UPDATE/DELETE 事件。仅在仅追加（append-only）场景下使用此模式。

## CDC 元数据字段

PostgreSQL CDC 会提供以下元数据字段，可配合 `Metadata` 转换使用。

字段名称区分大小写，必须与下表完全一致（例如写成 `Database` 而不是 `database`），否则作业会报“找不到元数据字段”的错误：

| 字段 | 类型 | 说明 |
|------|------|------|
| Database | STRING | 源数据库名称。 |
| Table | STRING | 源表名称。 |
| RowKind | STRING | 变更类型，输出为 RowKind 短代码：`+I`（插入）、`-U`（更新前）、`+U`（更新后）、`-D`（删除）。 |
| EventTime | LONG | 连接器读取并处理该事件的时间，单位为毫秒。 |
| Delay | LONG | 源事件时间与连接器读取时间之间的延迟，单位为毫秒。 |
| SourceTimestamp | LONG | 变更在源数据库中的提交时间（`source.ts_ms`），单位为毫秒。 |

连接器的元数据 schema 中也声明了 `BinlogFile`、`BinlogPos`、`BinlogRow` 和 `Gtid`，可以通过 `Metadata` 转换引用，但这些字段只有 MySQL-CDC 会填充；在 PostgreSQL CDC 中它们的值始终为 `null`。

示例：

```hocon
transform {
  Metadata {
    metadata_fields {
      Database = database
      Table = table
      RowKind = rowKind
      EventTime = ts_ms
      Delay = delay
    }
  }
}
```

## 常见问题

### PostgreSQL CDC 需要哪些权限？

CDC 用户需要具备 `REPLICATION` 角色以及对监控表的 `SELECT` 权限：

```sql
CREATE USER replication_user REPLICATION LOGIN PASSWORD 'password';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO replication_user;
```

同时需要在 `postgresql.conf` 中设置 `wal_level = logical`，并在 `pg_hba.conf` 中添加允许该用户复制连接的条目。

若使用默认的 `pgoutput` 插件，还需根据 `publication.autocreate.mode` 注意发布（Publication）权限：
- `disabled`（生产推荐，权限最小）：由管理员预先执行 `CREATE PUBLICATION <publication.name> FOR TABLE ...;`，CDC 用户无需额外建对象权限。
- `filtered`：CDC 用户需要当前数据库的 `CREATE` 权限，且为监控表的 Owner。
- `all_tables`（默认）：若目标发布不存在，CDC 用户需要 Superuser（或云数据库的 `rds_superuser`）权限以创建 `FOR ALL TABLES` 发布。

### 支持哪些逻辑解码插件？

`decoding.plugin.name` 支持 `pgoutput`（默认，PostgreSQL 10 起内置）、`decoderbufs`、`wal2json`、`wal2json_rds`、`wal2json_streaming` 和 `wal2json_rds_streaming`。注意 Schema 演进（`schema-changes.enabled`）要求使用 `pgoutput`。

### SeaTunnel 能从 PostgreSQL 备库读取 CDC 数据吗？

不能。PostgreSQL 逻辑复制槽必须在主库上创建和消费，SeaTunnel 无法直接从备库读取逻辑复制槽，需将 CDC 连接器指向主库实例。

### PostgreSQL CDC 是否支持无主键表？

默认需要主键。如果表有可作为唯一标识的列，可以通过 `table-names-config` 中的 `primaryKeys` 字段自定义主键。

### 如何处理生成列？

发布列过滤使用实际生效的解码插件：`debezium { "plugin.name" = "..." }` 的优先级高于 `decoding.plugin.name`。其他插件和仅快照作业会跳过此过滤。

使用 `pgoutput` 时，只会捕获发布（publication）中发布的列。PostgreSQL 18 之前不发布生成列，虚拟生成列始终不会发布。显式发布列列表可以省略部分列，但发布 UPDATE 或 DELETE 操作时必须包含副本标识（replica identity）列。未发布的非主键列会从表结构中排除，因此既不会在快照阶段读取，也不会在自动创建的目标表中创建。没有显式列列表的发布（包括 `FOR ALL TABLES` 和 `FOR TABLES IN SCHEMA`）仍遵循生成列规则。在 PostgreSQL 18 中，如果发布使用 `publish_generated_columns = stored` 创建，则会捕获存储生成列。

SeaTunnel 要求发布 CDC 表结构中的所有主键列，包括通过 `table-names-config.primaryKeys` 配置的主键。如果必需的主键未发布，作业会在启动时失败，并提示发布名、表名和缺少的主键列，而不是在流式同步中输出 NULL 主键。此要求也适用于仅发布 INSERT 的发布，即使 PostgreSQL 允许其省略副本标识列。启动或恢复作业前，请将所有必需主键列加入发布列列表。

如果 SeaTunnel 在作业启动时无法读取发布元数据，会记录错误及失败类型，并保留表结构中的所有列。此时未发布的列可能在流式同步时被写为 NULL，或触发表结构变更错误导致作业停止。依赖捕获数据前，请检查发布元数据的访问权限和 JDBC 连通性。

### 复制槽如何管理？

SeaTunnel 在任务启动时会创建或复用 `slot.name` 指定的复制槽。当 `startup.mode` 为
`committed-offset` 时，复制槽必须已存在，因为 SeaTunnel 会使用其 `confirmed_flush_lsn`
作为启动偏移量。未使用的复制槽会持续占用磁盘上的 WAL 段，导致 WAL 持续增长。当 CDC
任务永久下线时，应在 PostgreSQL 侧手动删除不再使用的复制槽。

### 为什么任务报错 "replication slot ... has been invalidated"？

PostgreSQL 13 及以上版本会在某些情况下使复制槽失效，例如复制槽落后超过 `max_slot_wal_keep_size`、
空闲时间超过 `idle_replication_slot_timeout`（PostgreSQL 18），或在备库上与恢复冲突。此时 `pg_replication_slots` 中的
`wal_status` 为 `lost`、`conflicting` 为 `true`（PostgreSQL 16 及以上版本），或显示 `invalidation_reason`（PostgreSQL 17 及以上版本）。复制槽已确认位置之后的变更已无法读取，
因此需要从复制槽读取变更的任务会以错误 `POSTGRES-04` 失败；`snapshot-only` 任务不使用复制槽，不受影响。请执行 `SELECT pg_drop_replication_slot('<slot.name>')`
删除该复制槽，并在不从 checkpoint 或 savepoint 恢复的情况下重新启动任务；如需重新做快照，请使用 `startup.mode = initial`。

### 从保存点恢复时如何处理事务边界？

恢复时会区分保存的事务提交记录与已处理的数据行，因为事务提交和下一事务的第一条数据行
可能具有相同的 LSN。任务停止期间提交的数据仍可被重放。不包含操作类型的旧保存点仍可读取；
为避免丢失数据，恢复时可能重放无法明确区分的边界记录。

### PostgreSQL CDC 为什么会滞后？

滞后可能由逻辑解码插件处理慢或 WAL sender 负载过高引起。可通过监控 `pg_replication_slots` 中的 `confirmed_flush_lsn` 漂移情况来排查。确保 CDC 任务持续消费事件，并保持 SeaTunnel 与 PostgreSQL 之间的网络低延迟。

### PostgreSQL CDC 在连接被重置或网络中断后如何恢复？

在流式读取阶段，连接器会按 `status.update.interval.ms`（Debezium 默认 10 秒，可通过 `debezium {}` 配置）
探测 JDBC 元数据连接。探测失败时，连接器会关闭并原地重连该连接一次；数据库恢复可达后继续读取。

如果重连时数据库或网络仍不可用，或者逻辑复制（walsender）连接已断开，原地重连无法恢复，
source task 会失败；Zeta 引擎会按照 `job.retry.times`（默认 `3`）和
`job.retry.interval.seconds`（默认 `3`）从最近一次成功的 checkpoint 恢复 pipeline。
流式 CDC 任务请保持 `checkpoint.interval` 开启，不要设置 `job.retry.times = 0`。
重试次数是 pipeline 生命周期内的累计值，请按需要承受的最长断网时间设置。

从 checkpoint 恢复会从最近提交的 LSN 继续，不会重新执行快照；恢复后写入的数据会继续被消费。
`debezium.heartbeat.interval.ms` 和 `status.update.interval.ms` 可以让复制连接和元数据连接保持活跃，
同时建议在 JDBC URL 中设置 `tcpKeepAlive=true`。

### PostgreSQL CDC 能在 Spark 引擎上运行吗？

可以，但这一用法没有端到端测试覆盖。无论 `BATCH` 还是 `STREAMING` 作业，Spark 引擎都在一个 Spark task 中运行 CDC 数据源，这个 task 同时包含分片枚举器和所有 reader。Spark 不会为该数据源做 checkpoint，因此：

- 作业无法从 checkpoint 恢复，重启的作业会按 `startup.mode` 重新开始。
- SeaTunnel 不会向复制槽确认已处理的 LSN，因此复制槽的 `restart_lsn` 不会前移，只要复制槽存在，PostgreSQL 就会保留从该位置起的全部 WAL。请关注 WAL 占用，并在作业停止后推进或删除该复制槽。
- 只在 checkpoint 或批次写满时才写出的 sink 可能会暂时攒住数据，例如使用默认 `batch_size` 的 JDBC sink。
- 不支持通过 Spark 微批流式读取（`readStream`）该数据源。

## 另请参阅

若需要一份面向生产的端到端实践指南，涵盖全量 + 增量同步生命周期、2PC sink 配置、Schema 演进与常见故障排查，请参阅 [CDC 生产实战手册](../cdc-production-cookbook.md)。

## 变更日志

<ChangeLog />
