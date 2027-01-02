import ChangeLog from '../changelog/connector-jdbc.md';

# DuckDB

> JDBC DuckDB Sink 连接器

## 支持 DuckDB 版本

- 0.8.x/0.9.x/0.10.x/1.x

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

通过 JDBC 将数据写入 DuckDB 数据库文件。支持批处理和流处理两种模式，也支持并发写入。此连接器使用的 DuckDB JDBC 驱动没有提供 XA 数据源，因此 DuckDB 无法使用 JDBC Sink 基于 XA 的精确一次选项。DuckDB 是进程内数据库，因此连接器对接的是本地数据库文件路径（`jdbc:duckdb:/path/to/database.db`）或内存数据库。生成的 DECIMAL DDL 与默认 locale 无关。

## 需要的依赖项

### 对于 Spark/Flink 引擎

> 1. 您需要确保 [jdbc 驱动程序 jar 包](https://mvnrepository.com/artifact/org.duckdb/duckdb_jdbc) 已放置在目录 `${SEATUNNEL_HOME}/plugins/` 中。

### 对于 SeaTunnel Zeta 引擎

> 1. 您需要确保 [jdbc 驱动程序 jar 包](https://mvnrepository.com/artifact/org.duckdb/duckdb_jdbc) 已放置在目录 `${SEATUNNEL_HOME}/lib/` 中。

## 写入已挂载的 DuckLake catalog

通过 DuckDB JDBC 驱动的 `session_init_sql_file` URL 参数让每个连接挂载目标湖（已用 DuckDB JDBC 1.3.1 验证）。例如，在每个 Worker 的 `/etc/duckdb/lake-init.sql` 中，把 DuckLake 的 `LOAD` 和 `ATTACH IF NOT EXISTS` 语句放在 `/* DUCKDB_CONNECTION_INIT_BELOW_MARKER */` 标记之后，写法见 [DuckDB Source 文档](../source/DuckDB.md#读取已挂载的-ducklake-catalog)。JDBC Sink 设置 `url = "jdbc:duckdb:/var/lib/duckdb/work.db;session_init_sql_file=/etc/duckdb/lake-init.sql"`、`database = "lake"`、`table = "main.events"` 和 `generate_sink_sql = true`。这里的 `database` 是已挂载的 DuckLake 别名，**不是** PostgreSQL 元数据数据库；`main.events` 是湖内 schema 和表。Source 文档还给出了如何分别指定 PostgreSQL 元数据数据库和 `METADATA_SCHEMA`。追加写入前目标表必须已存在。初始化文件以及元数据目录、对象存储凭据须在每个 Worker 上可用，且不要提交到版本库。使用 DuckDB JDBC 1.3.1 时，SQLite 元数据 DuckLake 的并发写入即使在直接 JDBC 复现中也会报事务错误；此组合应使用一个 Sink 写入器。PostgreSQL 元数据 + S3 的双写入器只做过冒烟，不能当作并发保证。此路径提供 JDBC 批量写入，不代表具有基于 XA 的精确一次交付保证。

只访问 DuckLake 的作业也可使用 Source 文档中的连接独立内存 URL。若使用本地 `work.db`，不能让多个 Worker JVM 共享该文件进行读写；共享的湖是元数据数据库与数据路径，而不是这个本地 DuckDB 文件。

## 主要功能

- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [CDC](../../introduction/concepts/connector-v2-features.md)
- [x] [定时刷新](../../introduction/concepts/connector-v2-features.md)

> 通用 JDBC Sink 通过 XA 事务实现精确一次；DuckDB JDBC 驱动没有 XA 数据源。DuckDB 作业不要设置 `is_exactly_once = true`。

## 支持的数据源信息

| 数据源    | 支持的版本              | 驱动器                     | 网址                               | Maven下载链接                                                       |
|--------|--------------------|-------------------------|----------------------------------|-----------------------------------------------------------------|
| DuckDB | 不同的依赖版本具有不同的驱动程序类。 | org.duckdb.DuckDBDriver | jdbc:duckdb:/path/to/database.db | [下载](https://mvnrepository.com/artifact/org.duckdb/duckdb_jdbc) |

## 数据类型映射

| SeaTunnel 数据类型                  | DuckDB 数据类型    |
|---------------------------------|----------------|
| BOOLEAN                         | BOOLEAN        |
| TINYINT                         | TINYINT        |
| SMALLINT                        | SMALLINT       |
| INT                             | INTEGER        |
| BIGINT                          | BIGINT         |
| DECIMAL(x,y)(获取指定列的指定列大小.<38)   | DECIMAL(x,y)   |
| DECIMAL(x,y)(获取指定列的指定列大小.>38)   | DECIMAL(38,y)  |
| FLOAT                           | FLOAT          |
| DOUBLE                          | DOUBLE         |
| STRING                          | VARCHAR        |
| DATE                            | DATE           |
| TIME                            | TIME           |
| TIMESTAMP                       | TIMESTAMP      |
| TIMESTAMP_TZ                    | TIMESTAMP WITH TIME ZONE |
| BYTES                           | BLOB           |
| ARRAY<br/>ROW<br/>MAP           | 不支持           |

DuckDB Sink 自动建表时，精度为 0、3、6、9 的 SeaTunnel `TIMESTAMP` 列分别生成 `TIMESTAMP_S`、`TIMESTAMP_MS`、`TIMESTAMP`、`TIMESTAMP_NS`。中间的正数精度使用下一个更宽的原生精度；未指定精度时保留默认的 `TIMESTAMP` 映射。显式精度 0 表示整秒：这类列此前自动生成为微秒精度的 `TIMESTAMP`，现在改为 `TIMESTAMP_S`。已有目标表不会自动迁移；依赖小数秒之前，请检查源列声明的精度和目标列类型。

写入器将本地 `TIMESTAMP` 值按时间戳文本绑定，保留 `LocalDateTime` 的原始时刻及目标列支持的小数位数。这避免了测试所用 DuckDB JDBC 驱动（1.3.1.0）的类型化时间戳绑定对夏令时缺失区间、公历切换日期产生偏移，以及丢失微秒以下小数位的问题。SQL `NULL` 仍写为 `NULL`，其他数据类型保留原有 JDBC 绑定方式。

JDBC 连接器读取和写入 DuckDB `TIME` 时保留微秒精度。该类型表示不带时区的本地时刻。

## Sink 选项

| 名称                           | 类型      | 是否必需 | 默认值                          | 描述                                                                                          |
|------------------------------|---------|------|------------------------------|---------------------------------------------------------------------------------------------|
| url                          | String  | 是    | -                            | JDBC 连接的 URL。参考案例：jdbc:duckdb:/path/to/database.db                                          |
| driver                       | String  | 是    | -                            | 用于连接到远程数据源的 jdbc 类名，<br/> 如果您使用 DuckDB，值为 `org.duckdb.DuckDBDriver`。                        |
| username                     | String  | 否    | -                            | 连接实例用户名                                                                                     |
| password                     | String  | 否    | -                            | 连接实例密码                                                                                      |
| query                        | String  | 否    | -                            | 使用此 sql 将上游输入数据写入数据库。例如 `INSERT ...`，`query` 具有更高的优先级                                       |
| database                     | String  | 否    | -                            | 使用 `main` 或 `default` 选择当前 DuckDB catalog，或指定已挂载的 catalog 别名。省略时会继承上游数据库名，该名称必须对应已挂载的 catalog；未知名称会在保存模式处理之前报错。用于自动生成 SQL；显式 `query` 优先。 |
| table                        | String  | 否    | -                            | 使用数据库和此表名自动生成 sql 并接收上游输入数据写入数据库。<br/>仅当 `generate_sink_sql = true` 时用于自动生成 SQL；设置 `query` 时以 `query` 为准。                             |
| primary_keys                 | Array   | 否    | -                            | 此选项用于在自动生成 sql 时支持 `insert`、`delete` 和 `update` 等操作。                                        |
| connection_check_timeout_sec | Int     | 否    | 30                           | 等待用于验证连接的数据库操作完成的时间（以秒为单位）。                                                                 |
| max_retries                  | Int     | 否    | 0                            | 提交失败（executeBatch）的重试次数                                                                     |
| batch_size                   | Int     | 否    | 1000                         | 对于批量写入，当缓冲记录数达到 `batch_size` 数量或时间达到 `checkpoint.interval`<br/>时，数据将被刷新到数据库中                |
| is_exactly_once              | Boolean | 否    | false                        | 通用 JDBC 的 XA 选项。DuckDB JDBC 驱动没有 XA 数据源，应保持 `false`。                                          |
| generate_sink_sql            | Boolean | 否    | false                        | 根据您要写入的数据库表生成 sql 语句                                                                        |
| xa_data_source_class_name    | String  | 否    | -                            | 通用 JDBC 的 XA 数据源类名选项。DuckDB JDBC 驱动没有提供该类，不能借此为 DuckDB 启用精确一次。                        |
| max_commit_attempts          | Int     | 否    | 3                            | 事务提交失败的重试次数                                                                                 |
| transaction_timeout_sec      | Int     | 否    | -1                           | 事务打开后的超时时间，默认为 -1（永不超时）。请注意，设置超时可能会影响<br/>精确一次语义                                            |
| auto_commit                  | Boolean | 否    | true                         | 默认启用自动事务提交                                                                                  |
| field_ide                    | String  | 否    | -                            | 标识从源同步到接收器时字段是否需要转换。`ORIGINAL` 表示不需要转换；`UPPERCASE` 表示转换为大写；`LOWERCASE` 表示转换为小写。             |
| properties                   | Map     | 否    | -                            | 附加连接配置参数，当 properties 和 URL 具有相同参数时，优先级由 <br/>驱动程序的具体实现确定。例如，在 DuckDB 中，properties 优先于 URL。 |
| common-options               |         | 否    | -                            | Sink 插件通用参数，详情请参考 [Sink Common Options](../common-options/sink-common-options.md)                          |
| schema_save_mode             | Enum    | 否    | CREATE_SCHEMA_WHEN_NOT_EXIST | 在同步任务开启之前，针对目标端已有的表结构选择不同的处理方案。                                                             |
| data_save_mode               | Enum    | 否    | APPEND_DATA                  | 在同步任务开启之前，针对目标端已有数据选择不同的处理方案。                                                               |
| custom_sql                   | String  | 否    | -                            | 当 data_save_mode 选择 CUSTOM_PROCESSING 时，应填写 CUSTOM_SQL 参数。此参数通常填写可执行的 SQL。SQL 将在同步任务之前执行。   |
| enable_upsert                | Boolean | 否    | true                         | 通过 primary_keys 存在启用 upsert，如果任务只有 `insert`，将此参数设置为 `false` 可以加快数据导入速度                      |
| multi_table_sink_replica     | Int     | 否    | 1                            | 多表写入时的写入器副本数。当 `multi_table_sink_replica > 1` 时，多表并行写入。                                                |

### 提示

> Sink 的写入并发度由作业或管道的并行度决定。`partition_column` 是 JDBC Source
> 用于拆分读取的选项，不控制 Sink 的写入分配。

## 任务示例


### 简单

```
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    parallelism = 1
    row.num = 1000
    schema = {
      fields {
        id = "int"
        name = "string"
        age = "int"
        email = "string"
      }
    }
  }
}

sink {
  Jdbc {
    url = "jdbc:duckdb:/tmp/test.db"
    driver = "org.duckdb.DuckDBDriver"
    query = "insert into sink_table(id, name, age, email) values(?, ?, ?, ?)"
    username = "duckdb"
    password = ""
  }
}
```

> 注意：在默认的 `generate_sink_sql = false` 下，`query` 是必填项。如果希望连接器自动生成
> INSERT 语句，请改用 `generate_sink_sql = true` 并配置 `database` 与 `table`。

### CDC（变更数据捕获）事件

```
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  MySQL-CDC {
    base-url = "jdbc:mysql://localhost:3306/test"
    username = "root"
    password = "123456"
    table-names = ["test.user"]
  }
}

sink {
  Jdbc {
    url = "jdbc:duckdb:/tmp/test.db"
    driver = "org.duckdb.DuckDBDriver"
    table = "sink_table"
    username = "duckdb"
    password = ""
    generate_sink_sql = true
    # 您需要同时配置 database 和 table
    database = main
    table = "sink_table"
    primary_keys = ["id"]
  }
}
```

### Catalog 选择与迁移

`main` 和 `default` 是当前 catalog 的兼容别名（不区分大小写），不要将它们用作挂载 catalog 的别名。其他名称表示已挂载的 catalog，也不区分大小写。SeaTunnel 不会自动创建或挂载未知 catalog；请通过连接初始化脚本在每个连接上挂载所需别名。

对于从 MySQL、PostgreSQL 等上游写入 DuckDB 的 Sink，请显式设置 `database = main` 来保留原来写入当前 catalog 的行为，或将 `database` 设为目标挂载别名。此前上游数据库名可能被静默忽略，现在会校验该名称，包括 `schema_save_mode = IGNORE` 的情况。显式 `query` 不使用自动生成的表路由。

## Changelog

<ChangeLog />
