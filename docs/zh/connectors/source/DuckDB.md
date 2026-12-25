import ChangeLog from '../changelog/connector-jdbc.md';

# DuckDB

> JDBC DuckDB 源连接器

## 描述

通过 JDBC 读取 DuckDB 数据库文件中的数据。DuckDB 是进程内的 SQL OLAP 数据库，因此连接器对接的是本地数据库文件（`jdbc:duckdb:/path/to/database.db`）或内存数据库，不存在远程服务端。连接器仅支持批处理模式（JDBC source 为有界流），支持通过 `partition_column` 进行并行读取，并支持通过 `table_list` 在一个任务中读取多张表。生成的哈希分区 SQL 与 JVM 默认 locale 无关。

## 支持 DuckDB 版本

- 0.8.x/0.9.x/0.10.x/1.x

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 需要的依赖项

### 对于 Spark/Flink 引擎

> 1. 您需要确保 [jdbc 驱动程序 jar 包](https://mvnrepository.com/artifact/org.duckdb/duckdb_jdbc) 已放置在目录 `${SEATUNNEL_HOME}/plugins/` 中。

### 对于 SeaTunnel Zeta 引擎

> 1. 您需要确保 [jdbc 驱动程序 jar 包](https://mvnrepository.com/artifact/org.duckdb/duckdb_jdbc) 已放置在目录 `${SEATUNNEL_HOME}/lib/` 中。

## 读取已挂载的 DuckLake catalog

通过 DuckDB JDBC 读取 DuckLake 时，每个连接都必须挂载目标湖。使用支持 `session_init_sql_file` 的 DuckDB JDBC 驱动（已用 1.3.1 验证），在每个 Worker 的 `/etc/duckdb/lake-init.sql` 中放入：

```sql
/* DUCKDB_CONNECTION_INIT_BELOW_MARKER */
LOAD ducklake;
LOAD sqlite_scanner;
ATTACH IF NOT EXISTS 'ducklake:sqlite:/var/lib/ducklake/catalog.sqlite' AS lake (DATA_PATH '/var/lib/ducklake/data/');
```

JDBC Source 配置 `url = "jdbc:duckdb:/var/lib/duckdb/work.db;session_init_sql_file=/etc/duckdb/lake-init.sql"` 和 `table_path = "lake.main.events"`；三个名称依次是已挂载的 catalog、schema 和表。初始化文件应使用 `ATTACH IF NOT EXISTS`，因为一个 Worker 可能对同一 DuckDB 数据库建立多个连接，重复执行普通 `ATTACH` 会失败。每个 Worker 都需要能读取初始化文件和扩展。

若作业只访问已挂载的 DuckLake 表，也可使用 `url = "jdbc:duckdb:;session_init_sql_file=/etc/duckdb/lake-init.sql"`，让每个 JDBC 连接使用独立的 DuckDB 内存实例（已用 JDBC 1.3.1 验证 Source/Sink 和重新连接）。湖数据仍持久化在元数据数据库和数据路径中。若使用文件形式的 `work.db`，应让它仅由一个 Worker JVM 使用；不要让多个 Worker 进程以读写模式打开同一文件，也不要为此将文件放到共享卷。原因见 [DuckDB 并发说明](https://duckdb.org/docs/stable/connect/concurrency.html)。

若已有 DuckLake 的元数据存于 PostgreSQL，可将初始化文件中的 SQLite 语句替换为 `LOAD postgres` 和如下挂载语句：

```sql
ATTACH IF NOT EXISTS 'ducklake:postgres:dbname=lake_catalog host=pg.example.com port=5432'
    AS lake (METADATA_SCHEMA 'lake_meta');
```

`lake_catalog` 是 PostgreSQL 数据库名，`lake_meta` 是存放 DuckLake 元数据的 PostgreSQL schema；`lake.main.events` 仍表示 DuckLake catalog、湖内 schema 和表。挂载前先创建 PostgreSQL 数据库及元数据 schema。**首次创建**湖时还需指定 `DATA_PATH 's3://bucket/prefix/'`；DuckLake 会将该路径写入元数据，之后重新连接已有湖可以省略 `DATA_PATH`（已用 DuckDB JDBC 1.3.1 验证）。PostgreSQL 认证和对象存储凭据仍须在每个 Worker 上可用；元数据不会提供这些凭据。凭据配置方式见 [DuckLake 连接参数](https://ducklake.select/docs/stable/duckdb/usage/connecting)，不要将密钥写入作业配置或版本库。此路径是 JDBC 批量读取，不额外提供 DuckLake CDC 或精确一次保证。

## 主要功能

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [x] [支持用户定义的拆分](../../introduction/concepts/connector-v2-features.md)

> 支持 SQL 查询，并能实现列投影效果

## 支持的数据源信息

| 数据源    | 支持的版本              | 驱动器                     | 网址                               | Maven下载链接                                                       |
|--------|--------------------|-------------------------|----------------------------------|-----------------------------------------------------------------|
| DuckDB | 不同的依赖版本具有不同的驱动程序类。 | org.duckdb.DuckDBDriver | jdbc:duckdb:/path/to/database.db | [下载](https://mvnrepository.com/artifact/org.duckdb/duckdb_jdbc) |

## 数据类型映射

`TIMESTAMP`、`TIMESTAMP_S`、`TIMESTAMP_MS` 和 `TIMESTAMP_NS` 映射为 SeaTunnel `TIMESTAMP`，并保留其原生小数秒精度（6、0、3、9 位）。SeaTunnel 自动生成 MySQL 建表语句时，最多保留 6 位小数，因此 `TIMESTAMP_NS` 源列会生成 `DATETIME(6)`，无法保留源值的全部 9 位小数。升级指导见[不向前兼容的更新](../../introduction/concepts/incompatible-changes.md#duckdb-时间戳-source-值)。

标准 DuckDB `TIMESTAMP` Source 现在上报精度 6，因此自动建表语句可显式声明小数秒精度，例如 MySQL `DATETIME(6)`、PostgreSQL `timestamp(6)`、SQL Server `DATETIME2(6)` 和 Oracle `TIMESTAMP(6)`，而不再依赖目标数据库的默认精度。对于精度 0，当前 MySQL、PostgreSQL、SQL Server 和 Oracle 转换器会省略精度参数；这是连接器的映射策略，并非这些数据库不支持精度 0。已有目标表不会自动调整，升级时请检查生成的 DDL 和现有列定义。

标准 `TIMESTAMP` 以 `LocalDateTime` 读取，避免 JVM 时区和公历切换日期的规范化。对于 SeaTunnel 测试使用的 DuckDB JDBC 版本（1.3.1.0），三种时间戳别名会协调 UTC Calendar 与普通时间戳接口的读取结果，以保留夏令时切换前后的原始时刻；仅当 UTC 结果落在 JVM 默认时区春季跳时产生的缺失时刻内时，才优先采用该结果。1970-01-01 之前的别名值保留原有时间戳接口的行为：这些值仍由旧接口原样读取，因此落在 JVM 默认时区 1970 年之前春季跳时缺失区间内的时刻仍会被顺移，公历 1582 年切换之前的日期仍会偏移。这部分 1970 年之前的别名值属于已知的延后处理项；[不向前兼容的更新](../../introduction/concepts/incompatible-changes.md#duckdb-时间戳-source-值)中所述的 Sink 端原始时刻修复只覆盖写入，不改变该读取路径。`table_path`、`table_list` 和 `query` 三种读取方式均适用。标准 `TIMESTAMP` 的读取错误会被报出，不再静默降级为有损的读取。

历史别名日期、1970 年之前带小数秒的值和 `infinity` 仍受驱动限制，类型化读取也不能保证这些边界值无损。在测试使用的驱动中，`getString` 返回的是 `java.sql.Timestamp` 渲染的文本，因此读取文本再解析也无法恢复原始值。

如果在 Source 查询中将时间戳投影为字符串，并在下游保持 `STRING` 类型，请先验证该转换在所用 DuckDB 版本上的结果。测试使用的引擎 v1.3.1 对 `TIMESTAMP_NS` 执行 `CAST(... AS VARCHAR)` 时，可能将小数部分的前导零输出为 NUL 字节；例如 `2024-06-15 12:34:56.000000001` 会在 `001` 前输出 6 个 NUL 字节。不能假定该转换无损。详情参见[不向前兼容的更新](../../introduction/concepts/incompatible-changes.md#duckdb-时间戳-source-值)。

DuckDB 的标量 `BIT` 和 `ENUM` 映射为 `STRING`。Catalog 未提供长度时，SeaTunnel 保留未指定的长度，不再假定 BIT 只有一个字符或 ENUM 最长为 255 个字符。通过 `CREATE TYPE` 创建的命名 ENUM 类型也适用。例如，MySQL 自动建表会为这些列使用 `LONGTEXT`。已有目标表不会自动扩容。`ENUM(...)[]` 等列表声明保留原有的回退映射。

MySQL 自动建表无法在 `LONGTEXT` 上创建使用完整列值的主键。如果 `BIT` 或 `ENUM` 列属于主键，请提前创建兼容的目标表，为主键显式选择能够容纳源数据且符合 MySQL 索引限制的有界类型，并使用 `schema_save_mode = "ERROR_WHEN_SCHEMA_NOT_EXIST"`。详情参见[不向前兼容的更新](../../introduction/concepts/incompatible-changes.md#duckdb-bit-和-enum-自动建表)。

| DuckDB 数据类型                                              | SeaTunnel 数据类型 |
|----------------------------------------------------------|----------------|
| BOOLEAN                                                  | BOOLEAN        |
| TINYINT<br/>UTINYINT                                     | TINYINT        |
| SMALLINT<br/>USMALLINT                                   | SMALLINT       |
| INTEGER<br/>UINTEGER                                     | INT            |
| BIGINT<br/>UBIGINT                                       | BIGINT         |
| HUGEINT<br/>UHUGEINT<br/>BIGNUM                          | DECIMAL(38,0)  |
| FLOAT                                                    | FLOAT          |
| DOUBLE                                                   | DOUBLE         |
| DECIMAL(x,y)(获取指定列的指定列大小.<38)                            | DECIMAL(x,y)   |
| DECIMAL(x,y)(获取指定列的指定列大小.>38)                            | DECIMAL(38,y)  |
| VARCHAR<br/>CHAR<br/>TEXT<br/>JSON<br/>UUID<br/>INTERVAL | STRING         |
| BIT<br/>ENUM                                             | STRING         |
| DATE                                                     | DATE           |
| TIME                                                     | TIME           |
| TIMESTAMP<br/>TIMESTAMP_S<br/>TIMESTAMP_MS<br/>TIMESTAMP_NS | TIMESTAMP      |
| TIMESTAMP WITH TIME ZONE                                 | TIMESTAMP_TZ   |
| BLOB                                                     | BYTES          |
| ARRAY<br/>STRUCT<br/>MAP                                 | STRING         |

JDBC 连接器读取和写入 DuckDB `TIME` 时保留微秒精度。该类型表示不带时区的本地时刻。

> 类型名识别不区分大小写，也不受 JVM 默认区域设置影响。例如，在 `tr-TR` 下，`integer` 和 `INTEGER` 均映射为 `INT`。

## 源选项

| 名称                           | 类型         | 是否必需 | 默认值             | 描述                                                                                                                                                   |
|------------------------------|------------|------|-----------------|------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                          | String     | 是    | -               | JDBC 连接的 URL。参考案例：jdbc:duckdb:/path/to/database.db                                                                                                   |
| driver                       | String     | 是    | -               | 用于连接到远程数据源的 jdbc 类名，<br/> 如果您使用 DuckDB，值为 `org.duckdb.DuckDBDriver`。                                                                                 |
| username                     | String     | 否    | -               | 连接实例用户名                                                                                                                                              |
| password                     | String     | 否    | -               | 连接实例密码                                                                                                                                               |
| query                        | String     | 否    | -               | 查询语句。`query`、`table_path`、`table_list` 三者必须配置其一                                                                                                     |
| connection_check_timeout_sec | Int        | 否    | 30              | 等待用于验证连接的数据库操作完成的时间（以秒为单位）                                                                                                                           |
| partition_column             | String     | 否    | -               | 用于并行读取时拆分数据的列，只能配置一列，且必须是[并行读取器](#并行读取器)中列出的**支持的拆分数据类型**（字符串、数字或日期）。 |
| partition_lower_bound        | String     | 否    | -               | 扫描的 partition_column 最小值，如果未设置，SeaTunnel 将查询数据库获取最小值。                                                                                                |
| partition_upper_bound        | String     | 否    | -               | 扫描的 partition_column 最大值，如果未设置，SeaTunnel 将查询数据库获取最大值。                                                                                                |
| partition_num                | Int        | 否    | 10              | 分区计数的数量，仅支持正整数。默认值为 10                                                                                                                             |
| fetch_size                   | Int        | 否    | 0               | 对于返回大量对象的查询，您可以配置<br/> 查询中使用的行获取大小来通过<br/> 减少满足选择条件所需的数据库命中次数来提高性能。<br/> 零表示使用 jdbc 默认值。                                                             |
| properties                   | Map        | 否    | -               | 附加连接配置参数，当 properties 和 URL 具有相同参数时，优先级由 <br/>驱动程序的具体实现确定。例如，在 DuckDB 中，properties 优先于 URL。                                                          |
| table_path                   | String     | 否    | -               | 表的完整路径，您可以使用此配置代替 `query`。 <br/>示例： <br/>duckdb: "main.table1" <br/>                                                                                 |
| table_list                   | Array      | 否    | -               | 要读取的表列表，您可以使用此配置代替 `table_path` 示例：```[{ table_path = "main.table1"}, {table_path = "main.table2", query = "select * id, name from main.table2"}]``` |
| where_condition              | String     | 否    | -               | 所有表/查询的通用行过滤条件，必须以 `where` 开头。例如 `where id > 100`                                                                                                    |
| split.size                   | Int        | 否    | 8096            | 表的拆分大小（行数），读取表时捕获的表被拆分为多个拆分。                                                                                                                         |
| common-options               |            | 否    | -               | 源插件通用参数，详情请参考 [Source Common Options](../common-options/source-common-options.md)                                                                                   |

## 并行读取器

JDBC 源连接器支持从表中并行读取数据。SeaTunnel 将使用某些规则来拆分表中的数据，这些数据将交给读取器进行读取。读取器的数量由 `parallelism` 选项确定。

**拆分键规则：**

1. 如果 `partition_column` 不为空，它将用于计算拆分。该列必须在 **支持的拆分数据类型** 中。
2. 如果 `partition_column` 为空，seatunnel 将从表中读取模式并获取主键和唯一索引。如果主键和唯一索引中有多个列，将使用 **支持的拆分数据类型** 中的第一列来拆分数据。例如，表有主键(nn guid, name varchar)，因为 `guid` 不在 **支持的拆分数据类型** 中，所以列 `name` 将用于拆分数据。

**支持的拆分数据类型：**
* String
* Number(int, bigint, decimal, ...)
* Date

### 与拆分相关的选项

#### split.size

一个拆分中有多少行，读取表时捕获的表被拆分为多个拆分。

#### partition_column [string]

用于拆分数据的列名。

#### partition_upper_bound [string]

扫描的 partition_column 最大值，如果未设置，SeaTunnel 将查询数据库获取最大值。

#### partition_lower_bound [string]

扫描的 partition_column 最小值，如果未设置，SeaTunnel 将查询数据库获取最小值。

#### partition_num [int]

> 不建议使用，正确的方法是通过 `split.size` 控制拆分数量

我们需要拆分成多少个拆分，仅支持正整数。默认值为 10。

## 提示

> 如果表无法拆分（例如，表没有主键或唯一索引，并且未设置 `partition_column`），它将以单一并发运行。
>
> 使用 `table_path` 替换 `query` 进行单表读取。如果您需要读取多个表，请使用 `table_list`。

## 任务示例

### 简单

> 此示例在单个并行中查询测试数据库中的 'user_events' 表并查询其所有字段。您还可以指定要查询的字段以最终输出到控制台。

```
# 定义运行时环境
env {
  parallelism = 4
  job.mode = "BATCH"
}
source{
    Jdbc {
        url = "jdbc:duckdb:/tmp/test.db"
        driver = "org.duckdb.DuckDBDriver"
        connection_check_timeout_sec = 100
        username = "duckdb"
        password = ""
        query = "select * from user_events limit 16"
    }
}

transform {
    # 如果您想了解更多关于如何配置 seatunnel 和查看转换插件的完整列表，
    # 请访问 https://seatunnel.apache.org/docs/transforms/sql
}

sink {
    Console {}
}
```

### 通过 partition_column 并行

```
env {
  parallelism = 4
  job.mode = "BATCH"
}
source {
    Jdbc {
        url = "jdbc:duckdb:/tmp/test.db"
        driver = "org.duckdb.DuckDBDriver"
        connection_check_timeout_sec = 100
        username = "duckdb"
        password = ""
        query = "select * from user_events"
        partition_column = "id"
        split.size = 10000
        # 读取开始边界
        #partition_lower_bound = ...
        # 读取结束边界
        #partition_upper_bound = ...
    }
}

sink {
  Console {}
}
```

### 通过主键或唯一索引并行

> 配置 `table_path` 将开启自动拆分，您可以配置 `split.*` 来调整拆分策略

```
env {
  parallelism = 4
  job.mode = "BATCH"
}
source {
    Jdbc {
        url = "jdbc:duckdb:/tmp/test.db"
        driver = "org.duckdb.DuckDBDriver"
        connection_check_timeout_sec = 100
        username = "duckdb"
        password = ""
        table_path = "main.user_events"
        query = "select * from main.user_events"
        split.size = 10000
    }
}

sink {
  Console {}
}
```

### 并行边界

> 指定查询的上下边界内的数据更高效，根据您配置的上下边界读取数据源更高效

```
source {
    Jdbc {
        url = "jdbc:duckdb:/tmp/test.db"
        driver = "org.duckdb.DuckDBDriver"
        connection_check_timeout_sec = 100
        username = "duckdb"
        password = ""
        # 根据需要定义查询逻辑
        query = "select * from user_events"
        partition_column = "id"
        # 读取开始边界
        partition_lower_bound = 1
        # 读取结束边界
        partition_upper_bound = 500
        partition_num = 10
        properties {
         threads=4
         memory_limit="4GB"
        }
    }
}
```

### 多表读取

***配置 `table_list` 将开启自动拆分，您可以配置 `split.*` 来调整拆分策略***

```hocon
env {
  job.mode = "BATCH"
  parallelism = 4
}
source {
  Jdbc {
    url = "jdbc:duckdb:/tmp/test.db"
    driver = "org.duckdb.DuckDBDriver"
    connection_check_timeout_sec = 100
    username = "duckdb"
    password = ""

    table_list = [
      {
        table_path = "main.table1"
      },
      {
        table_path = "main.table2"
        # 使用查询过滤行和列
        query = "select id, name from main.table2 where id > 100"
      }
    ]
    #where_condition= "where id > 100"
    #split.size = 8096
  }
}

sink {
  Console {}
}
```

### DuckLake 快照一致性

JDBC Source 的分片分别发起读取，连接器不会自动为整个作业固定 DuckLake 快照。如果批量抽取需要一致的湖表状态，应先确定一个仍保留的快照 ID，再让所有 Worker 的 Source 初始化脚本使用相同的 `SNAPSHOT_VERSION`：

```sql
ATTACH IF NOT EXISTS 'ducklake:postgres:dbname=ducklake_catalog host=metadata-host user=reader'
AS lake (METADATA_SCHEMA 'lake_meta', SNAPSHOT_VERSION 2);
```

把 `2` 替换为 `SELECT * FROM lake.snapshots()` 返回的有效快照 ID，并在作业及其重试结束前保留该快照。固定快照的 catalog 用于历史读取，写入 Sink 应使用单独的初始化脚本。参见 [DuckLake 时间旅行](https://ducklake.select/docs/stable/duckdb/usage/time_travel)。

`table_pattern` 或正则形式的 `table_path` 只搜索当前 DuckDB catalog。读取挂载 catalog 时，请通过三段式 `table_path` 或 `table_names` 显式列出表，例如 `lake.main.events`。Catalog 名称匹配不区分大小写；`main` 和 `default` 是当前 catalog 的保留别名，挂载湖时请使用其他别名。

## Changelog

<ChangeLog />
