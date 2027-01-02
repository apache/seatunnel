import ChangeLog from '../changelog/connector-jdbc.md';

# Sybase

> JDBC Sybase Sink 连接器

## 支持 Sybase 版本

- Adaptive Server Enterprise（ASE）15.7。自动化测试使用 ASE 15.7 和 jTDS 1.3.1，其他版本未经测试。

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

通过 JDBC 将数据写入已存在的 Sybase ASE 表。

## 需要的依赖项

### 对于 Spark/Flink 引擎

> 1. 你需要确保 [jdbc 驱动 jar 包](https://mvnrepository.com/artifact/net.sourceforge.jtds/jtds) 已经放置在 `${SEATUNNEL_HOME}/plugins/` 目录中。

### 对于 SeaTunnel Zeta 引擎

> 1. 你需要确保 [jdbc 驱动 jar 包](https://mvnrepository.com/artifact/net.sourceforge.jtds/jtds) 已经放置在 `${SEATUNNEL_HOME}/lib/` 目录中。

## 主要功能

- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)

## 支持的数据源信息

| 数据源    | 支持版本                            | 驱动                               | Url                                                | Maven                                                              |
|--------|---------------------------------|----------------------------------|----------------------------------------------------|--------------------------------------------------------------------|
| Sybase | Adaptive Server Enterprise 15.7 | net.sourceforge.jtds.jdbc.Driver | jdbc:jtds:sybase://localhost:5000/&lt;database&gt; | [下载](https://mvnrepository.com/artifact/net.sourceforge.jtds/jtds) |

## 写入行为

| 配置                                             | 行为                                                                                                 |
|------------------------------------------------|----------------------------------------------------------------------------------------------------|
| 未设置 `primary_keys`                             | 每一行都使用 `INSERT` 写入，仅适用于只有新增数据的输入。                                                                  |
| 设置 `primary_keys`，且 `enable_upsert = true`（默认） | 基于查询的 upsert：对每个主键执行 `SELECT 1 ... WHERE <主键>`，行存在则执行 `UPDATE`，不存在则执行 `INSERT`。删除事件按主键执行 `DELETE`。 |
| 设置 `primary_keys`，且 `enable_upsert = false`    | 新增、更新和删除事件分别执行普通的 `INSERT`、`UPDATE` 和 `DELETE`。插入已存在的主键会失败。                                        |

如果未设置 `primary_keys`，且上游表提供了主键或唯一键，则 Sink 会使用该键。

## 当前限制

- **并发写入同一主键可能发生冲突。** 基于查询的 upsert 不是原子操作。如果两个写入端同时处理同一主键，它们可能都查询不到该行并都执行 `INSERT`，其中一个会因主键重复而失败。请确保每个主键只由一个写入端处理。
- 目标表必须已经存在。Sybase 没有提供 Catalog，因此 `schema_save_mode`、`data_save_mode` 和自动建表均不生效。
- 不支持 `MERGE`、基于 XA 的精确一次以及表结构变更。
- 仅支持下方映射表列出的类型。不支持 BINARY、VARBINARY、IMAGE、UNICHAR、UNIVARCHAR、UNITEXT、无符号整数、BIGDATETIME、BIGTIME 和二进制 rowversion TIMESTAMP。
- TIME 值以秒级精度写入，小数秒会被舍弃。
- 标识符会加引号，并且 ASE 在默认排序规则下对象名区分大小写。上游字段名必须与列名完全一致。
- jTDS 驱动不会被打包；由于连接通过 `SELECT 1` 校验，`connection_check_timeout_sec` 对该驱动不生效。

## 数据类型映射

| SeaTunnel 数据类型 | Sybase 数据类型                                            |
|----------------|--------------------------------------------------------|
| BOOLEAN        | BIT                                                    |
| SMALLINT       | TINYINT<br/>SMALLINT                                   |
| INT            | INTEGER<br/>INT                                        |
| BIGINT         | BIGINT                                                 |
| DECIMAL(p,s)   | NUMERIC(p,s)<br/>DECIMAL(p,s)<br/>MONEY<br/>SMALLMONEY |
| FLOAT          | REAL                                                   |
| DOUBLE         | FLOAT                                                  |
| STRING         | CHAR<br/>VARCHAR<br/>NCHAR<br/>NVARCHAR<br/>TEXT       |
| DATE           | DATE                                                   |
| TIME           | TIME                                                   |
| TIMESTAMP      | DATETIME<br/>SMALLDATETIME                             |

## Sink 选项

| 名称                | 类型      | 是否必填 | 默认值   | 描述                                                                    |
|-------------------|---------|------|-------|-----------------------------------------------------------------------|
| url               | String  | 是    | -     | JDBC 连接 URL，例如 `jdbc:jtds:sybase://127.0.0.1:5000/testdb`。            |
| driver            | String  | 是    | -     | JDBC 驱动类名，使用 `net.sourceforge.jtds.jdbc.Driver`。                      |
| username          | String  | 否    | -     | Sybase 用户名。                                                           |
| password          | String  | 否    | -     | Sybase 密码。                                                            |
| generate_sink_sql | Boolean | 否    | false | 根据 `database`、`table` 和 `primary_keys` 生成写入 SQL，而不是手动提供 `query`。      |
| database          | String  | 否    | -     | 目标数据库。`generate_sink_sql = true` 时必填。                                 |
| table             | String  | 否    | -     | 目标表，包含所有者，例如 `dbo.users`。                                             |
| query             | String  | 否    | -     | 写入上游数据的自定义 SQL，不要与 `generate_sink_sql = true` 同时使用。                   |
| primary_keys      | Array   | 否    | -     | 用于 upsert、更新和删除的键列。                                                   |
| enable_upsert     | Boolean | 否    | true  | 设置 `primary_keys` 后是否使用基于查询的 upsert，参见[写入行为](#写入行为)。                  |
| batch_size        | Int     | 否    | 1000  | 触发 flush 的缓冲行数。                                                       |
| max_retries       | Int     | 否    | 0     | 批次执行失败时的重试次数。                                                         |
| common-options    |         | 否    | -     | Sink 插件通用参数，详见 [Sink 通用选项](../common-options/sink-common-options.md)。 |

其余选项请参见 [JDBC Sink](Jdbc.md)。

## 任务示例

运行以下任务前，请先创建目标表：

```sql
CREATE TABLE dbo.users (
  id int NOT NULL PRIMARY KEY,
  name varchar(100) NULL
)
```

### 简单示例

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 16
    schema = {
      fields {
        id = int
        name = string
      }
    }
  }
}

sink {
  Jdbc {
    url = "jdbc:jtds:sybase://localhost:5000/testdb"
    driver = "net.sourceforge.jtds.jdbc.Driver"
    username = "sa"
    password = "myPassword"
    generate_sink_sql = true
    database = "testdb"
    table = "dbo.users"
  }
}
```

### 按主键 Upsert 和删除

更新主键已存在的行，插入其余行，并处理删除事件。

```hocon
sink {
  Jdbc {
    url = "jdbc:jtds:sybase://localhost:5000/testdb"
    driver = "net.sourceforge.jtds.jdbc.Driver"
    username = "sa"
    password = "myPassword"
    generate_sink_sql = true
    database = "testdb"
    table = "dbo.users"
    primary_keys = ["id"]
  }
}
```

### 普通的插入、更新和删除

跳过存在性查询。仅当新增事件不会重复已有主键时使用。

```hocon
sink {
  Jdbc {
    url = "jdbc:jtds:sybase://localhost:5000/testdb"
    driver = "net.sourceforge.jtds.jdbc.Driver"
    username = "sa"
    password = "myPassword"
    generate_sink_sql = true
    database = "testdb"
    table = "dbo.users"
    primary_keys = ["id"]
    enable_upsert = false
  }
}
```

## 变更日志

<ChangeLog />
