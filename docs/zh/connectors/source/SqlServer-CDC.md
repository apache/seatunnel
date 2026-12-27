import ChangeLog from '../changelog/connector-cdc-sqlserver.md';

# SQL Server CDC

> Sql Server CDC 源连接器

## 支持 SQL Server 版本

- server:2019（或更高版本，仅供参考）

## 支持的引擎

> SeaTunnel Zeta<br/>
> Flink <br/>

## 主要功能

- [ ] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [x] [支持用户定义分割](../../introduction/concepts/connector-v2-features.md)

## 描述

Sql Server CDC 连接器允许从 SqlServer 数据库读取快照数据和增量数据。本文档描述了如何设置 Sql Server CDC 连接器来对 SqlServer 数据库运行 SQL 查询。

当 `startup.mode = initial` 时，连接器会先按并行 split 读取每个被监控表的快照，然后从快照结束时记录的 LSN 切换到增量流式读取。下游应当把快照阶段视为一次性的引导数据，不要依赖它做稳态读取。

快照回补会读取各分片 LOW 与 HIGH 水位之间的 CDC 变更。HIGH 是数据库级的位置，因此其他表的变更可能推动 HIGH，
而当前表在该区间没有变更。只要完整、有效的区间读取完成，当前表没有变更时回补也会正常结束，无需额外写入该表。
超过 HIGH 的变更由后续增量阶段读取。
若 CDC 清理或捕获实例替换导致所需区间已不可读，快照分片会报错。查询、事务清理和完成通知成功后才推进读取位置。

:::tip

在通过 JDBC 元数据发现表列信息时，SeaTunnel 会按精确的 schema/table 标识符对返回结果做二次过滤，以避免混入其他表的列（部分驱动会将
`schemaPattern`/`tableNamePattern` 视为 SQL LIKE 模式匹配）。对于大小写敏感的数据库，请确保配置的标识符大小写与数据库一致。

:::

## 支持的数据源信息

| 数据源    | 支持版本                                      | 驱动                                         | Url                                                           | Maven                                                                 |
| --------- | --------------------------------------------- | -------------------------------------------- | ------------------------------------------------------------- | --------------------------------------------------------------------- |
| SqlServer | <li> server:2019（或更高版本，仅供参考）</li> | com.microsoft.sqlserver.jdbc.SQLServerDriver | jdbc:sqlserver://localhost:1433;databaseName=column_type_test | https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc |

## 需要的依赖项

### 安装 Jdbc 驱动

#### 对于 Spark/Flink 引擎

> 1. 你需要确保 [jdbc 驱动 jar 包](https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc) 已经放置在 `${SEATUNNEL_HOME}/plugins/` 目录中。

#### 对于 SeaTunnel Zeta 引擎

> 1. 你需要确保 [jdbc 驱动 jar 包](https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc) 已经放置在 `${SEATUNNEL_HOME}/lib/` 目录中。

## 数据类型映射

|                         SQLserver 数据类型                          | SeaTunnel 数据类型 |
|----------------------------------------------------------------------|---------------------|
| CHAR<br/>VARCHAR<br/>NCHAR<br/>NVARCHAR<br/>TEXT<br/>NTEXT<br/>XML   | STRING              |
| BINARY<br/>VARBINARY<br/>IMAGE                                       | BYTES               |
| INTEGER<br/>INT                                                      | INT                 |
| SMALLINT<br/>TINYINT                                                 | SMALLINT            |
| BIGINT                                                               | BIGINT              |
| FLOAT(1~24)<br/>REAL                                                 | FLOAT               |
| DOUBLE<br/>FLOAT(>24)                                                | DOUBLE              |
| NUMERIC(p,s)<br/>DECIMAL(p,s)<br/>MONEY<br/>SMALLMONEY               | DECIMAL(p, s)       |
| TIMESTAMP                                                            | BYTES               |
| DATE                                                                 | DATE                |
| TIME(s)                                                              | TIME(s)             |
| DATETIME(s)<br/>DATETIME2(s)<br/>DATETIMEOFFSET(s)<br/>SMALLDATETIME | TIMESTAMP(s)        |
| BOOLEAN<br/>BIT<br/>                                                 | BOOLEAN             |

## 数据源参数

| 名称                                           | 类型     | 是否必填 | 默认值  | 描述                                                                                                                                                                                                                                                                                                                |
| ---------------------------------------------- | -------- | -------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| username                                       | String   | 是       | -       | 连接 SQL Server 实例时使用的用户名。                                                                                                                                                                                                                                                                                |
| password                                       | String   | 是       | -       | 连接数据库服务器时使用的密码。                                                                                                                                                                                                                                                                                      |
| database-names                                 | List     | 是       | -       | 要监控的数据库名称。                                                                                                                                                                                                                                                                                                |
| table-names                                    | List     | 未配置 `table-pattern` 时必填 | - | 要监控的表，使用完整表标识：`databaseName.schemaName.tableName`。该参数与 `table-pattern` 互斥，二者只能配置一个。                                                                                                                                                                                                                                          |
| table-pattern                                  | String   | 未配置 `table-names` 时必填 | - | 要监控的表名正则表达式，需要匹配完整表标识，例如 `column_type_test\\.dbo\\..*`。该参数与 `table-names` 互斥，二者只能配置一个。                                                                                                                                                                                                                                          |
| table-names-config                             | List     | 否       | -       | 表配置列表。例如：[{"table": "db1.schema1.table1","primaryKeys": ["key1"],"snapshotSplitColumn": "key2"}]。 snapshotSplitColumn 选项必须配置为唯一键(主键或唯一索引)。 如果指定了非唯一列，该配置将被忽略，SeaTunnel 会在内部自动选择合适的拆分列。                                                                                                                                                                                                           |
| url                                            | String   | 是       | -       | 配置校验会拒绝空字符串或仅包含空白字符的值，不会去除非空白值两端的空白字符。URL 必须包含数据库，如 "jdbc:sqlserver://localhost:1433;databaseName=test"。URL 中的 SQL Server JDBC 连接属性（如 `encrypt`、`trustServerCertificate`）会传递给 CDC 连接；`debezium` 中显式配置的属性（如 `database.trustServerCertificate`）优先。 |
| startup.mode                                   | Enum     | 否       | INITIAL | SqlServer CDC 消费者的可选启动模式，有效值为 `initial`、`earliest`、`latest` 和 `timestamp`。<br/>`initial`：先读取表快照，再继续读取增量变更。<br/>`earliest`：从最早可用的 CDC LSN 开始读取。<br/>`latest`：只读取作业启动后的变更。<br/>`timestamp`：从 `startup.timestamp` 解析出的 LSN 开始读取。                                                                                                                                                                             |
| startup.timestamp                              | Long     | 否       | -       | 从指定的纪元时间戳（以毫秒为单位）开始。当 `startup.mode = timestamp` 时，该时间戳会按 `server-time-zone` 转换。<br/> **注意，当 "startup.mode" 选项使用 `'timestamp'` 时，此选项是必需的。**                                                                                                                                                            |
| stop.mode                                      | Enum     | 否       | NEVER   | SqlServer CDC 消费者的可选停止模式，有效枚举为 "never"。                                                                                                                                                                                                                                                            |
| incremental.parallelism                        | Integer  | 否       | 1       | 增量阶段中并行读取器的数量。                                                                                                                                                                                                                                                                                        |
| snapshot.split.size                            | Integer  | 否       | 8096    | 表快照的分割大小（行数），读取表快照时，捕获的表会被分割为多个分割。                                                                                                                                                                                                                                                |
| snapshot.fetch.size                            | Integer  | 否       | 1024    | 读取表快照时每次轮询的最大获取大小。                                                                                                                                                                                                                                                                                |
| server-time-zone                               | String   | 否       | JVM 系统时区 | 数据库服务器中的会话时区。未设置时，默认使用 JVM 系统时区（`ZoneId.systemDefault()`）。该参数也用于将 `startup.timestamp` 转换为 LSN。若数据库时区与 JVM 时区不同，建议显式配置。                                                                                                                                                                                                                                                   |
| connect.timeout.ms                             | Long     | 否       | 30000   | 连接器尝试连接到数据库服务器后在超时之前应该等待的最长时间，单位为毫秒。                                                                                                                                                                                                                                                        |
| connect.max-retries                            | Integer  | 否       | 3       | 连接器应该重试建立数据库服务器连接的最大重试次数。                                                                                                                                                                                                                                                                  |
| connection.pool.size                           | Integer  | 否       | 20      | 连接池大小。                                                                                                                                                                                                                                                                                                        |
| chunk-key.even-distribution.factor.upper-bound | Double   | 否       | 100     | 分块键分布因子的上界。此因子用于确定表数据是否均匀分布。如果计算的分布因子小于或等于此上界（即，(MAX(id) - MIN(id) + 1) / 行数），表分块将被优化以实现均匀分布。否则，如果分布因子较大，如果估计的分片数超过 `sample-sharding.threshold` 指定的值，表将被视为不均匀分布并使用基于采样的分片策略。默认值为 100.0。   |
| chunk-key.even-distribution.factor.lower-bound | Double   | 否       | 0.05    | 分块键分布因子的下界。此因子用于确定表数据是否均匀分布。如果计算的分布因子大于或等于此下界（即，(MAX(id) - MIN(id) + 1) / 行数），表分块将被优化以实现均匀分布。否则，如果分布因子较小，如果估计的分片数超过 `sample-sharding.threshold` 指定的值，表将被视为不均匀分布并使用基于采样的分片策略。默认值为 0.05。    |
| sample-sharding.threshold                      | Integer      | 否       | 1000    | 此配置指定了触发采样分片策略的估计分片数阈值。当分布因子超出 `chunk-key.even-distribution.factor.upper-bound` 和 `chunk-key.even-distribution.factor.lower-bound` 指定的范围，并且估计的分片数（计算为近似行数 / 分块大小）超过此阈值时，将使用采样分片策略。这可以帮助更有效地处理大型数据集。默认值为 1000 分片。 |
| inverse-sampling.rate                          | Integer      | 否       | 1000    | 采样分片策略中使用的采样率的倒数。例如，如果此值设置为 1000，则意味着在采样过程中应用 1/1000 的采样率。此选项提供了控制采样粒度的灵活性，从而影响最终的分片数量。对于非常大的数据集，首选较低的采样率时，此选项特别有用。默认值为 1000。                                                                            |
| split.allow-sampling                         | Boolean  | 否       | true    | 是否启用基于采样的分片策略。当设置为 false 时，无论预估分片数是否超过阈值，系统都将回退到非均匀分片方式（迭代查询方式）。默认值为 true。 |
| enable_concurrent_read                       | Boolean  | 否       | true    | 是否在快照阶段启用基于分片的并发读取。当设置为 false 时，source 会跳过分片分析，并以单个 split 读取整张表，适合没有索引的表。默认值为 true。 |
| exactly_once                                   | Boolean  | 否       | false   | 启用精确一次语义。                                                                                                                                                                                                                                                                                                  |
| debezium.*                                     | config   | 否       | -       | 将 Debezium 的属性传递给 Debezium Embedded Engine，用于捕获来自 SqlServer 服务器的数据变更。<br/>了解更多关于<br/>[Debezium 的 SqlServer 连接器属性](https://debezium.io/documentation/reference/1.9/connectors/sqlserver.html)                                 |
| format                                         | Enum     | 否       | DEFAULT | SqlServer CDC 的可选输出格式，有效枚举为 "DEFAULT"、"COMPATIBLE_DEBEZIUM_JSON"。                                                                                                                                                                                                                                    |
| schema-changes.enabled                         | Boolean  | 否       | false   | 模式演进默认是禁用的。当前我们只支持 `add column`、`drop column`、`rename column` 和 `modify column`。                                                                                                                                                                                                                |
| schema-changes.behavior                        | Enum     | 否       | evolve  | `schema-changes.enabled = true` 时，处理经过 `schema-changes.include` / `schema-changes.exclude` 过滤后保留的事件。值不区分大小写：`strict`、`evolve`、`ignore`。`ignore` 只丢弃纯注释事件，行结构变更会失败。目前仅在 Flink 上生效，Zeta 和 Spark 不支持。详见 [Schema 变更行为策略](../../introduction/configuration/schema-evolution.md#schema-变更行为策略)。 |
| schema-changes.include                          | List     | 否       | -       | 仅向下游发送列出的 schema change 事件类型（需 `schema-changes.enabled = true`）。为空表示全部允许。详见 [Schema change 事件过滤](#schema-change-事件过滤)。                                                                                                                                                          |
| schema-changes.exclude                          | List     | 否       | -       | 此处列出的 schema change 事件类型不会发送到下游。在 `schema-changes.include` 之后应用；冲突时 exclude 优先。详见 [Schema change 事件过滤](#schema-change-事件过滤)。                                                                                                                                                   |
| common-options                                 |          | 否       | -       | 源插件通用参数，请参考 [源通用选项](../common-options/source-common-options.md) 获取详细信息。                                                                                                                                                                                                                                     |

### 启用 Sql Server CDC

1. 检查 CDC 代理是否启用

> `EXEC xp_servicecontrol N'querystate', N'SQLServerAGENT';` <br/>
> 如果结果是运行中，证明它已经启用。否则，您需要手动启用它

2. 启用 CDC 代理

> /opt/mssql/bin/mssql-conf setup

3. 结果如下

> 1) 评估版（免费，无生产使用权，180天限制）
> 2) 开发者版（免费，无生产使用权）
> 3) 快速版（免费）
> 4) Web 版（付费）
> 5) 标准版（付费）
> 6) 企业版（付费）
> 7) 企业核心版（付费）
> 8) 我通过零售销售渠道购买了许可证，并有产品密钥要输入。

4. 在数据库级别设置 CDC
   在下面的数据库级别设置以启用 CDC。在此级别，启用 CDC 的数据库下的所有表都会自动启用 CDC

> USE TestDB; -- 替换为实际的数据库名称 <br/>
> EXEC sys.sp_cdc_enable_db;<br/>
> SELECT name, is_tracked_by_cdc  FROM sys.tables  WHERE name = 'table'; -- table 替换为您要检查的表名

5. 为 SeaTunnel 需要读取的每张表启用 CDC

> USE TestDB; -- 替换为实际的数据库名称 <br/>
> EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'full_types', @role_name = NULL, @supports_net_changes = 0;<br/>
> SELECT name, is_tracked_by_cdc FROM sys.tables WHERE name = 'full_types';

## 任务示例

### 初始读取简单示例

> 这是一个流模式 CDC，初始化读取表数据，成功读取后将进行增量读取。以下 SQL DDL 仅供参考

```
env {
  # 您可以在这里设置引擎配置
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  # 这是一个示例源插件 **仅用于测试和演示源插件功能**
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Y.sa123456"
    startup.mode="initial"
    database-names = ["column_type_test"]
    table-names = ["column_type_test.dbo.full_types"]
    url = "jdbc:sqlserver://localhost:1433;databaseName=column_type_test"
  }
}

transform {
}

sink {
  console {
    plugin_input = "customers"
  }
}
```

### 增量读取简单示例

> 这是一个增量读取，读取变更的数据进行打印

```
env {
  # 您可以在这里设置引擎配置
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  # 这是一个示例源插件 **仅用于测试和演示源插件功能**
  SqlServer-CDC {
   # 设置精确一次读取
    exactly_once=true 
    plugin_output = "customers"
    username = "sa"
    password = "Y.sa123456"
    startup.mode="latest"
    database-names = ["column_type_test"]
    table-names = ["column_type_test.dbo.full_types"]
    url = "jdbc:sqlserver://localhost:1433;databaseName=column_type_test"
  }
}

transform {
}

sink {
  console {
    plugin_input = "customers"
  }
}
```

### 支持表的自定义主键

```
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  SqlServer-CDC {
    url = "jdbc:sqlserver://localhost:1433;databaseName=column_type_test"
    username = "sa"
    password = "Y.sa123456"
    database-names = ["column_type_test"]
    
    table-names = ["column_type_test.dbo.simple_types", "column_type_test.dbo.full_types"]
    table-names-config = [
      {
        table = "column_type_test.dbo.full_types"
        primaryKeys = ["id"]
      }
    ]
  }
}

sink {
  console {
  }
}
```

### 读取多张表

在 `table-names` 中使用完整表标识。下游支持多表路由的 Sink 可以根据源表元数据，将不同源表写入不同目标表。

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Password!"
    database-names = ["column_type_test"]
    table-names = [
      "column_type_test.dbo.full_types",
      "column_type_test.dbo.full_types_2"
    ]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=column_type_test"
  }
}

sink {
  Jdbc {
    plugin_input = "customers"
    driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=column_type_test;encrypt=false"
    user = "sa"
    password = "Password!"
    generate_sink_sql = true
    database = "column_type_test"
    schema = "dbo"
    tablePrefix = "sink_"
    primary_keys = ["id"]
  }
}
```

### 从指定时间戳开始读取

当 `startup.mode = "timestamp"` 时，`startup.timestamp` 是毫秒级 Unix 时间戳。如果数据库服务器时区与 JVM
时区不同，请显式设置 `server-time-zone`。

```hocon
source {
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Password!"
    database-names = ["column_type_test"]
    table-names = ["column_type_test.dbo.full_types_custom_primary_key"]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=column_type_test"
    startup.mode = "timestamp"
    startup.timestamp = 1719820800000
    server-time-zone = "UTC"
    exactly_once = true
    table-names-config = [
      {
        table = "column_type_test.dbo.full_types_custom_primary_key"
        primaryKeys = ["id"]
      }
    ]
  }
}
```

### 心跳动作（Heartbeat action）

可以使用 `debezium.heartbeat.action.query` 选项在连接器发出心跳事件时执行一个动作。注意：SQL Server 的轮询循环
不会自行派发空闲心跳，因此该动作仅在连接器实际发出心跳时执行。该动作通过源数据库连接执行并刷新
SQL Server CDC 的 LSN 追踪；它不会固定任何消费者的保留窗口，也不能替代正确配置的 CDC 保留期与故障/延迟监控
（参见 [Microsoft CDC 清理文档](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/administer-and-monitor-change-data-capture-sql-server#cleanup-job)）。

```hocon
source {
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Password!"
    database-names = ["column_type_test"]
    table-names = ["column_type_test.dbo.full_types"]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=column_type_test"
    debezium {
      heartbeat.interval.ms = 100
      heartbeat.action.query = "INSERT INTO column_type_test.dbo.heartbeat (ts) VALUES (GETDATE())"
    }
  }
}
```

心跳查询在源数据库连接上执行，因此心跳表及相应的 INSERT 权限必须存在于源数据库中。心跳写入不会延缓基于
保留策略的 change table 清理；若作业落后超过保留期限，其所需的 LSN 区间可能已被清理，
导致可恢复的流式作业中断。

### Schema change 事件过滤

当 `schema-changes.enabled = true` 时，可通过 `schema-changes.include` / `schema-changes.exclude` 进一步
控制哪些 schema change 事件类型会被发送到下游。

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  SqlServer-CDC {
    plugin_output = "products"
    username = "sa"
    password = "Password!"
    database-names = ["schema_change_test"]
    table-names = ["schema_change_test.dbo.products"]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=schema_change_test"
    schema-changes.enabled = true
  }
}

sink {
  Jdbc {
    plugin_input = "products"
    driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=schema_change_test;encrypt=false"
    user = "sa"
    password = "Password!"
    generate_sink_sql = true
    database = "schema_change_test"
    table = "dbo.products_sink"
    batch_size = 1
    primary_keys = ["id"]
  }
}
```

使用以下 SeaTunnel 统一的规范名称：

| 规范名称         | 操作                                        |
|------------------|---------------------------------------------|
| `add.column`     | 新增列                                      |
| `drop.column`    | 删除列                                      |
| `modify.column`  | 修改列的类型/属性，列名不变                  |
| `change.column`  | 列重命名，可同时改类型                       |
| `update.columns` | 上述四种列级变更的分组别名                   |

优先级规则（确定性）：

1. 若设置了 `schema-changes.include`，则只有被包含的事件类型才有资格；
2. 然后应用 `schema-changes.exclude`；
3. 当某类型同时出现在两个列表中时，**exclude 优先**。

```hocon
source {
  SqlServer-CDC {
    # ...
    schema-changes.enabled = true
    schema-changes.include = ["add.column", "drop.column"]
    schema-changes.exclude = ["change.column"]
  }
}
```

**排除 `drop.column` 时的数据处理方式。** 对于被保留的 **NOT NULL** 列，写入 `NULL` 会被 sink 拒绝，因此对一个源端已不再供数的
NOT NULL 列排除 `drop.column` 会在 sink 端失败。

### 名称中包含特殊字符的数据库

`database-names` 列表以及 JDBC URL 中的 `databaseName` 参数必须使用与服务器上存储完全一致的标识符。当数据库名称
包含 `-` 或 `.` 等字符时，在 SQL 中需要为数据库名称加上引号，而 URL 参数则按字面值书写。连接器不会自动对数据库名称
进行 URL 编码。

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 5000
}

source {
  SqlServer-CDC {
    plugin_output = "customers"
    username = "sa"
    password = "Password!"
    database-names = ["test-db-name"]
    table-names = ["test-db-name.dbo.simple_table"]
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=test-db-name"
    exactly_once = false
  }
}

sink {
  Jdbc {
    plugin_input = "customers"
    driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    url = "jdbc:sqlserver://sqlserver-host:1433;databaseName=test-db-name;encrypt=false"
    user = "sa"
    password = "Password!"
    generate_sink_sql = true
    database = "test-db-name"
    table = "dbo.simple_table_sink"
    batch_size = 1
    primary_keys = ["id"]
  }
}
```

## 变更日志

<ChangeLog />
