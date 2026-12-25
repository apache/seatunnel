import ChangeLog from '../changelog/connector-jdbc.md';

# PostgreSql

> JDBC PostgreSql 数据接收器

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

PostgreSQL Sink 连接器通过 JDBC 驱动将行写入 PostgreSQL 数据库。支持批处理模式和流式模式，
写入并发度由作业或管道的并行度控制，并通过 XA 事务保证精确一次语义。

当上游数据需要落到关系型数据库，并且目标表遵循下方“数据类型映射”小节中描述的标准 PostgreSQL
类型体系时，可以使用该连接器。它既可以写入固定的 `database.table`，也可以根据 schema 自动生成
`INSERT` 语句，或者使用自定义的 `query` 模板，因此既适合 CDC 场景，也适合纯批量加载场景。

## 使用依赖

### 对于 Spark/Flink 引擎

> 1. 您需要确保 [jdbc 驱动 jar 包](https://mvnrepository.com/artifact/org.postgresql/postgresql) 已放置在目录 `${SEATUNNEL_HOME}/plugins/` 中。

### 对于 SeaTunnel Zeta 引擎

> 1. 您需要确保 [jdbc 驱动 jar 包](https://mvnrepository.com/artifact/org.postgresql/postgresql) 已放置在目录 `${SEATUNNEL_HOME}/lib/` 中。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [变更数据捕获（CDC）](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [x] [定时刷新](../../introduction/concepts/connector-v2-features.md)

精确一次要求目标数据库支持 XA 事务。需要设置 `is_exactly_once=true`、
`max_retries=0`，并提供对应的 `xa_data_source_class_name`。


## 支持的数据源信息
| 数据源       |                     支持的版本                     |        驱动         |                  URL                  |                                  Maven                                   |
|--------------|-----------------------------------------------------|----------------------|---------------------------------------|--------------------------------------------------------------------------|
| PostgreSQL   | 不同的依赖版本有不同的驱动类。                     | org.postgresql.Driver | jdbc:postgresql://localhost:5432/test | [下载](https://mvnrepository.com/artifact/org.postgresql/postgresql)      |
| PostgreSQL   | 如果您想在 PostgreSQL 中处理 GEOMETRY 类型。      | org.postgresql.Driver | jdbc:postgresql://localhost:5432/test | [下载](https://mvnrepository.com/artifact/net.postgis/postgis-jdbc)     |

## 数据库依赖

> 请下载与 'Maven' 对应的支持列表，并将其复制到 '$SEATUNNEL_HOME/plugins/jdbc/lib/' 工作目录中。<br/>
> 例如 PostgreSQL 数据源：`cp postgresql-xxx.jar $SEATUNNEL_HOME/plugins/jdbc/lib/`<br/>
> 如果您想在 PostgreSQL 中处理 GEOMETRY 类型，请将 `postgresql-xxx.jar` 和 `postgis-jdbc-xxx.jar` 添加到 `$SEATUNNEL_HOME/plugins/jdbc/lib/` 中。

## 数据类型映射
|                                       PostgreSQL 数据类型                                       |                                                              SeaTunnel 数据类型                                                               |
|--------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------|
| BOOL<br/>                                                                                        | BOOLEAN                                                                                                                                        |
| _BOOL<br/>                                                                                       | ARRAY&lt;BOOLEAN&gt;                                                                                                                           |
| BYTEA<br/>                                                                                       | BYTES                                                                                                                                          |
| _BYTEA<br/>                                                                                      | 目前不支持                                                                                                                                      |
| INT2<br/>SMALLSERIAL<br/>                                                                        | SMALLINT                                                                                                                                       |
| INT4<br/>SERIAL<br/>                                                                             | INT                                                                                                                                            |
| _INT2<br/>                                                                                       | ARRAY&lt;SMALLINT&gt;                                                                                                                          |
| _INT4<br/>                                                                                       | ARRAY&lt;INT&gt;                                                                                                                               |
| INT8<br/>BIGSERIAL<br/>                                                                          | BIGINT                                                                                                                                         |
| _INT8<br/>                                                                                       | ARRAY&lt;BIGINT&gt;                                                                                                                            |
| FLOAT4<br/>                                                                                      | FLOAT                                                                                                                                          |
| _FLOAT4<br/>                                                                                     | ARRAY&lt;FLOAT&gt;                                                                                                                             |
| FLOAT8<br/>                                                                                      | DOUBLE                                                                                                                                         |
| _FLOAT8<br/>                                                                                     | ARRAY&lt;DOUBLE&gt;                                                                                                                            |
| NUMERIC(指定列的列大小>0)                                                                        | DECIMAL(指定列的列大小，获取指定列小数点右侧的数字位数)                                                                                       |
| NUMERIC(指定列的列大小<0)                                                                        | DECIMAL(38, 18)                                                                                                                                |
| BPCHAR<br/>CHARACTER<br/>VARCHAR<br/>TEXT<br/>GEOMETRY<br/>GEOGRAPHY<br/>JSON<br/>JSONB<br/>UUID | STRING                                                                                                                                         |
| _BPCHAR<br/>_CHARACTER<br/>_VARCHAR<br/>_TEXT                                                    | ARRAY&lt;STRING&gt;                                                                                                                            |
| TIMESTAMP<br/>                                                                                   | TIMESTAMP                                                                                                                                      |
| TIMESTAMPTZ(s)                                                                                   | TIMESTAMP_TZ(s)                                                                                                                                |
| TIME<br/>                                                                                        | TIME                                                                                                                                           |
| DATE<br/>                                                                                        | DATE                                                                                                                                           |
| MONEY<br/>                                                                                       | DECIMAL(30, 2)                                                                                                                                 |
| TIMETZ                                                                                           | TIME                                                                                                                                           |
| XML<br/>INET<br/>INTERVAL<br/>CIDR<br/>MACADDR<br/>MACADDR8                                      | STRING                                                                                                                                         |
| 其他用户自定义类型（JDBC 驱动报告为 `Types.OTHER`，例如枚举类型）                                  | STRING                                                                                                                                         |
| 其他未列出的数据类型                                                                             | 目前不支持                                                                                                                                    |

## 选项

| 名称                           | 类型      | 必填 |           默认            |                                                                                                                                                                                                                                                                                    描述                                                                                                                                                                                                                                                                                    |
|------------------------------|---------|------|------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                          | String  | 是   | -                            | JDBC 连接的 URL。参见示例：jdbc:postgresql://localhost:5432/test <br/> 如果您使用 json 或 jsonb 类型插入，请添加 jdbc url 字符串 `stringtype=unspecified` 选项。                                                                                                                                                                                                                                                                                                                                                                                        |
| driver                       | String  | 是   | -                            | 用于连接远程数据源的 JDBC 类名，<br/> 如果使用 PostgreSQL，则该值为 `org.postgresql.Driver`。                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| username                     | String  | 否   | -                            | 连接实例的用户名。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| password                     | String  | 否   | -                            | 连接实例的密码。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| query                        | String  | 否   | -                            | 使用此 SQL 将上游输入数据写入数据库。例如 `INSERT ...`，`query` 的优先级更高。                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| database                     | String  | 否   | -                            | 使用此 `database` 和 `table-name` 自动生成 SQL，并接收上游输入数据写入数据库。<br/>仅当 `generate_sink_sql = true` 时用于自动生成 SQL；设置 `query` 时以 `query` 为准                                                                                                                                                                                                                                                                                                                                                                                          |
| table                        | String  | 否   | -                            | 使用数据库和此表名自动生成 SQL，并接收上游输入数据写入数据库。<br/>仅当 `generate_sink_sql = true` 时用于自动生成 SQL；设置 `query` 时以 `query` 为准表参数可以填写一个不想的表的名称，最终将作为创建表的表名，并支持变量（`${table_name}`，`${schema_name}`）。替换规则： `${schema_name}` 将替换为传递给目标端的 SCHEMA 名称，`${table_name}` 将替换为传递给目标端的表名称。 |
| primary_keys                 | Array   | 否   | -                            | 此选项用于支持在自动生成 SQL 时进行 `insert`，`delete` 和 `update` 操作。                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| connection_check_timeout_sec | Int     | 否   | 30                           | 用于验证连接的数据库操作完成的等待时间（秒）。                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| max_retries                  | Int     | 否   | 0                            | 提交失败的重试次数（executeBatch）。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| batch_size                   | Int     | 否   | 1000                         | 对于批量写入，当缓冲记录的数量达到 `batch_size` 或时间达到 `checkpoint.interval`<br/>时，数据将刷新到数据库。                                                                                                                                                                                                                                                                                                                                                                                              |
| batch_interval_ms           | Long    | 否   | 0                            | 写入触发的定时刷新间隔，单位毫秒。`0` 表示关闭定时刷新；大于 0 时，写入器会在每条记录写入时检查间隔，达到间隔后同步刷新。                                                                                                    |
| is_exactly_once              | Boolean | 否   | false                        | 是否启用精确一次语义，将使用 XA 事务。如果启用，您需要<br/>设置 `xa_data_source_class_name`。                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| generate_sink_sql            | Boolean | 否   | false                        | 根据要写入的数据库表生成 SQL 语句。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| xa_data_source_class_name    | String  | 否   | -                            | 数据库驱动的 XA 数据源类名，例如，PostgreSQL 是 `org.postgresql.xa.PGXADataSource`，并<br/>请参阅附录以获取其他数据源。                                                                                                                                                                                                                                                                                                                                                                                                      |
| max_commit_attempts          | Int     | 否   | 3                            | 事务提交失败的重试次数。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| transaction_timeout_sec      | Int     | 否   | -1                           | 事务开启后的超时时间，默认值为 -1（永不超时）。注意设置超时可能会影响<br/>精确一次语义。                                                                                                                                                                                                                                                                                                                                                                                                                               |
| auto_commit                  | Boolean | 否   | true                         | 默认启用自动事务提交。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| field_ide                    | String  | 否   | -                            | 识别字段在从源到 Sink 的同步时是否需要转换。`ORIGINAL` 表示无需转换；`UPPERCASE` 表示转换为大写；`LOWERCASE` 表示转换为小写。                                                                                                                                                                                                                                                                                                                                        |
| properties                   | Map     | 否   | -                            | 附加连接配置参数，当 properties 和 URL 具有相同参数时，优先级由<br/>驱动的具体实现决定。例如，在 MySQL 中，properties 优先于 URL。                                                                                                                                                                                                                                                                                                                                    |
| common-options               |         | 否   | -                            | Sink 插件的公共参数，请参阅 [Sink 公共选项](../common-options/sink-common-options.md) 以获取详细信息。                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| schema_save_mode             | Enum    | 否   | CREATE_SCHEMA_WHEN_NOT_EXIST | 在同步任务开启之前，根据目标端现有表结构选择不同处理方案。                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| data_save_mode               | Enum      | 否   | APPEND_DATA                  | 在同步任务开启之前，根据目标端现有数据选择不同处理方案。                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| custom_sql                   | String  | 否   | -                            | 当 `data_save_mode` 选择 `CUSTOM_PROCESSING` 时，您应该填写 `CUSTOM_SQL` 参数。此参数通常填入可执行的 SQL。SQL 将在同步任务之前执行。                                                                                                                                                                                                                                                                                                                                                                        |
| enable_upsert                | Boolean | 否   | true                         | 通过主键存在启用 upsert，如果任务没有重复数据，设置此参数为 `false` 可以加快数据导入。                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| use_copy_statement           | Boolean | 否   | false                        | 直接使用 PostgreSQL `COPY <table> (...) FROM STDIN WITH CSV` 进行批量导入。该选项优先级高于常规 INSERT / UPSERT 路径；要求 JDBC 驱动连接对象提供 `getCopyAPI()`，且当前不支持 `MAP`、`ARRAY`、`ROW` 类型。                                                                                                                                                                                                                                                                                                                                            |
| update_condition_sql        | String  | 否   | -                            | 输入行必须满足该条件，才能更新具有相同主键的已存储行，例如 `:update_time > target.update_time`。需要设置 `primary_keys` 和 `enable_upsert = true`，不能与 `use_copy_statement = true` 一起使用。详见 [JDBC Sink](Jdbc.md) 页面中的 `update_condition_sql`。 |
| multi_table_sink_replica    | Int     | 否   | 1                            | 多表写入时使用的 Sink Writer 副本数量。                                                                                                  |

### table [字符串]

使用 `database` 和此 `table-name` 自动生成 SQL，并接收上游输入数据写入数据库。

仅当 `generate_sink_sql = true` 时用于自动生成 SQL；设置 `query` 时以 `query` 为准

表参数可以填写一个不想的表的名称，最终将作为创建表的表名，并支持变量（`${table_name}`，`${schema_name}`）。替换规则：`${schema_name}` 将替换为传递给目标端的 SCHEMA 名称，`${table_name}` 将替换为传递给目标端的表名称。

例如：
1. `${schema_name}.${table_name}_test`
2. `dbo.tt_${table_name}_sink`
3. `public.sink_table`

### schema_save_mode [枚举]

在同步任务开启之前，根据目标端现有表结构选择不同处理方案。  
选项介绍：  
`RECREATE_SCHEMA` ：当表不存在时将创建，保存时删除并重建。        
`CREATE_SCHEMA_WHEN_NOT_EXIST` ：当表不存在时创建，保存时跳过。        
`ERROR_WHEN_SCHEMA_NOT_EXIST` ：当表不存在时报告错误。  
`IGNORE` ：忽略对表的处理。

### data_save_mode [枚举]

在同步任务开启之前，根据目标端现有数据选择不同处理方案。  
选项介绍：  
`DROP_DATA`：保留数据库结构并删除数据。  
`APPEND_DATA`：保留数据库结构，保留数据。  
`CUSTOM_PROCESSING`：用户定义处理。  
`ERROR_WHEN_DATA_EXISTS`：当存在数据时报告错误。
### custom_sql [字符串]

当 `data_save_mode` 选择 `CUSTOM_PROCESSING` 时，您应该填写 `CUSTOM_SQL` 参数。此参数通常填入可以执行的 SQL。SQL 将在同步任务之前执行。

### 提示

> Sink 的写入并发度由作业或管道的并行度决定。`partition_column` 是 JDBC Source
> 用于拆分读取的选项，不控制 Sink 的写入分配。

## 任务示例

### 简单示例

> 此示例定义了一个 SeaTunnel 同步任务，通过 FakeSource 自动生成数据并将其发送到 JDBC Sink。FakeSource 生成总共 16 行数据（`row.num=16`），每行有两个字段，`name`（字符串类型）和 `age`（整数类型）。最终目标表 `test_table` 也将包含 16 行数据。在运行此作业之前，您需要在 PostgreSQL 中创建数据库 `test` 和表 `test_table`。如果您还未安装和部署 SeaTunnel，请按照 [安装 SeaTunnel](../../getting-started/locally/deployment.md) 中的说明进行安装和部署。然后按照 [快速开始 SeaTunnel 引擎](../../getting-started/locally/quick-start-seatunnel-engine.md) 中的说明运行此作业。

```
# Defining the runtime environment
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
  # If you would like to get more information about how to configure seatunnel and see full list of source plugins,
  # please go to https://seatunnel.apache.org/docs/connectors/source
}

transform {
  # If you would like to get more information about how to configure seatunnel and see full list of transform plugins,
    # please go to https://seatunnel.apache.org/docs/transforms
}

sink {
    jdbc {
       # if you would use json or jsonb type insert please add jdbc url stringtype=unspecified option
        url = "jdbc:postgresql://localhost:5432/test"
        driver = "org.postgresql.Driver"
        username = root
        password = 123456
        query = "insert into test_table(name,age) values(?,?)"
     }
  # If you would like to get more information about how to configure seatunnel and see full list of sink plugins,
  # please go to https://seatunnel.apache.org/docs/connectors/sink
}
```

### 生成 Sink SQL


> 此示例不需要编写复杂的 SQL 语句，您可以配置数据库名称和表名称，系统将自动为您生成添加语句。

```
sink {
    Jdbc {
        # if you would use json or jsonb type insert please add jdbc url stringtype=unspecified option
        url = "jdbc:postgresql://localhost:5432/test"
        driver = org.postgresql.Driver
        username = root
        password = 123456
        
        generate_sink_sql = true
        database = test
        table = "public.test_table"
    }
}
```

### 精确一次

> 对于精确写入场景，我们保证精确一次。

```
sink {
    jdbc {
       # if you would use json or jsonb type insert please add jdbc url stringtype=unspecified option
        url = "jdbc:postgresql://localhost:5432/test"
        driver = "org.postgresql.Driver"
    
        max_retries = 0
        username = root
        password = 123456
        query = "insert into test_table(name,age) values(?,?)"
    
        is_exactly_once = "true"
    
        xa_data_source_class_name = "org.postgresql.xa.PGXADataSource"
    }
}
```

### CDC（变更数据捕获）事件

> 我们也支持 CDC 变更数据。在这种情况下，您需要配置数据库、表和主键。

```
sink {
    jdbc {
        # if you would use json or jsonb type insert please add jdbc url stringtype=unspecified option
        url = "jdbc:postgresql://localhost:5432/test"
        driver = "org.postgresql.Driver"
        username = root
        password = 123456
        
        generate_sink_sql = true
        # You need to configure both database and table
        database = test
        table = sink_table
        primary_keys = ["id","name"]
        field_ide = UPPERCASE
    }
}
```

### 保存模式功能

```
sink {
    Jdbc {
        # if you would use json or jsonb type insert please add jdbc url stringtype=unspecified option
        url = "jdbc:postgresql://localhost:5432/test"
        driver = org.postgresql.Driver
        username = root
        password = 123456
        
        generate_sink_sql = true
        database = test
        table = "public.test_table"
        schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
        data_save_mode="APPEND_DATA"
    }
}
```

## 常见问题

### PostgreSQL Sink 什么时候会生成 `ON CONFLICT`？

只有在最终拿到了主键/唯一键信息，并且 `enable_upsert = true` 时，PostgreSQL Sink 才会生成
`INSERT ... ON CONFLICT (...) DO UPDATE`。

这个 key 可以来自两种地方：

- 你显式配置的 `primary_keys`
- 你没有显式配置时，SeaTunnel 从上游 catalog 元数据继承到的主键；如果没有主键，还会尝试第一组 unique key

如果所有字段本身都是主键，没有可更新列，PostgreSQL 会退化为
`ON CONFLICT (...) DO NOTHING`。

### 目标表没有主键时会发生什么？

如果既没有显式配置 `primary_keys`，上游元数据里也没有可继承的主键或 unique key，
PostgreSQL Sink 会退回普通 INSERT，不会生成 `ON CONFLICT`。进入这个无 key 模式后，
Sink 也不会再使用按 `RowKind` 执行 UPDATE / DELETE 的写入器，因此 CDC 输入会实质上退化为普通
INSERT batching。这时重复键是否报错，完全取决于目标表自身约束。

### `use_copy_statement` 和 `enable_upsert` 应该怎么选？

`use_copy_statement = true` 会优先进入 PostgreSQL COPY 批量导入路径，而不是常规 INSERT / UPSERT 语句。也就是说，即使同时配置了 `primary_keys` 和 `enable_upsert = true`，COPY 仍然会优先执行。

适合开启 COPY 的场景：

- 目标是 PostgreSQL
- 重点是高吞吐批量导入
- 不依赖 `ON CONFLICT` 处理重复键覆盖逻辑

不适合开启 COPY 的场景：

- 你希望通过 PostgreSQL 原生 upsert 语义处理冲突
- 你的数据包含 `MAP`、`ARRAY`、`ROW` 类型
- 当前 JDBC 驱动连接对象不提供 `getCopyAPI()`

### 如何避免重放覆盖更新的数据？

设置 `update_condition_sql`，例如 `:update_time > target.update_time`。这样 upsert 只有在条件为真时才更新已存储的行。它依赖 upsert 路径（`primary_keys` 和 `enable_upsert = true`），因此与 `use_copy_statement = true` 一起使用时会被拒绝。该条件不保护插入和删除。语法、要求以及与另一个写入同一张表的任务同时运行时的行为，详见 [JDBC Sink](Jdbc.md) 页面中的 `update_condition_sql`。

### 流式定时刷新

对于长时间运行的流式作业，可以同时设置 `batch_size` 与 `batch_interval_ms`。刷新是**写入触发的**：每条记录进入写入路径时都会检查缓冲行数和耗时，达到任一阈值就同步刷新，并没有后台调度线程。因此在空闲（没有新记录）的时段，缓冲行会一直保留到下一条记录到达或下一个 checkpoint 完成——`batch_interval_ms` 自身并不能保证严格的 wall-clock 时延边界，生产环境建议把 `batch_interval_ms` 设为几秒以上。

```hocon
env {
  parallelism = 2
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}

sink {
  Jdbc {
    url = "jdbc:postgresql://datasource01:5432/demo"
    driver = "org.postgresql.Driver"
    username = "postgres"
    password = "postgres"
    generate_sink_sql = true
    database = "demo"
    table = "public.orders_sink"
    primary_keys = ["id"]
    batch_size = 2000
    batch_interval_ms = 5000
  }
}
```

### 使用占位符的多表写入

当上游行携带表标识时，可以在 `table` 中使用 `${schema_name}` 和 `${table_name}` 占位符，把每行路由到对应的目标表。配合 `multi_table_sink_replica`，SeaTunnel 并行写入多张表。

```hocon
sink {
  Jdbc {
    url = "jdbc:postgresql://datasource01:5432/demo"
    driver = "org.postgresql.Driver"
    username = "postgres"
    password = "postgres"
    generate_sink_sql = true
    database = "demo"
    table = "${schema_name}.${table_name}_SINK"
    primary_keys = ["id"]
    multi_table_sink_replica = 2
  }
}
```

## 变更日志

<ChangeLog />
