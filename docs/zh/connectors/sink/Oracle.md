import ChangeLog from '../changelog/connector-jdbc.md';

# Oracle

> JDBC Oracle Sink 连接器

## 支持这些引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

通过jdbc写入数据。支持批处理模式和流模式，支持并发写入，支持“精确一次”
语义（使用XA事务保证）。

## 依赖

### 对于 Spark/Flink 引擎

> 1. 您需要确保 [jdbc driver jar package](https://mvnrepository.com/artifact/com.oracle.database.jdbc/ojdbc8)已经添加到目录 `${SEATUNNEL_HOME}/plugins/`.

### 对于 SeaTunnel Zeta 引擎

> 1. 您需要确保 [jdbc driver jar package](https://mvnrepository.com/artifact/com.oracle.database.jdbc/ojdbc8) 已经添加到目录  `${SEATUNNEL_HOME}/lib/`.

## 主要特性

- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [x] [定时刷新](../../introduction/concepts/connector-v2-features.md)

> 使用 `XA 事务` 来保证 `精确一次`。因此仅支持支持 `XA 事务` 的数据库。可以通过设置 `is_exactly_once=true` 和 `max_retries=0` 来启用。

## 支持的数据源信息

| 数据源 |                    支持的版本                    |          驱动器          |                  网址                    |                               Maven下载链接                                |
|------------|----------------------------------------------------------|--------------------------|----------------------------------------|--------------------------------------------------------------------|
| Oracle     | 不同的依赖版本具有不同的驱动程序类。 | oracle.jdbc.OracleDriver | jdbc:oracle:thin:@datasource01:1523:xe | https://mvnrepository.com/artifact/com.oracle.database.jdbc/ojdbc8 |

## 数据库依赖关系

>请下载“Maven”对应的支持列表，并将其复制到“$SEATUNNEL_HOME/plugins/jdbc/lib/”工作目录<br/>
>例如，Oracle数据源：cp ojdbc8-xxxx.jar$SEATUNNEL_HOME/lib/<br/>
>要支持i18n字符集，请将orai18n.jar复制到$SEATUNNEL_HOME/lib/目录。

## 数据类型映射

|                                   Oracle 数据类型                                   | SeaTunnel 数据类型 |
|--------------------------------------------------------------------------------------|---------------------|
| INTEGER                                                                              | DECIMAL(38,0)       |
| FLOAT                                                                                | DECIMAL(38, 18)     |
| NUMBER(precision == 1, scale == 0)                                                   | `decimal_type_narrowing` 为 `true`（默认）时为 BOOLEAN；否则为 `DECIMAL(1, 0)` |
| NUMBER(2 <= precision <= 9, scale == 0)                                              | `decimal_type_narrowing` 为 `true`（默认）时为 INT；否则为 `DECIMAL(precision, 0)` |
| NUMBER(9 < precision <= 18, scale == 0)                                              | `decimal_type_narrowing` 为 `true`（默认）时为 BIGINT；否则为 `DECIMAL(precision, 0)` |
| NUMBER(18 < precision < 38, scale == 0)                                              | DECIMAL(precision, 0) |
| NUMBER(precision >= 38, scale == 0)                                                  | DECIMAL(38, 0)      |
| NUMBER(scale > 0)                                                                    | DECIMAL(precision, min(scale, 18)) |
| NUMBER(scale < 0)                                                                    | 规范化为 `DECIMAL(precision - scale, 0)`；启用 decimal narrowing 时为 `LONG`/`INT`/`BOOLEAN`。未指定 precision/scale 时默认按 38/18 处理。 |
| BINARY_DOUBLE                                                                        | DOUBLE              |
| BINARY_FLOAT<br/>REAL                                                                | FLOAT               |
| CHAR<br/>NCHAR<br/>NVARCHAR2<br/>VARCHAR2<br/>LONG<br/>ROWID<br/>NCLOB<br/>CLOB<br/> | STRING              |
| DATE                                                                                 | TIMESTAMP           |
| TIMESTAMP<br/>TIMESTAMP(s)                                                           | TIMESTAMP(s)        |
| TIMESTAMP WITH TIME ZONE<br/>TIMESTAMP WITH LOCAL TIME ZONE                          | TIMESTAMP_TZ        |
| BLOB<br/>RAW<br/>LONG RAW<br/>BFILE                                                  | BYTES               |

## 参数

| 名称                           |  类型   | 是否必填 |           默认值            |                                                                                                                  描述                                                                                                                   |
|------------------------------|---------|----------|------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| url                          | String  | 是      | -                            | JDBC 连接的 URL。参见示例: jdbc:oracle:thin:@datasource01:1523:xe                                                                                                                                                        |
| driver                       | String  | 是      | -                            | 用于连接远程数据源的 JDBC 类名，<br/> 如果使用 Oracle，值为 `oracle.jdbc.OracleDriver`。                                                                                                                 |
| username                     | String  | 否       | -                            | 连接实例用户名。                                                                                                                                                                                                                  |
| password                     | String  | 否       | -                            | 连接实例密码。                                                                                                                                                                                                                   |
| query                        | String  | 否       | -                            | 使用此sql将上游输入数据写入数据库。例如： `INSERT ...`,`query` 具有更高的优先级                                                                                                                                           |
| database                     | String  | 否       | -                            | 使用此 `database` 和 `table-name` 自动生成sql并接收上游输入数据写入数据库。<br/>仅当 `generate_sink_sql = true` 时用于自动生成 SQL；设置 `query` 时以 `query` 为准                                                       |
| table                        | String  | 否       | -                            | 使用数据库和此表名自动生成sql并接收上游输入数据写入数据库。<br/>仅当 `generate_sink_sql = true` 时用于自动生成 SQL；设置 `query` 时以 `query` 为准                                                           |
| primary_keys                 | Array   | 否       | -                            | 此选项用于支持以下操作，例如 `insert`, `delete`, 和 `update` 当自动生成sql.                                                                                                                                    |
| connection_check_timeout_sec | Int     | 否       | 30                           | 等待用于验证连接的数据库操作完成的时间（秒）。                                                                                                                                            |
| max_retries                  | Int     | 否       | 0                            | 提交失败的重试次数（executeBatch）                                                                                                                                                                                          |
| batch_size                   | Int     | 否       | 1000                         | 对于批量写入，当缓冲记录数达到 `batch_size` 时，数据会刷新到数据库。如果 `batch_interval_ms` 大于 0，经过指定时间也会触发刷新。                                                                  |
| batch_interval_ms            | Long    | 否       | 0                            | 写入触发的定时刷新间隔，单位毫秒。`0` 表示关闭定时刷新；大于 0 时，写入器会在每条记录写入时检查间隔，达到间隔后同步刷新。                                                                           |
| is_exactly_once              | Boolean | 否       | false                        | 是否启用精确一次语义，这将使用Xa事务。如果启用，则需要<br/>设置`xa_data_source_class_name`。                                                                                                              |
| generate_sink_sql            | Boolean | 否       | false                        | 根据要写入的数据库表生成sql语句                                                                                                                                                                        |
| xa_data_source_class_name    | String  | 否       | -                            | 数据库Driver的xa数据源类名，例如 Oracle 是 `oracle.jdbc.xa.client.OracleXADataSource`，<br/>请参阅附录了解其他数据源                                                               |
| max_commit_attempts          | Int     | 否       | 3                            | 事务提交失败的重试次数                                                                                                                                                                                          |
| transaction_timeout_sec      | Int     | 否       | -1                           | 事务打开后的超时，默认值为-1（永不超时）。请注意，设置超时可能会影响＜br/＞精确一次语义                                                                                            |
| auto_commit                  | Boolean | 否       | true                         | 默认情况下启用自动事务提交。Oracle Sink 即使配置为 `true`，实际写入时也会在内部使用手动提交，以保证失败批次的原子性并保留原始数据错误。                                                                                                                                                                                              |
| properties                   | Map     | 否       | -                            | 其他连接配置参数，当属性和URL具有相同的参数时，优先级由驱动程序的特定实现决定。例如，在MySQL中，属性优先于URL。 |
| handle_blob_as_string        | Boolean | 否       | false                        | 为 `true` 时，Oracle catalog 在映射表元数据时会将 BLOB 列读取为 STRING 而不是 BYTES。该选项不会覆盖自动生成 CREATE TABLE 语句时选择的目标列类型。仅支持 Oracle。                       |
| common-options               |         | 否       | -                            | Sink插件常用参数，请参考 [Sink Common Options](../common-options/sink-common-options.md)                                                                                                                                     |
| schema_save_mode             | Enum    | 否       | CREATE_SCHEMA_WHEN_NOT_EXIST | 在启动同步任务之前，对目标侧的现有表面结构选择不同的处理方案。                                                                                                      |
| data_save_mode               | Enum    | 否       | APPEND_DATA                  | 在启动同步任务之前，对目标端的现有数据选择不同的处理方案。                                                                                                                 |
| custom_sql                   | String  | 否       | -                            | 当data_save_mode选择CUSTOM_PROCESSING时，您应该填写CUSTOM_SQL参数。此参数通常填充可以执行的SQL。SQL将在同步任务之前执行。                                       |
| enable_upsert                | Boolean | 否       | true                         | 通过 `primary_keys` 启用 upsert，如果任务没有重复键数据，将此参数设置为 `false` 可以加快数据导入                                                                                                          |
| multi_table_sink_replica     | Int     | 否       | 1                            | 多表写入时使用的 Sink Writer 副本数量。                                                                                                          |
| oracle_insert_mode           | Enum    | 否       | CONVENTIONAL                 | Oracle 写入模式。`CONVENTIONAL` 使用普通 insert 语句；`APPEND_VALUES` 在仅插入写入时添加 Oracle `APPEND_VALUES` 提示。                                                                                                           |

### 提示

> Sink 的写入并发度由作业或管道的并行度决定。`partition_column` 是 JDBC Source
> 用于拆分读取的选项，不控制 Sink 的写入分配。

## 任务示例

### 简单的例子

>此示例定义了一个SeaTunnel同步任务，该任务通过FakeSource自动生成数据并将其发送到JDBC Sink。FakeSource总共生成16行数据（row.num=16），每行有两个字段，name（字符串类型）和age（int类型）。最终的目标表是test_table，表中也将有16行数据。在运行此作业之前，您需要在Oracle中创建测试数据库和表test_table。如果您尚未安装和部署SeaTunnel，则需要按照[安装SeaTunnel](../../getting-started/locally/deployment.md)中的说明安装和部署SeaTunnel。然后按照[快速启动SeaTunnel引擎](../../getting-started/locally/quick-start-seatunnel-engine.md)中的说明运行此作业。

```
# 定义运行环境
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
	#如果你想了解更多关于如何配置seatunnel的信息，并查看完整的源插件列表，
	#请前往https://seatunnel.apache.org/docs/connectors/source
}

transform {
	#如果你想了解更多关于如何配置seatunnel的信息，并查看转换插件的完整列表，
	#请前往https://seatunnel.apache.org/docs/transforms
}

sink {
    jdbc {
        url = "jdbc:oracle:thin:@datasource01:1523:xe"
        driver = "oracle.jdbc.OracleDriver"
        username = root
        password = 123456
        query = "INSERT INTO TEST.TEST_TABLE(NAME,AGE) VALUES(?,?)"
     }
	#如果你想了解更多关于如何配置seatunnel的信息，并查看完整的sink插件列表，
	#请前往https://seatunnel.apache.org/docs/connectors/sink
}
```

### 生成Sink SQL

>此示例不需要编写复杂的sql语句，您可以配置数据库名称表名以自动为您生成add语句

```
sink {
    Jdbc {
        url = "jdbc:oracle:thin:@datasource01:1523:xe"
        driver = "oracle.jdbc.OracleDriver"
        username = root
        password = 123456
        
        generate_sink_sql = true
        database = XE
        table = "TEST.TEST_TABLE"
    }
}
```

### 精确一次

为了准确的写入场景，我们保证一次准确

```
sink {
    jdbc {
        url = "jdbc:oracle:thin:@datasource01:1523:xe"
        driver = "oracle.jdbc.OracleDriver"
    
        max_retries = 0
        username = root
        password = 123456
        query = "INSERT INTO TEST.TEST_TABLE(NAME,AGE) VALUES(?,?)"
    
        is_exactly_once = "true"
    
        xa_data_source_class_name = "oracle.jdbc.xa.client.OracleXADataSource"
    }
}
```

### CDC（变更数据捕获）事件

>我们也支持CDC更改数据。在这种情况下，您需要配置数据库、表和主键。

```
sink {
    jdbc {
        url = "jdbc:oracle:thin:@datasource01:1523:xe"
        driver = "oracle.jdbc.OracleDriver"
        username = root
        password = 123456

        generate_sink_sql = true
        # You need to configure both database and table
        database = XE
        table = "TEST.TEST_TABLE"
        primary_keys = ["ID"]
        schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
        data_save_mode="APPEND_DATA"
    }
}
```

### 批量 + 定时刷新组合

流式作业同时设置 `batch_size` 与 `batch_interval_ms`。刷新是**写入触发的**：每条记录进入写入路径时都会检查缓冲行数和耗时，达到任一阈值就同步刷新，并没有后台调度线程。因此在空闲（没有新记录）的时段，缓冲行会一直保留到下一条记录到达或下一个 checkpoint 完成——`batch_interval_ms` 自身并不能保证严格的 wall-clock 时延边界，生产环境建议把 `batch_interval_ms` 设为几秒以上。

```hocon
sink {
  Jdbc {
    url = "jdbc:oracle:thin:@datasource01:1523:xe"
    driver = "oracle.jdbc.OracleDriver"
    username = "root"
    password = "123456"
    generate_sink_sql = true
    database = "XE"
    table = "TEST.TEST_TABLE"
    primary_keys = ["ID"]
    batch_size = 2000
    batch_interval_ms = 5000
  }
}
```

### 使用占位符的多表写入

在 `table` 中使用 `${schema_name}` 和 `${table_name}` 占位符，可以根据上游行携带的元数据把每行路由到对应的目标表。通过 `multi_table_sink_replica` 控制多表写入的 writer 副本数。

```hocon
sink {
  Jdbc {
    url = "jdbc:oracle:thin:@datasource01:1523:xe"
    driver = "oracle.jdbc.OracleDriver"
    username = "root"
    password = "123456"
    generate_sink_sql = true
    database = "XE"
    table = "${schema_name}.${table_name}_SINK"
    primary_keys = ["ID"]
    multi_table_sink_replica = 2
  }
}
```

## 变更日志

<ChangeLog />
