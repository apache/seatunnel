import ChangeLog from '../changelog/connector-doris.md';

# Doris

> Doris sink 连接器

## 支持的doris版本

- 精确一次与变更数据捕获支持：`Doris version is >= 1.1.x`
- 数组类型支持：`Doris version is >= 1.2.x`
- Map 类型支持：`Doris version is 2.x`

## 引擎支持

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 主要特性

- [x] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [变更数据捕获](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [x] [定时刷新](../../introduction/concepts/connector-v2-features.md)

## 描述

用于发送数据到doris. 同时支持流模式和批模式处理.
Doris Sink连接器的内部实现是通过stream load批量缓存和导入的。

## 依赖

### 对于 Spark/Flink

> 1. 你需要下载 [jdbc driver jar package](https://mvnrepository.com/artifact/mysql/mysql-connector-java) 并添加到目录 `${SEATUNNEL_HOME}/plugins/`.

### 对于 SeaTunnel Zeta

> 1. 你需要下载 [jdbc driver jar package](https://mvnrepository.com/artifact/mysql/mysql-connector-java) 并添加到目录 `${SEATUNNEL_HOME}/lib/`.

## Sink 选项

|              Name              |  Type   | Required |           Default            |                                                                      Description                                                                       |
|--------------------------------|---------|----------|------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------|
| fenodes                        | String  | Yes      | -                            | `Doris` 集群 fenodes 地址, 格式是 `"fe_ip:fe_http_port, ..."`                                                                                                 |
| benodes                        | String  | No       | -                            | 当 `direct_to_be=true` 时使用的 `Doris` BE HTTP 地址列表，格式是 `"be_ip:be_http_port, ..."`                                                                             |
| direct_to_be                   | bool    | No       | false                        | 是否将 Stream Load 数据写入请求直接发送到 `benodes`。这是显式启用能力，不会改变默认的 FE 路径。                                                                                      |
| query-port                     | int     | No       | 9030                         | `Doris` Fenodes mysql协议查询端口                                                                                                                            |
| username                       | String  | Yes      | -                            | `Doris` 用户名                                                                                                                                            |
| password                       | String  | Yes      | -                            | `Doris` 密码                                                                                                                                             |
| database                       | String  | No       | -                            | `Doris`数据库名称 , 使用 `${database_name}` 表示上游数据库名称。未配置时使用上游表所属的数据库名。                                                                                    |
| table                          | String  | No       | -                            | `Doris` 表名,  使用 `${table_name}`  表示上游表名。未配置时使用上游表名。                                                                                                   |
| table.identifier               | String  | No       | -                            | 已弃用的表标识，建议改用 `database` 和 `table`。                                                                                                                        |
| sink.label-prefix              | String  | Yes      | -                            | stream load导入使用的标签前缀。 在2pc场景下，需要全局唯一性来保证SeaTunnel的EOS语义。                                                                                               |
| sink.enable-2pc                | bool    | No       | false                        | 是否启用两阶段提交（2pc），默认为 false。 对于两阶段提交，请参考[此处](https://doris.apache.org/docs/data-operate/transaction?_highlight=two&_highlight=phase#stream-load-2pc)。 |
| sink.visibility-timeout-ms     | long    | No       | 300000                       | 2PC stream-load 提交成功后，等待该 load 在 Doris FE 上达到 VISIBLE 状态的最大毫秒数。ABORTED 和 CANCELLED 仍视为终态失败。必须大于 0。 |
| sink.enable-delete             | bool    | No       | false                        | 是否启用删除。 该选项需要Doris表开启批量删除功能（0.15+版本默认开启），且仅支持Unique模型。 您可以在此[link](https://doris.apache.org/docs/dev/data-operate/delete/batch-delete-manual/)获得更多详细信息 |
| sink.check-interval            | int     | No       | 10000                        | 加载过程中检查异常时间间隔。                                                                                                                                        |
| sink.max-retries               | int     | No       | 3                            | 向数据库写入记录失败时的最大重试次数。                                                                                                                                   |
| sink.buffer-size               | int     | No       | 256 * 1024                   | 用于缓存stream load数据的缓冲区大小。                                                                                                                              |
| sink.buffer-count              | int     | No       | 3                            | 用于缓存stream load数据的缓冲区计数。                                                                                                                              |
| doris.batch.size               | int     | No       | 1024                         | 每次http请求写入doris的批量大小，当row达到该大小或者执行checkpoint时，缓存的数据就会写入服务器。                                                                                           |
| needs_unsupported_type_casting | boolean | No       | false                        | 是否启用不支持的类型转换，例如 Decimal64 到 Double。                                                                                                                   |
| case_sensitive                 | boolean | No       | true                         | 是否保留表名和字段名的原始大小写。当设置为 false 时，表名和字段名将被转换为小写。                                                                                        |
| sink.datetime-timezone         | string  | No       | JVM 默认时区                | 用于将 `TIMESTAMP_TZ` 值转换为 Doris `DATETIME` 列的 wall-clock 字符串的会话时区 ID（兼容 `java.time.ZoneId`，例如 `Asia/Shanghai` 或 `+08:00`）。未设置时使用 JVM 默认时区（旧行为）。请将其设置为 Doris 会话时区，以避免依赖 JVM 默认时区。未设置且表中有 `TIMESTAMP_TZ` 列时，writer 会打印一条警告，列出这些列和实际使用的 JVM 时区。 |
| schema_save_mode               | Enum    | no       | CREATE_SCHEMA_WHEN_NOT_EXIST | schema保存模式，请参考下面的`schema_save_mode`                                                                                                                   |
| data_save_mode                 | Enum    | no       | APPEND_DATA                  | 数据保存模式，请参考下面的`data_save_mode`。                                                                                                                        |
| save_mode_create_template      | string  | no       | see below                    | 见下文。                                                                                                                                                  |
| custom_sql                     | String  | no       | -                            | 当data_save_mode选择CUSTOM_PROCESSING时，需要填写CUSTOM_SQL参数。 该参数通常填写一条可以执行的SQL。 SQL将在同步任务之前执行。                                                               |
| default-database               | String  | no       | information_schema           | Doris catalog 在执行建表等 save mode 操作时，通过 `query-port` 建立 JDBC 连接所使用的数据库。                                                                                   |
| multi_table_sink_replica       | int     | no       | 1                            | 多表写入作业中每张表使用的写入器副本数，最小为 1。                                                                                                                                  |
| doris.config                   | map     | yes      | -                            | 传递给 Doris Stream Load 的数据描述参数。常用参数包括 `format`、`read_json_by_line`、`column_separator`、`line_delimiter` 和 `partitions`。                                                   |

## Redirect 行为说明

默认情况下，Doris sink 会先将 Stream Load 请求发送到 `fenodes` 指定的 FE 节点。

当 `direct_to_be=true` 时，SeaTunnel 会改为使用 `benodes` 作为 Stream Load 数据写入路径。

如果同时启用了 `sink.enable-2pc=true`：

- pre-commit 阶段的数据写入请求走 `benodes`
- 2PC 的 commit/abort 控制请求仍然走 `fenodes`

这种“数据面走 BE、控制面走 FE”的混合路径可以在保持 FE 控制路径的同时，绕过不稳定的 FE redirect 场景。

### 数据可见性等待（2PC）

2PC stream load 提交完成后，Doris 可能先报告事务为 COMMITTED，而数据尚未对查询可见（VISIBLE）。当 `sink.enable-2pc=true` 时，提交阶段会携带 stream load 标签轮询 FE 的 `get_load_state` 接口，等待 load 达到 VISIBLE 状态后才完成 checkpoint；`ABORTED` 和 `CANCELLED` 会被视为终态失败。可通过 `sink.visibility-timeout-ms` 限制该等待时长（默认 300000 毫秒）。轮询循环和底层控制类 HTTP 请求都有超时上限，FE 无响应时不会无限阻塞 checkpoint 完成。

### schema_save_mode [Enum]

在开启同步任务之前，针对现有的表结构选择不同的处理方案。
选项介绍：  
`RECREATE_SCHEMA` ：表不存在时创建，表保存时删除并重建。
`CREATE_SCHEMA_WHEN_NOT_EXIST` ：表不存在时会创建，表存在时跳过。  
`ERROR_WHEN_SCHEMA_NOT_EXIST` ：表不存在时会报错。  
`IGNORE` ：忽略对表的处理。

### data_save_mode [Enum]

在开启同步任务之前，针对目标端已有的数据选择不同的处理方案。
选项介绍：  
`DROP_DATA`： 保留数据库结构并删除数据。默认清空整个目标表。当 `doris.config.partitions` 配置了以逗号分隔的 Doris 正式分区名称时，只清空这些分区，后续 Stream Load 也只写入相同分区。多表任务中的每个目标表都必须包含这些分区；分区不存在时 Doris 会拒绝清理。不支持分区值或临时分区。
`APPEND_DATA`：保留数据库结构，保留数据。  
`CUSTOM_PROCESSING`：用户自定义处理。  
`ERROR_WHEN_DATA_EXISTS`：有数据时报错。

### save_mode_create_template

使用模板自动创建Doris表，
会根据上游数据类型和schema类型创建相应的建表语句，
默认模板可以根据情况进行修改。

默认模板：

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

如果模板中填写了自定义字段，例如添加 id 字段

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

连接器会自动从上游获取对应类型完成填充，
并从"rowtype_fields"中删除 id 字段。 该方法可用于自定义字段类型和属性的修改。

可以使用以下占位符：

- database：用于获取上游schema中的数据库。
- table_name：用于获取上游schema中的表名。
- rowtype_fields：用于获取上游schema中的所有字段，自动映射到Doris的字段描述。
- rowtype_primary_key：用于获取上游模式中的主键（可能是列表）。
- rowtype_unique_key：用于获取上游模式中的唯一键（可能是列表）。
- rowtype_duplicate_key：用于获取上游模式中的 duplicate key（仅 Doris source 提供，可能是列表）。
- comment：用于获取上游模式中的表注释。

## 数据类型映射

|   Doris 数据类型   |             SeaTunnel 数据类型              |
|----------------|-----------------------------------------|
| BOOLEAN        | BOOLEAN                                 |
| TINYINT        | TINYINT                                 |
| SMALLINT       | SMALLINT<br/>TINYINT                    |
| INT            | INT<br/>SMALLINT<br/>TINYINT            |
| BIGINT         | BIGINT<br/>INT<br/>SMALLINT<br/>TINYINT |
| LARGEINT       | BIGINT<br/>INT<br/>SMALLINT<br/>TINYINT |
| FLOAT          | FLOAT                                   |
| DOUBLE         | DOUBLE<br/>FLOAT                        |
| DECIMAL        | DECIMAL<br/>DOUBLE<br/>FLOAT            |
| DATE           | DATE                                    |
| DATETIME       | TIMESTAMP                               |
| CHAR           | STRING                                  |
| VARCHAR        | STRING                                  |
| STRING         | STRING                                  |
| ARRAY          | ARRAY                                   |
| MAP            | MAP                                     |
| JSON           | STRING                                  |
| VARIANT        | STRING                                  |
| IPV4<br/>IPV6  | STRING                                  |
| HLL            | 尚不支持                                    |
| BITMAP         | 尚不支持                                    |
| QUANTILE_STATE | 尚不支持                                    |
| STRUCT         | 尚不支持                                    |

#### 支持的导入数据格式

支持的格式包括 CSV 和 JSON。

当从 SeaTunnel `STRING` 字段写入 Doris `VARIANT` 列时，字段值需要是合法的 JSON 文档。

## 调优指南
适当增加`sink.buffer-size`和`doris.batch.size`的值可以提高写性能。

在流模式下，如果`doris.batch.size`和`checkpoint.interval`都配置为较大的值，最后到达的数据可能会有较大的延迟(延迟的时间就是检查点间隔的时间)。

这是因为最后到达的数据总量可能不会超过doris.batch.size指定的阈值。因此，在接收到数据的数据量没有超过该阈值之前只有检查点才会触发提交操作。因此，需要选择一个合适的检查点间隔。

此外，如果你通过`sink.enable-2pc=true`属性启用2pc。`sink.buffer-size`将会失去作用，只有检查点才能触发提交。

### Zeta 定时刷新

该引擎级能力仅由 Zeta 支持，Spark 和 Flink 不会注入 `FlushSignal`。在 Zeta 中，可以在 `env` 块配置 `sink.flush.interval`，使当前 Stream Load 在达到 `doris.batch.size` 之前也能定时完成。

仅当 `sink.enable-2pc=false` 时才会注册定时刷新。`sink.enable-2pc=true` 时会明确禁用该能力，因为在 checkpoint 之间完成当前 Stream Load 并开启新 Stream Load 会破坏 2PC 事务边界和精确一次保证。因此，首版定时刷新仅提供至少一次语义。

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

## `307 Temporary Redirect` 排查

如果任务报错 `HTTP/1.1 307 Temporary Redirect`，建议优先检查以下项目：

1. SeaTunnel worker 是否能够访问 Doris redirect 返回的目标 BE 地址
2. Doris FE 是否存在高负载、超时或 Full GC
3. 是否有代理、SLB、ingress 或网关改写、拦截了 redirect 路径

如果你所在的环境已经有可访问的 Doris BE HTTP 地址，可以通过配置 `benodes` 并设置 `direct_to_be=true`，绕过 FE redirect 的数据写入路径。

## 任务示例

### 简单示例

> 下面的例子描述了向Doris写入多种数据类型，用户需要在下游创建对应的表。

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

### 直连 BE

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

### 直连 BE + 2PC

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

### CDC（监听数据变更捕获）事件

> 本示例定义了一个SeaTunnel同步任务，通过FakeSource自动生成数据并发送给Doris Sink，FakeSource使用schema、score（int类型）模拟CDC数据，Doris需要创建一个名为test.e2e_table_sink的sink任务及其对应的表 。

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

### 使用 JSON 格式导入数据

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
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

### 使用 CSV 格式导入数据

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

### 大小写敏感配置

```hocon
sink {
  Doris {
    fenodes = "e2e_dorisdb:8030"
    username = root
    password = ""
    database = "Test_DB"  # 保留原始大小写
    table = "Test_Table"  # 保留原始大小写
    case_sensitive = true # 默认值，保留原始大小写
    sink.enable-2pc = "true"
    sink.label-prefix = "test_case_sensitive"
    doris.config = {
      format = "json"
      read_json_by_line = "true"
    }
  }
}
```

### 多表

> 该示例展示如何借助 `${database_name}` / `${schema_name}` / `${table_name}` 占位符，把来自不同上游表的数据按规则写入 Doris 目标表。

#### 示例一：MySQL CDC 多表写入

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

#### 示例二：JDBC 源 + schema 占位符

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

### 自定义 SQL 预处理

当 `data_save_mode = "CUSTOM_PROCESSING"` 时，`custom_sql` 中配置的 SQL 会在同步任务读取数据之前在目标
Doris 集群上执行。这样可以在连接器常规写入路径之外准备、清理或初始化目标表。此后连接器仍通过
Stream Load 写入数据。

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

### CDC 与 Schema 变更

该示例展示 MySQL-CDC 以 `schema-changes.enabled = true` 流式写入 Doris，使上游 MySQL 源的加列、
类型扩宽等 DDL 变更能同步应用到目标 Doris 表。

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

### 多表

#### 示例 1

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

#### 示例 2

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

## 常见问题

### Doris Sink 支持自动建表吗？

支持。精确行为、默认值以及 DDL 自定义入口，请以上面的 `schema_save_mode` 和
`save_mode_create_template` 小节为准。

### Doris Sink 如何实现精确一次（exactly-once）？

Doris Sink 通过 Stream Load 两阶段提交（2PC）实现 exactly-once：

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

`sink.label-prefix` 必须全局唯一，以避免重试或重启时出现 label 冲突；同一作业的多个 sub-writer 由连接器自动区分。

### 为什么出现"Label already exists"错误？

Doris 通过 Stream Load label 去重，防止重复提交。连接器会为每个 sub-writer 追加一个基于源表的稳定区分段，非 2PC label 还会包含时间戳和进程内的序号。这样多表作业的各 sub-writer 不会冲突，重启后的 writer 也能中止自己遗留的 pre-committed 事务。Doris 的默认 label 长度上限为128个字符；连接器按这个默认值约束生成的ASCII标签。连接器保留符合后缀预算的现有ASCII前缀（2PC为107字符，非2PC为92字符）；更长的ASCII前缀保留可读开头，并附加完整writer前缀（包含表和源表标识）的SHA-256摘要，不截断checkpoint或唯一性后缀。非法字符和服务器特有的Unicode标签处理保持不变。恢复时继续使用旧状态中保存的原始前缀清理事务；若它与新的活动前缀不同，还会清理活动前缀，防止升级后的第一个checkpoint完成前反复恢复时遗留预提交事务。对于经过摘要处理的标签，定位导入任务时应使用stream-load日志中的实际生成前缀。如果仍然发生冲突，可以在重启前中止未提交的事务：`CANCEL LOAD WHERE LABEL LIKE 'your-prefix%'`。

### Doris Sink 是否支持 CDC 的 DELETE 传播？

支持。设置 `sink.enable-delete = "true"` 即可将 CDC 数据源（如 MySQL CDC）的 DELETE 事件传播到 Doris。目标表必须使用 Doris 的 **Unique Key** 模型。

### Doris 列名是否区分大小写？

具体行为请以上面的大小写敏感示例为准。默认情况下（`case_sensitive = true`），连接器会保留
`database` 和 `table` 的原始大小写；设置 `case_sensitive = false` 时，两者会在到达 Doris 之前
统一转换为小写。如果上游字段名仍然与 Doris 目标 schema 对不上，应在 sink 之前（例如使用
`Rename` 转换）做字段规范化，或显式调整目标 schema，而不要依赖未经文档支持的选项。

### Doris Stream Load 使用什么数据格式？

Doris Sink 必须在 `doris.config` 中显式配置 Stream Load 的 `format`（`json` 或 `csv`）；
该项没有默认值，缺少时作业会启动失败：

```hocon
doris.config {
  format = "json"
  read_json_by_line = "true"
}
```

也支持 CSV 格式，但需要仔细配置分隔符。

## 变更日志

<ChangeLog />
