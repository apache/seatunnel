import ChangeLog from '../changelog/connector-clickhouse.md';

# Clickhouse

> Clickhouse 数据连接器

## 支持引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 核心特性

- [ ] [精准一次](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)

> 当目标表引擎支持去重时，例如 `AggregatingMergeTree` 或 `ReplacingMergeTree`，Clickhouse Sink 可以通过幂等写入减少重复数据影响。这里未标记为精准一次，因为实际保证取决于目标表设计。
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [x] [定时刷新](../../introduction/concepts/connector-v2-features.md)


## 描述

用于将数据写入 Clickhouse。

## 连通性 dry-run

`--dry-run connect` 使用 sink 的连接配置检查第一个 `host`，并对 `system.tables`
执行只读元数据查询。它不会创建 writer、读取业务数据、执行 `custom_sql` 或执行任何表结构/数据保存模式。

- 当 `schema_save_mode = ERROR_WHEN_SCHEMA_NOT_EXIST` 时，目标表必须在 `system.tables`
  中可见。表不存在或不可见都会导致校验失败。
- 其他表结构保存模式允许目标表不存在。创建模式也允许数据库不存在；校验不会创建数据库或表，也不验证创建权限。
- 连接和 socket 超时最多为 10 秒，保留更短的正值配置。服务端查询超时最多为 10 秒，
  禁用重试和故障转移，不复用配置的 session。这些限制仅适用于 dry-run。
- dry-run 不支持 `clickhouse.config.custom_http_params`，因为它可以在请求中附加 SQL。
  也不支持自定义 `X-ClickHouse-Query-Id` 请求头，避免复用正在执行的查询标识。
  空用户名或密码为空的非 default 用户也会被拒绝：当前 sink 无法解析这些凭据而不回退到驱动的默认账户。
  支持密码为空的 default 用户。

校验成功仅确认元数据连接可用，不保证字段/类型兼容性、写入或 DDL 权限、
`ERROR_WHEN_DATA_EXISTS` 条件、自定义 SQL 的正确性，或 `split_mode` 下所有分片的连通性。
Clickhouse source 和 ClickhouseFile sink 的行为不变。

## 支持的数据源信息

为了使用 Clickhouse 连接器，需要以下依赖项。它们可以通过 install-plugin.sh 或从 Maven 中央存储库下载。

| 数据源        | 支持的版本     | 依赖                                                                                 |
|------------|-----------|------------------------------------------------------------------------------------|
| Clickhouse | universal | [下载](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-clickhouse) |

## 数据类型映射

下表列出 ClickHouse 写入类型。自动建表时，`ClickhouseTypeConverter.reconvert` 会把 SeaTunnel 的 `STRING`、`INT`、`BIGINT` 分别映射为 `String`、`Int32`、`Int64`。这三行列出的其余类型适用于已存在的目标列。

| SeaTunnel 数据类型 |                                                                Clickhouse 数据类型                                                                |
|----------------|-----------------------------------------------------------------------------------------------------------------------------------------------|
| STRING         | String / Int128 / UInt128 / Int256 / UInt256 / Point / Ring / Polygon MultiPolygon                                                            |
| TINYINT        | Int8                                                                                                                                          |
| SMALLINT       | Int16                                                                                                                                         |
| INT            | Int8 / UInt8 / Int16 / UInt16 / Int32                                                                                                         |
| BIGINT         | Int64 / UInt32 / UInt64 / IntervalYear / IntervalQuarter / IntervalMonth / IntervalWeek / IntervalDay / IntervalHour / IntervalMinute / IntervalSecond |
| BOOLEAN        | Bool                                                                                                                                          |
| DOUBLE         | Float64                                                                                                                                       |
| DECIMAL        | Decimal                                                                                                                                       |
| FLOAT          | Float32                                                                                                                                       |
| DATE           | Date                                                                                                                                          |
| TIMESTAMP      | DateTime64                                                                                                                                    |
| TIME           | String                                                                                                                                        |
| ARRAY          | Array                                                                                                                                         |
| MAP            | Map                                                                                                                                           |

### 带时区的时间戳

标量 `TIMESTAMP_TZ` 值可以写入已存在的 `DateTime` 和 `DateTime64` 列，包括可空列。Sink 保留输入偏移量所表示的时间点。`DateTime` 存储整秒，`DateTime64` 按目标列的精度存储小数秒。ClickHouse 使用列级别的时区，不保留每行原始的时区偏移量。

Sink 对这些字段使用显式 UTC 转换，包括更新和删除条件。包含这些字段的插入使用驱动的 SQL 批处理路径，而不是二进制输入路径。不包含这些字段的插入保持原有路径不变。

Sink 自动建表时，标量 `TIMESTAMP_TZ` 字段映射为 `DateTime64(scale, 'UTC')`。源列的 scale 必须在 0 到 9 之间。源列未指定 scale 时，Sink 使用 9。可存储的时间范围取决于所选的 `DateTime64` 精度。此映射仅适用于标量字段。

## Sink 选项

|                  名称                   |   类型    | 是否必须 |  默认值  |                                                                                        描述                                                                                        |
|---------------------------------------|---------|------|-------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| host                                  | String  | 是   | -     | `ClickHouse` 集群地址，格式为 `host:port`，支持配置多个 host，例如 `"host1:8123,host2:8123"`。 |
| database                              | String  | 是   | -     | `ClickHouse` 数据库名称。 |
| table                                 | String  | 是   | -     | 表名称。 |
| username                              | String  | 是   | -     | `ClickHouse` 用户账号。 |
| password                              | String  | 是   | -     | `ClickHouse` 用户密码。 |
| clickhouse.config                     | Map     | 否   | -     | 除了上述必填参数外，还可以指定 `clickhouse-jdbc` 支持的其他[参数](https://github.com/ClickHouse/clickhouse-jdbc/tree/master/clickhouse-client#configuration)。 |
| bulk_size                             | int     | 否   | 20000 | 每次通过 [Clickhouse-jdbc](https://github.com/ClickHouse/clickhouse-jdbc) 写入的行数。 |
| split_mode                            | Boolean | 否   | false | 仅当目标 ClickHouse 表使用 `Distributed` 引擎时生效。SeaTunnel 会拆分分布式表写入，并直接写入每个分片中 `replica_num = 1` 的分片本地表。连接器不会校验表结构：当某个分片有多个副本且需要保持一致时，分片本地表必须是复制表（例如 `ReplicatedMergeTree`），直写的数据才能同步到该分片的其它副本。`internal_replication` 只控制 `Distributed` 引擎自身的写入转发，在 `split_mode` 下不生效，也不会让直写分片本地表的数据被复制；若某个分片有多个副本但分片本地表不是复制表，请不要开启 `split_mode`；只有一个副本的分片不需要复制。 |
| sharding_key                          | String  | 否   | -     | `split_mode=true` 时用于分片算法的字段。不配置时会随机选择目标分片。 |
| primary_key                           | String  | 否   | -     | 用于处理 INSERT/UPDATE/DELETE 变更数据的主键列。多列用英文逗号分隔，例如 `id,name`。 |
| support_upsert                        | Boolean | 否   | false | 是否按 `primary_key` 查询后再写入，从而实现类似 upsert 的写入效果。 |
| allow_experimental_lightweight_delete | Boolean | 否   | false | 允许 DELETE 变更数据在 `*MergeTree` 表引擎上使用 ClickHouse lightweight delete。 |
| schema_save_mode                      | Enum    | 否   | CREATE_SCHEMA_WHEN_NOT_EXIST | 表结构保存模式，请参考下面的 `schema_save_mode`。 |
| data_save_mode                        | Enum    | 否   | APPEND_DATA | 数据保存模式，请参考下面的 `data_save_mode`。 |
| custom_sql                            | String  | 否   | -     | 当 `data_save_mode = CUSTOM_PROCESSING` 时必填。该 SQL 会在同步任务开始前执行。 |
| save_mode_create_template             | String  | 否   | 见下文 | 当表结构保存模式需要创建表时使用的建表模板。 |
| server_time_zone                      | String  | 否   | JVM 系统默认 | ClickHouse 服务器的会话时区。默认为 JVM 系统时区（`ZoneId.systemDefault()`）。 |
| multi_table_sink_replica              | Int     | 否   | 1     | 多表写入作业中每张表使用的写入器副本数。当 `multi_table_sink_replica > 1` 时，每张表由多个写入器副本并行写入。最小为 1。 |
| common-options                        |         | 否   | -     | Sink 插件通用参数，详见 [Sink 常用选项](../common-options/sink-common-options.md)。 |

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
`DROP_DATA`： 保留数据库结构并删除数据。  
`APPEND_DATA`：保留数据库结构，保留数据。  
`CUSTOM_PROCESSING`：用户自定义处理。  
`ERROR_WHEN_DATA_EXISTS`：有数据时报错。

### save_mode_create_template

使用模板自动创建 Clickhouse 表，
会根据上游数据类型和schema类型创建相应的建表语句，
默认模板可以根据情况进行修改。

默认模板：
```sql
CREATE TABLE IF NOT EXISTS  `${database}`.`${table}` (
    ${rowtype_primary_key},
    ${rowtype_fields}
) ENGINE = MergeTree()
ORDER BY (${rowtype_primary_key})
PRIMARY KEY (${rowtype_primary_key})
SETTINGS
    index_granularity = 8192
COMMENT '${comment}';
```

如果模板中填写了自定义字段，例如添加 id 字段

```sql
CREATE TABLE IF NOT EXISTS  `${database}`.`${table}` (
    id,
    ${rowtype_fields}
) ENGINE = MergeTree()
    ORDER BY (${rowtype_primary_key})
    PRIMARY KEY (${rowtype_primary_key})
    SETTINGS
    index_granularity = 8192
    COMMENT '${comment}';
```

连接器会自动从上游获取对应类型完成填充，
并从“rowtype_fields”中删除 id 字段。 该方法可用于自定义字段类型和属性的修改。

可以使用以下占位符：

- database：用于获取上游schema中的数据库。
- table：用于获取上游schema中的表名。（`table_name` 是已废弃的别名，目前仍可使用。）
- rowtype_fields：用于获取上游schema中的所有字段，自动映射到 Clickhouse 的字段描述。
- rowtype_primary_key：用于获取上游模式中的主键（可能是列表）。
- rowtype_unique_key：用于获取上游模式中的唯一键（可能是列表）。
- comment：用于获取上游模式中的表注释。

### Zeta 定时刷新

该引擎级能力仅由 Zeta 支持。可以在 `env` 块中配置 `sink.flush.interval`，使尚未达到 `bulk_size` 的缓冲数据也能定时通过 ClickHouse JDBC 写出。Spark 和 Flink 不会触发该定时刷新。

:::tip

ClickHouse 定时刷新不提供基于 2PC 的精准一次语义，ClickHouse Sink 仍为至少一次语义，失败重试或任务重启后可能重复插入数据。如果业务需要处理重复数据，应为目标表选择合适的去重引擎并使用确定性的键。

:::

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 300000
  sink.flush.interval = 5000
}

sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "seatunnel_table"
    username = "default"
    password = ""
    bulk_size = 10000
  }
}
```

## ClickhouseFile Sink

除了上面的 `Clickhouse` sink 插件外，本连接器还提供 `ClickhouseFile` sink 插件（工厂标识符为
`ClickhouseFile`）。它不通过 JDBC 逐行写入，而是把数据交给本地的 `clickhouse-local` 程序生成
ClickHouse part 文件，再将生成的文件复制（`scp` 或 `rsync`）到目标 ClickHouse 服务节点并 attach 到
目标表。对于大批量写入，这种方式通常比逐行插入快得多。

`table` 必须指向已存在的 ClickHouse `Distributed` 表。写入前，Sink 会从该表的定义中读取集群和底层本地表。

`ClickhouseFile` sink 只会读取上方 [Sink 选项](#sink-选项) 中的这些选项：`host`、`database`、`table`、
`username`、`password`、`clickhouse.config`、`sharding_key` 和 `server_time_zone`。其他 sink 选项
（如 `bulk_size`、`split_mode`、`primary_key`、`support_upsert`、`schema_save_mode`、`data_save_mode`）
不在其选项规则内，在此处不生效。该插件特有的选项如下：

| 名称                  | 类型    | 是否必须 | 默认值                               | 描述                                                                                          |
|-----------------------|---------|------|--------------------------------------|-----------------------------------------------------------------------------------------------|
| clickhouse_local_path | String  | 是   | -                                    | ClickhouseFile sink 使用的 `clickhouse-local` 程序路径。                                            |
| copy_method           | Enum    | 否   | scp                                  | 将生成的 part 文件复制到 ClickHouse 服务节点的方式，支持 `scp`、`rsync`。                              |
| compatible_mode       | Boolean | 否   | false                                | 低版本 ClickHouse 的 `clickhouse-local` 程序不支持 `--path` 参数，需要启用此模式用其他方式实现 `--path` 的功能。 |
| node_free_password    | Boolean | 否   | false                                | SeaTunnel 节点与 ClickHouse 服务节点之间是否配置了免密登录。文件传输使用 `scp`/`rsync`，因此 SeaTunnel 需要访问 ClickHouse 服务节点；已配置免密登录时设为 `true`，否则需在 `node_pass` 中配置对应节点的密码。 |
| node_pass | Array | 是 | - | 分片节点的 SSH 配置。`node_address` 使用 `system.clusters` 返回的分片主机名。每项都必须填写 `node_address` 和 `password`。`username` 默认为 `root`。使用 `root` 免密登录时，设置 `node_free_password = true` 和 `node_pass = []`。 |
| key_path              | String  | 否   | -                                    | 文件传输使用的 `rsync`/`ssh` 密钥文件路径。                                                                 |
| file_fields_delimiter | String  | 否   | `\t`                                 | ClickhouseFile 以 CSV 格式临时保存数据。如果行数据中包含该分隔符，可能导致生成的文件异常，可通过该选项更换分隔符。值必须恰好为一个字符。 |
| file_temp_path        | String  | 否   | /tmp/seatunnel/clickhouse-local/file | ClickhouseFile 本地临时文件目录。                                                                            |

### ClickhouseFile Sink 配置示例

将以下 Sink 配置与作业的 Source 一起使用。请填写集群各分片的主机名和 SSH 凭据。

```hocon
sink {
  ClickhouseFile {
    host = "localhost:8123"
    database = "default"
    table = "seatunnel_table_dist"
    username = "default"
    password = ""
    clickhouse_local_path = "/usr/local/clickhouse/clickhouse"
    copy_method = "rsync"
    node_pass = [
      { node_address = "shard1.example.com", username = "ssh_user", password = "ssh_password" }
    ]
    file_temp_path = "/tmp/seatunnel/clickhouse-local/file"
  }
}
```

## 示例配置与案例

### 如何创建一个clickhouse 同步任务

以下示例演示如何创建将随机生成的数据写入Clickhouse数据库的数据同步作业。

```bash
# Set the basic configuration of the task to be performed
env {
  parallelism = 1
  job.mode = "BATCH"
  checkpoint.interval  = 1000
}

source {
  FakeSource {
      row.num = 2
      bigint.min = 0
      bigint.max = 10000000
      split.num = 1
      split.read-interval = 300
      schema {
        fields {
          c_bigint = bigint
        }
      }
    }
}

sink {
  Clickhouse {
    host = "127.0.0.1:8123"
    database = "default"
    table = "test"
    username = "xxxxx"
    password = "xxxxx"
  }
}
```

> 小提示：
>
> 1.[SeaTunnel 部署文档](../../getting-started/locally/deployment.md). <br/>
> 2.需要在同步前提前创建要写入的表.<br/>
> 3.当写入 ClickHouse 表,无需设置其结构，因为连接器会在写入前向 ClickHouse 查询当前表的结构信息.<br/>

### Clickhouse 接收器配置

```hocon
sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "fake_all"
    username = "xxxxx"
    password = "xxxxx"
    clickhouse.config = {
      max_rows_to_read = "100"
      read_overflow_mode = "throw"
    }
  }
}
```

### 切分模式

```hocon
sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "fake_all"
    username = "xxxxx"
    password = "xxxxx"
    
    # split mode options
    split_mode = true
    sharding_key = "age"
  }
}
```

### CDC(Change data capture) Sink

处理变更数据时，需要配置 `primary_key`，这样连接器才能把 `UPDATE` 和 `DELETE` 数据对应到目标行。需要写入前按主键查询时，再配置 `support_upsert=true`。

```hocon
sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "fake_all"
    username = "xxxxx"
    password = "xxxxx"
    
    # cdc options
    primary_key = "id"
    support_upsert = true
  }
}
```

### CDC(Change data capture) for *MergeTree engine

处理 CDC 更新/删除数据时，需要配置 `primary_key`。只有目标 `*MergeTree` 表可以使用 ClickHouse lightweight delete 时，才设置 `allow_experimental_lightweight_delete=true`。

在上述配置下，接收端默认将写入连接的 `jdbcCompliant` 设为 `false`，使 JDBC 驱动保留 `DELETE FROM` 语句。
如果在 `clickhouse.config` 中显式设置了 `jdbcCompliant`，则以该值为准。设为 `true` 时，驱动可能将语句改写为 `ALTER TABLE ... DELETE`。

```hocon
sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "fake_all"
    username = "xxxxx"
    password = "xxxxx"
    
    # cdc options
    primary_key = "id"
    support_upsert = true
    allow_experimental_lightweight_delete = true
  }
}
```

### CDC 变更日志写入

当上游是变更日志类数据源（例如 MySQL CDC、PostgreSQL CDC）时，行中会包含 `INSERT`、`UPDATE_BEFORE`/`UPDATE_AFTER`
和 `DELETE` 事件。需要配置 `primary_key`，让接收端能够把 `UPDATE`、`DELETE` 行映射到正确的目标行；当目标表自身
没有去重引擎时，配合 `support_upsert = true` 可以改为查询主键后再写入。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    schema = {
      fields {
        pk_id = bigint
        name = string
        score = int
      }
    }
    rows = [
      { kind = INSERT,        fields = [1, "A",   100] }
      { kind = INSERT,        fields = [2, "B",   100] }
      { kind = INSERT,        fields = [3, "C",   100] }
      { kind = UPDATE_BEFORE, fields = [1, "A",   100] }
      { kind = UPDATE_AFTER,  fields = [1, "A_1", 100] }
      { kind = DELETE,        fields = [2, "B",   100] }
    ]
  }
}

sink {
  Clickhouse {
    host = "localhost:8123"
    database = "default"
    table = "sink_table"
    username = "default"
    password = ""
    primary_key = "pk_id"
  }
}
```

### 多表写入案例

在ClickHouse中提前创建下面两张数据表：

```
create table if not exists `default`.multi_sink_table1(
     `c_string`          String,
     `c_boolean`         Boolean,
     `c_tinyint`         Int8,
     `c_smallint`        Int16,
     `c_int`             Int32,
     `c_bigint`          Int64,
     `c_float`           Float32,
     `c_double`          Float64,
     `c_decimal`         Decimal(30, 8),
     `c_date`            Date,
     `c_time`            DateTime64,
     `c_map`             Map(String, Int32),
     `c_array`           Array(Int32)
)engine=Memory
comment '''N''-N';

create table if not exists `default`.multi_sink_table2 as `default`.multi_sink_table1;
```

然后使用的配置参考如下：

```
env {
  parallelism = 1
  job.mode = "BATCH"
  job.name = "fake_to_clickhouse_with_multi_table"
}

source {
  FakeSource {
    tables_configs = [
      {
        schema = {
          table = "multi_sink_table1"
          fields {
            c_string = string
            c_boolean = boolean
            c_tinyint = tinyint
            c_smallint = smallint
            c_int = int
            c_bigint = bigint
            c_float = float
            c_double = double
            c_decimal = "decimal(30, 8)"
            c_date = date
            c_time = timestamp
            c_map = "map<string, int>"
            c_array = "array<int>"
          }
        }
        row.num = 100
      },
      {
        schema = {
          table = "multi_sink_table2"
          fields {
            c_string = string
            c_boolean = boolean
            c_tinyint = tinyint
            c_smallint = smallint
            c_int = int
            c_bigint = bigint
            c_float = float
            c_double = double
            c_decimal = "decimal(30, 8)"
            c_date = date
            c_time = timestamp
            c_map = "map<string, int>"
            c_array = "array<int>"
          }
        }
        row.num = 100
      }
    ]
    plugin_output = "multi_sink_table"
  }
}

sink {
  Clickhouse {
    plugin_input = "multi_sink_table"
    host = "clickhouse:8123"
    database = "default"
    table = "${table_name}"
    username = "default"
    password = ""
  }
}
```

提交作业并执行成功后，我们可以看到 ClickHouse 数据表 `multi_sink_table1` 和 `multi_sink_table2` 的数据量都为100.

## 常见问题

### ClickHouse Sink 支持自动建表吗？

支持。精确的模式和当前默认行为请以上面的 `schema_save_mode` 小节为准。如果需要自定义自动建表
DDL，请使用 `save_mode_create_template`，不要在 FAQ 中再引入一套独立的 DDL 参数说法。

### 如何调优批量写入性能？

优先围绕 `bulk_size` 调优。精确的参数名和当前默认值已在上方 option 表中定义，因此吞吐调优时应以
该表为准，而不是让 FAQ 再复制一份参数说明。

### 支持哪些 ClickHouse 数据类型？

SeaTunnel 可映射到 ClickHouse 的类型包括 `Int8/16/32/64`、`UInt8/16/32/64`、`Float32/64`、`Decimal`、`String`、`FixedString`、`Date`、`DateTime`、`Array`、`Map` 及其 `Nullable` 变体。复杂嵌套类型写入前可能需要通过 Transform 做转换。

### 为什么提示"Table doesn't exist"错误？

先看上面的 `schema_save_mode` 小节。如果你的环境允许缺表时自动创建，就沿用文档中定义好的
自动建表流程；如果你的环境要求目标表必须预先存在，则显式切到更严格的模式，并在任务启动前先建表。

## 变更日志

<ChangeLog />
