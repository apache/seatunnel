import ChangeLog from '../changelog/connector-jdbc.md';

# Kingbase

> JDBC Kingbase 源连接器

## 支持连接器版本

- 8.6

## 支持这些引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 关键特性

- [x] [批](../../introduction/concepts/connector-v2-features.md)
- [ ] [流](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行性](../../introduction/concepts/connector-v2-features.md)
- [x] [支持用户自定义split](../../introduction/concepts/connector-v2-features.md)

## 描述

通过 JDBC 读取外部数据源数据。

## 支持的数据源信息

| 数据源 | 支持的版本 | 驱动 | 连接串 | Maven |
|--------|-----------|------|--------|-------|
| Kingbase | 8.6 | com.kingbase8.Driver | jdbc:kingbase8://localhost:54321/db_test | [下载](https://repo1.maven.org/maven2/cn/com/kingbase/kingbase8/8.6.0/kingbase8-8.6.0.jar) |

## 数据库依赖

> 请下载对应 'Maven' 的支持列表，并将其复制到 '$SEATUNNEL_HOME/plugins/jdbc/lib/' 工作目录<br/>
> 例如：cp kingbase8-8.6.0.jar $SEATUNNEL_HOME/plugins/jdbc/lib/

## 数据类型映射

| Kingbase 数据类型 | SeaTunnel 数据类型 |
|------------------|------------------|
| BOOL | BOOLEAN |
| INT2 | SHORT |
| SMALLSERIAL | SMALLINT |
| SERIAL <br/>INT4 | INT |
| INT8 <br/>BIGSERIAL | BIGINT |
| FLOAT4 | FLOAT |
| FLOAT8 | DOUBLE |
| NUMERIC | DECIMAL((获取指定列的指定列大小),<br/>(获取指定列小数点右边的位数。))) |
| BPCHAR<br/>CHARACTER<br/>VARCHAR<br/>TEXT | STRING |
| TIMESTAMP | TIMESTAMP |
| TIME | TIME |
| DATE | DATE |
| 其他数据类型 | 支持。未列出的类型遵循 PostgreSQL 的转换规则，同时支持 MySQL、Oracle、SQL Server 兼容类型（如 TINYINT、MONEY、BLOB、CLOB、DATETIME、NUMBER、DATETIME2 等） |

## 源选项

| 参数名 | 类型 | 必须 | 默认值 | 描述 |
|--------|------|------|--------|------|
| url | String | 是 | - | JDBC 连接的 URL。参考示例：jdbc:kingbase8://localhost:54321/test |
| driver | String | 是 | - | 用于连接到远程数据源的 jdbc 类名，应为 `com.kingbase8.Driver`。 |
| username | String | 否 | - | 连接实例用户名。旧配置名 `user` 仍可作为兼容写法使用。 |
| password | String | 否 | - | 连接实例密码 |
| query | String | 否 | - | 查询语句 |
| connection_check_timeout_sec | Int | 否 | 30 | 等待用于验证连接的数据库操作完成的时间（秒） |
| partition_column | String | 否 | - | 用于并行性分割的列名，支持数值类型列、字符串类型列和日期类型列。 |
| partition_lower_bound | String | 否 | - | partition_column 的最小值用于扫描，如果未设置，SeaTunnel 将查询数据库获取最小值。 |
| partition_upper_bound | String | 否 | - | partition_column 的最大值用于扫描，如果未设置，SeaTunnel 将查询数据库获取最大值。 |
| partition_num | Int | 否 | 10 | 分割数量，仅支持正整数。默认值是 10。 |
| fetch_size | Int | 否 | 0 | 对于返回大量对象的查询，您可以配置查询中使用的行提取大小，以通过减少满足选择条件所需的数据库命中次数来提高性能。零表示使用 jdbc 默认值。 |
| properties | Map | 否 | - | 额外的 JDBC 连接参数。当 `properties` 与 `url` 包含相同键时，优先级由驱动决定。 |
| use_regex                                  | Boolean    | 否    | false | 控制表路径的正则表达式匹配。当设置为true时，table_path 将被视为正则表达式模式。当设置为false或未指定时，table_path 将被视为精确路径（不进行正则匹配）。                                                                                                                            |
| table_path                                 | String     | 否    | -     | 表的完整路径，您可以使用此配置代替 `query`。<br/>示例：<br/>"testdb.table1"                                  |
| table_list                                 | Array      | 否    | -     | 要读取的表的列表，您可以使用此配置代替 `table_path`，示例如下： ```[{ table_path = "testdb.table1"}, {table_path = "testdb.table2", query = "select id, name from testdb.table2"}]```                                                         |
| where_condition                            | String     | 否    | -     | 所有表/查询的通用行过滤条件，必须以 `where` 开头。例如 `where id > 100`。                                                                                                                                                                     |
| split.size                                 | Int        | 否    | 8096  | 表的分割大小（行数），当读取表时，捕获的表会被分割成多个分片。                                                                                                                                                                                        |
| split.even-distribution.factor.lower-bound | Double     | 否    | 0.05  | 分片键分布因子的下限。该因子用于判断表数据的分布是否均匀。如果计算得到的分布因子大于或等于该下限（即，(MAX(id) - MIN(id) + 1) / 行数），则会对表的分片进行优化，以确保数据的均匀分布。反之，如果分布因子较低，则表数据将被视为分布不均匀。如果估算的分片数量超过 `sample-sharding.threshold` 所指定的值，则会采用基于采样的分片策略。默认值为 0.05。               |
| split.even-distribution.factor.upper-bound | Double     | 否    | 100   | 分片键分布因子的上限。该因子用于判断表数据的分布是否均匀。如果计算得到的分布因子小于或等于该上限（即，(MAX(id) - MIN(id) + 1) / 行数），则会对表的分片进行优化，以确保数据的均匀分布。反之，如果分布因子较大，则表数据将被视为分布不均匀，并且如果估算的分片数量超过 `sample-sharding.threshold` 所指定的值，则会采用基于采样的分片策略。默认值为 100.0。            |
| split.sample-sharding.threshold            | Int        | 否    | 1000  | 此配置指定了触发样本分片策略的估算分片数阈值。当分布因子超出由 `split.even-distribution.factor.upper-bound` 和 `split.even-distribution.factor.lower-bound` 指定的范围，并且估算的分片数量（计算方法为大致行数 / 分片大小）超过此阈值时，将使用样本分片策略。此配置有助于更高效地处理大型数据集。默认值为 1000 个分片。 |
| split.allow-sampling                       | Boolean    | 否    | true  | 是否允许对分布不均的分片键使用基于采样的分片策略。设置为 `false` 时，SeaTunnel 将回退到迭代式的不均匀分块拆分。 |
| split.inverse-sampling.rate                | Int        | 否    | 1000  | 样本分片策略中使用的采样率的倒数。例如，如果该值设置为 1000，则表示在采样过程中应用 1/1000 的采样率。此选项提供了灵活性，可以控制采样的粒度，从而影响最终的分片数量。特别适用于处理非常大的数据集，在这种情况下通常会选择较低的采样率。默认值为 1000。                                                                                   |
| compatible_mode | String | 否 | - | KingbaseES 服务端的兼容模式。当 KingbaseES 以 MySQL 兼容模式运行时，将其设为 `mysql`，连接器会使用 MySQL 风格的类型映射、行转换和 upsert 语句；不设置时保持原生 Kingbase/PostgreSQL 行为。同时接受 `compatibleMode` 作为备选键名。 |
| common-options | | 否 | - | 源插件通用参数，请参考 [源通用选项](../common-options/source-common-options.md) 详见。 |

### 提示

> 1. 如果未设置 partition_column，它将以单并发运行，如果设置了 partition_column，它将根据任务的并发度并行执行。
> 2. 当 KingbaseES 以 MySQL 兼容模式运行时，请设置 `compatible_mode = "mysql"` 以复用现有的 Kingbase 连接器配置：连接器会使用 MySQL 风格的类型映射、行转换，以及 `ON DUPLICATE KEY UPDATE` 形式的 upsert。本改动没有引入新的选项名，`compatible_mode` 原本就已存在（供其他多模式数据库使用）。
> 3. 兼容模式**只从配置读取**：**选择**兼容模式时不会建立连接，也不会探测服务端。未设置或无法识别的模式会确定性地保持原生 Kingbase/PostgreSQL 行为，而不会去“猜”一个模式，也不会在瞬时连接故障后静默降级。这一承诺只覆盖模式选择本身，连接器照常建立其正常连接：设置 `compatible_mode = "mysql"` 后，表结构发现使用 MySQL catalog，它会像原生 Kingbase catalog 一样连接数据库并读取元数据（包括查询服务端版本）。
> 4. 未设置 `compatible_mode` 的现有作业行为不变，也不会新增规划阶段的连接。已经设置 `compatible_mode = "mysql"` 的作业在本版本中行为会发生变化：MySQL 风格的转换以及 MySQL catalog 元数据会取代原生实现，升级前请予以验证。详见[不向前兼容的更新](../../introduction/concepts/incompatible-changes.md)。

## 任务示例

### 简单

```
env {
  parallelism = 2
  job.mode = "BATCH"
}

source {
  Jdbc {
    driver = "com.kingbase8.Driver"
    url = "jdbc:kingbase8://localhost:54321/db_test"
    username = "root"
    password = ""
    query = "select * from source"
  }
}

transform {
    # 如果您想了解有关如何配置 seatunnel 的更多信息并查看完整的转换插件列表，
    # 请访问 https://seatunnel.apache.org/docs/transforms/sql
}

sink {
    Console {}
}
```

### 并行

> 使用您配置的分片字段和分片数据并行读取查询表。如果您想读取整个表，可以这样做

```
source {
  Jdbc {
    driver = "com.kingbase8.Driver"
    url = "jdbc:kingbase8://localhost:54321/db_test"
    username = "root"
    password = ""
    query = "select * from source"
    # 并行分片读取字段
    partition_column = "id"
    # 分片数量
    partition_num = 10
  }
}
```

### 并行边界

> 根据您配置的上下边界读取数据源更高效

```
source {
  Jdbc {
    driver = "com.kingbase8.Driver"
    url = "jdbc:kingbase8://localhost:54321/db_test"
    username = "root"
    password = ""
    query = "select * from source"
    partition_column = "id"
    partition_num = 10
    # 读取开始边界
    partition_lower_bound = 1
    # 读取结束边界
    partition_upper_bound = 500
  }
}
```

### 使用 Schema 表名查询

> Kingbase 表名通常写成 `schema.table`。连接用户名可以使用 `username`，也可以使用兼容写法 `user`。

```
source {
  Jdbc {
    driver = "com.kingbase8.Driver"
    url = "jdbc:kingbase8://localhost:54321/test"
    user = "SYSTEM"
    password = "123456"
    query = "select * from public.e2e_table_source"
  }
}
```

## 变更日志

<ChangeLog />
