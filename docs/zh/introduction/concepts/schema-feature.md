# Schema 特性简介

## 为什么我们需要Schema

某些NoSQL数据库或消息队列没有严格限制schema，因此无法通过api获取schema。
这时需要定义一个schema来转换为TableSchema并获取数据。

## SchemaOptions

我们可以使用SchemaOptions定义schema, SchemaOptions包含了一些定义schema的配置。 例如：columns, primaryKey, constraintKeys。

```
schema = {
    table = "database.schema.table"
    schema_first = false
    comment = "comment"
    partition_keys = ["dt"]
    columns = [
    ...
    ]
    primaryKey {
    ...
    }
    
    constraintKeys {
    ...
    }
}
```

### table

schema所属的表标识符的表全名，包含数据库、schema、表名。 例如 `database.schema.table`、`database.table`、`table`。

### metadata_table_id

元数据 SPI（Service Provider Interface）是 SeaTunnel 引入的扩展机制，用于集中管理数据源连接配置和表结构元数据。它允许外部元数据系统管理数据源元数据，而 SeaTunnel 作业通过简单的 `metadata_table_id` 引用这些配置。

当指定此参数时，连接器将从外部元数据服务获取表结构，而不是使用手动定义 `columns`。

对于 Gravitino，`metadata_table_id` 应格式化为 `{catalog}.{database}.{table}`。例如，`mysql-catalog.test_db.users`。

> 当使用 Gravitino 作为元数据源时，Gravitino 的列类型会自动转换为 SeaTunnel 数据类型。详细的类型映射信息请参考 [Gravitino 类型映射](./gravitino-type-mapping.md)。

详见 [元数据 SPI](./metadata-spi.md)。

#### metadata_table_id 配置示例

**1. 单表配置，使用 metadata_table_id：**

```hocon
source {
  LocalFile {
    path = "/tmp/data"
    file_format_type = "json"
    schema {
      table = "db.table2"
      metadata_table_id = "mysql-catalog.test_db.table2"
    }
  }
}
```

**2. 多表配置，使用 metadata_table_id：**

```hocon
source {
  LocalFile {
    tables_configs = [
      {
        path = "/tmp/data/table1"
        file_format_type = "json"
        schema {
          table = "db.table1"
          columns = [
            { name = id, type = bigint, nullable = false },
            { name = name, type = string },
            { name = age, type = int }
          ]
        }
      },
      {
        path = "/tmp/data/table2"
        file_format_type = "json"
        schema {
          table = "db.table2"
          metadata_table_id = "mysql-catalog.test_db.table2"
        }
      }
    ]
  }
}
```

### schema_first

默认是false。

如果schema_first是true, schema会优先使用, 这意味着如果我们设置 `table = "a.b"`, `a` 会被解析为schema而不是数据库, 那么我们可以支持写入 `table = "schema.table"`.

### comment

schema所属的 CatalogTable 的注释。

### partition_keys

schema 所属的 CatalogTable 的分区字段列表。
该元数据可以配合 sink 端占位符 `${partition_keys}` 使用（例如多表同步写入 Iceberg 时按表创建分区表）。

### Columns

Columns 是用于定义模式中的列的配置列表，每列可以包含名称（name）、类型(type)、是否可空(nullable)、默认值(defaultValue)、注释（comment）字段。

```
columns = [
       {
          name = id
          type = bigint
          nullable = false
          columnLength = 20
          defaultValue = 0
          comment = "primary key id"
       }
]
```

| 字段           | 是否必须 | 默认值  |         描述         |
|:-------------|:-----|:-----|--------------------|
| name         | Yes  | -    | 列的名称               |
| type         | Yes  | -    | 列的数据类型             |
| nullable     | No   | true | 列是否可空              |
| columnLength | No   | 0    | 列的长度，当您需要定义长度时将很有用 |
| columnScale  | No   | -    | 列的精度，当您需要定义精度时将很有用 |
| defaultValue | No   | null | 列的默认值              |
| comment      | No   | null | 列的注释               |

> **反序列化 JSON 格式数据时 `defaultValue` 如何生效**
>
> 在受支持且使用 `CatalogTable` 构造 `JsonDeserializationSchema` 的普通 JSON 反序列化路径中，当 JSON 消息字段缺失或显式为 `null` 时，会应用配置的 `defaultValue`；反序列化器会将其归一化为列类型。字段存在且非空时会保留原值。配置的默认值会在缺失字段检查前应用，因此该字段不会触发 `failOnMissingField`。未配置 `defaultValue` 时，显式 `null` 仍为 `null`，缺失字段仍遵循 `failOnMissingField` 的设置。
>
> Canal、Maxwell 和 OGG CDC 的主行 image 仅为缺失字段应用 catalog 默认值；显式 `null` 会保留为真实的数据库 NULL。Canal 和 Maxwell 在重建稀疏 `old`/`before` image 时不应用默认值：显式空值保留为 `null`，省略的未变更字段从完整的 `data` image 复制。
>
> ```hocon
> schema {
>   columns = [
>     { name = "GROUPID", type = "int", nullable = false, defaultValue = 0 }
>     { name = "status", type = "string", nullable = false, defaultValue = "PENDING" }
>   ]
> }
> ```
>
> 使用上述 schema 时，JSON 消息 `{"GROUPID": 5}` 会得到 `GROUPID = 5, status = "PENDING"`，而 `{}` 会得到 `GROUPID = 0, status = "PENDING"`。
>
> 时间类型的默认值支持与列类型匹配的特殊 token：`DATE` 使用 `CURRENT_DATE`，`TIME` 使用 `CURRENT_TIME`，`TIMESTAMP` 或 `TIMESTAMP_TZ` 使用 `CURRENT_TIMESTAMP`。Token 匹配不区分大小写。仅当字段在记录中缺失时（仅普通 JSON 还包括字段显式为 `null` 的情况），才会使用 worker 的本地时钟和系统时区逐条求值；schema 或反序列化器构造时不会求值。对于 `STRING` 列，相同文本会作为字面字符串，而不是时间 token。其他字面默认值仍会转换为声明的列类型，无效的字面值仍会快速失败。
>
> 对于所有使用共享 `JsonReadStrategy` 读取 JSON 的文件 source（包括 LocalFile），只有在 `parse_partition_from_path = false` 时才支持 schema 默认值。默认值 `true` 会选择 merge-partition 路径，此路径不会应用 schema 默认值，即使文件路径中没有分区字段也一样。详见 [LocalFile `parse_partition_from_path`](../../connectors/source/LocalFile.md#parse_partition_from_path-boolean)。

#### 目前支持哪些类型

| 数据类型         | Java中的值类型                                          | 描述                                                                                                                                                                                                                                                                                                              |
|:-------------|:---------------------------------------------------|:----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| string       | `java.lang.String`                                 | 字符串                                                                                                                                                                                                                                                                                                             |
| boolean      | `java.lang.Boolean`                                | 布尔                                                                                                                                                                                                                                                                                                              |
| tinyint      | `java.lang.Byte`                                   | 常规-128 至 127 。 0 到 255 无符号*。 指定括号中的最大位数。                                                                                                                                                                                                                                                                        |
| smallint     | `java.lang.Short`                                  | 常规-32768 至 32767。 0 到 65535 无符号*。 指定括号中的最大位数。                                                                                                                                                                                                                                                                   |
| int          | `java.lang.Integer`                                | 允许从 -2,147,483,648 到 2,147,483,647 的所有数字。                                                                                                                                                                                                                                                                       |
| bigint       | `java.lang.Long`                                   | 允许 -9,223,372,036,854,775,808 和 9,223,372,036,854,775,807 之间的所有数字。                                                                                                                                                                                                                                              |
| float        | `java.lang.Float`                                  | 单精度（IEEE 754）浮点数值数据，范围从 -3.4028235E+38 到 3.4028235E+38。                                                                                                                                                                                                                                                                                |
| double       | `java.lang.Double`                                 | 双精度浮点。 处理大多数小数。                                                                                                                                                                                                                                                                                                 |
| decimal      | `java.math.BigDecimal`                             | 用户指定精度和小数位数的精确固定点数，底层由 `java.math.BigDecimal` 支持；通过括号声明精度和小数位数。                                                                                                                                                                                                                                                      |
| null         | `java.lang.Void`                                   | null                                                                                                                                                                                                                                                                                                            |
| bytes        | `byte[]`                                           | 字节。                                                                                                                                                                                                                                                                                                             |
| date         | `java.time.LocalDate`                              | 仅存储日期。从0001年1月1日到9999 年 12 月 31 日。                                                                                                                                                                                                                                                                              |
| time         | `java.time.LocalTime`                              | 仅存储时间。精度为纳秒（最多 9 位小数），底层由 `java.time.LocalTime` 支持。                                                                                                                                                                                                                                                                 |
| timestamp    | `java.time.LocalDateTime`                          | 存储不带时区的日期和时间信息，表示事件发生的本地时间。不包含任何偏移量或时区相关信息。                                                                                                                                           |
| timestamp_tz | `java.time.OffsetDateTime`                         | 存储带有 UTC 偏移量的日期和时间信息，包含本地日期时间和 UTC 偏移量。在处理多时区场景时，可以提供更精确的时间信息。                                                                                     |
| row          | `org.apache.seatunnel.api.table.type.SeaTunnelRowType` | 行类型，可以嵌套。                                                                                                                                                                                                                                                                                                       |
| map          | `java.util.Map`                                    | Map 是将键映射到值的对象。 键类型包括： `int` `string` `boolean` `tinyint` `smallint` `bigint` `float` `double` `decimal` `date` `time` `timestamp` `null` , and the value type includes `int` `string` `boolean` `tinyint` `smallint` `bigint` `float` `double` `decimal` `date` `time` `timestamp` `null` `array` `map` `row`. |
| array        | `ValueType[]`                                      | 数组是一种表示元素集合的数据类型。 元素类型包括： `int` `string` `boolean` `tinyint` `smallint` `bigint` `float` `double` `map` 以及嵌套的 `array`。                                                                                                                                                                                      |

#### 如何声明支持的类型

SeaTunnel 提供了一种简单直接的方式来声明基本类型。基本类型的关键字包括：`string`, `boolean`, `tinyint`, `smallint`, `int`, `bigint`, `float`, `double`, `date`, `time`, `timestamp`, 和 `null`。基本类型的关键字名称可以直接用作类型声明，并且SeaTunnel对类型关键字不区分大小写。 例如，如果您需要声明一个整数类型的字段，您可以简单地将字段定义为`int`或`"int"`。

> null 类型声明必须用双引号引起来, 例如：`"null"`。 这种方法有助于避免与 [HOCON](https://github.com/lightbend/config/blob/main/HOCON.md) 中表示未定义的对象的 `null` 类型混淆。

声明复杂类型（例如 **decimal**、**array**、**map** 和 **row**）时，请注意具体注意事项。
- 声明decimal类型时，需要设置精度(precision)和小数位数(scale)，类型定义遵循“decimal(precision, scale)”格式。 需要强调的是，十进制类型的声明必须用 `"` 括起来；不能像基本类型一样直接使用类型名称。例如，当声明精度为 10、小数位数为 2 的十进制字段时，您可以指定字段类型为`"decimal(10,2)"`。
- 声明array类型时，需要指定元素类型，类型定义遵循 `array<T>` 格式，其中 `T` 代表元素类型。元素类型包括`int`,`string`,`boolean`,`tinyint`,`smallint`,`bigint`,`float`,`double`、`map<K,V>` 以及嵌套的 `array<T>`。与十进制类型声明类似，它也用 `"` 括起来。例如，在声明具有整数数组的字段时，将字段类型指定为 `"array<int>"`；字符串到整数 map 的数组则为 `"array<map<string, int>>"`。
- 声明map类型时，需要指定键和值类型。map类型定义遵循`map<K,V>`格式，其中`K`表示键类型，`V`表示值类型。 `K`可以是任何基本类型和十进制类型，`V`可以是 SeaTunnel 支持的任何类型。 与之前的类型声明类似，map类型声明必须用双引号引起来。 例如，当声明一个map类型的字段时，键类型为字符串，值类型为整数，则可以将该字段声明为`"map<string, int>"`。
- 声明row类型时，需要定义一个 [HOCON](https://github.com/lightbend/config/blob/main/HOCON.md) 对象来描述字段及其类型。 字段类型可以是 SeaTunnel 支持的任何类型。 例如，当声明包含整数字段“a”和字符串字段“b”的行类型时，可以将其声明为“{a = int, b = string}”。 将定义作为字符串括在 `"` 中也是可以接受的，因此 `"{a = int, b = string}"` 相当于 `{a = int, b = string}`。由于 HOCON 与 JSON 兼容， `"{\"a\":\"int\", \"b\":\"string\"}"` 等价于 `"{a = int, b = string}"`。

以下是复杂类型声明的示例：

```hocon
schema {
  fields {
    c_decimal = "decimal(10, 2)"
    c_array = "array<int>"
    c_row = {
        c_int = int
        c_string = string
        c_row = {
            c_int = int
        }
    }
    # 在泛型中Hocon风格声明行类型
    map0 = "map<string, {c_int = int, c_string = string, c_row = {c_int = int}}>"
    # 在泛型中Json风格声明行类型
    map1 = "map<string, {\"c_int\":\"int\", \"c_string\":\"string\", \"c_row\":{\"c_int\":\"int\"}}>"
  }
}
```

### 主键（PrimaryKey）

主键是用于定义模式中主键的配置，它包含name、columnNames字段。

```
primaryKey {
    name = id
    columnNames = [id]
}
```

| 字段          | 是否必须 | 默认值 |   描述    |
|:------------|:-----|:----|---------|
| name        | 是    | -   | 主键名称    |
| columnNames | 是    | -   | 主键中的列列表 |

### 约束键（constraintKeys）

约束键是用于定义模式中约束键的配置列表，它包含constraintName，constraintType，constraintColumns字段。

```
constraintKeys = [
      {
         constraintName = "id_index"
         constraintType = INDEX_KEY
         constraintColumns = [
            {
                columnName = "id"
                sortType = ASC
            }
         ]
      },
   ]
```

| 字段                | 是否必须 | 默认值 |                                   描述                                   |
|:------------------|:-----|:----|------------------------------------------------------------------------|
| constraintName    | 是    | -   | 约束键的名称                                                                 |
| constraintType    | 是    | -   | 约束键的类型，可选值见[目前支持哪些约束类型](#目前支持哪些约束类型)。                         |
| constraintColumns | 是    | -   | 约束键中的列。每列必须包含 `columnName`。当 `constraintType` 为 `INDEX_KEY`/`UNIQUE_KEY`/`FOREIGN_KEY` 时，支持 `sortType`（ASC/DESC，默认 ASC）；当 `constraintType` 为 `VECTOR_INDEX_KEY` 时，`indexName` 为可选项；`indexType` 和 `metricType` 在 schema 解析层面为可选项，但需要创建向量索引的 connector（如 Milvus）可能要求必填。 |

#### 目前支持哪些约束类型

| 约束类型       | 描述  |
|:-----------|:----|
| INDEX_KEY  | 键   |
| UNIQUE_KEY | 唯一键 |
| FOREIGN_KEY | 外键 |
| VECTOR_INDEX_KEY | 向量索引键 |

#### VECTOR_INDEX_KEY

当 `constraintType = VECTOR_INDEX_KEY` 时，`constraintColumns` 中每一项必须包含：

- `columnName`：向量列名
- `indexName`：索引名称（可选，未指定时默认使用列名）
- `indexType`：向量索引类型（schema 解析层面可选，但需要创建向量索引的 connector 如 Milvus 要求必填）。大小写不敏感。可选值：
  - 浮点型：`FLAT`，`IVF_FLAT`，`IVF_SQ8`，`IVF_PQ`，`HNSW`，`DISKANN`，`AUTOINDEX`，`SCANN`
  - 二进制型：`BIN_FLAT`，`BIN_IVF_FLAT`
  - GPU 浮点型：`GPU_IVF_FLAT`，`GPU_IVF_PQ`，`GPU_BRUTE_FORCE`，`GPU_CAGRA`
  - 字符串型：`TRIE`
  - 标量字段：`STL_SORT`（数值类型），`INVERTED`（所有类型，JSON 除外）
  - 稀疏向量：`SPARSE_INVERTED_INDEX`，`SPARSE_WAND`
  - 大小写不敏感（如：`hnsw`，`HNSW`，`Hnsw`，均满足）
- `metricType`：距离度量类型（schema 解析层面可选，但需要创建向量索引的 connector 如 Milvus 要求必填）。大小写不敏感。可选值：
  - 浮点型：`L2`，`IP`，`COSINE`
  - 二进制型：`HAMMING`，`JACCARD`
  - 大小写不敏感（如：`cosine`，`COSINE`，`Cosine`，均满足）

示例：

```hocon
constraintKeys = [
  {
    constraintName = "vec_index"
    constraintType = VECTOR_INDEX_KEY
    constraintColumns = [
      {
        columnName = "vec"
        indexName = "idx1"
        indexType = "HNSW"
        metricType = "L2"
      }
    ]
  }
]
```

## 多表Schema

```
tables_configs = [
  {
    schema {
      table = "database.schema.table1"
      schema_first = false
      comment = "comment"
      columns = [
        ...
      ]
      primaryKey {
        ...
      }
      constraintKeys {
        ...
      }
    }
  },
  {
    schema = {
      table = "database.schema.table2"
      schema_first = false
      comment = "comment"
      columns = [
        ...
      ]
      primaryKey {
        ...
      }
      constraintKeys {
        ...
      }
    }
  }
]

```

## 如何使用schema

### 推荐

```
source {
  FakeSource {
    parallelism = 2
    plugin_output = "fake"
    row.num = 16
    schema {
        table = "FakeDatabase.FakeTable"
        columns = [
           {
              name = id
              type = bigint
              nullable = false
              defaultValue = 0
              comment = "primary key id"
           },
           {
              name = name
              type = "string"
              nullable = true
              comment = "name"
           },
           {
              name = age
              type = int
              nullable = true
              comment = "age"
           }
       ]
       primaryKey {
          name = "id"
          columnNames = [id]
       }
       constraintKeys = [
          {
             constraintName = "unique_name"
             constraintType = UNIQUE_KEY
             constraintColumns = [
                {
                    columnName = "name"
                    sortType = ASC
                }
             ]
          },
       ]
      }
    }
}
```

### 已弃用

如果你只需要定义列，你可以使用字段来定义列，这是一种简单的方式，但将来会被删除。

```
source {
  FakeSource {
    parallelism = 2
    plugin_output = "fake"
    row.num = 16
    schema = {
      fields {
        id = bigint
        c_map = "map<string, smallint>"
        c_array = "array<tinyint>"
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_decimal = "decimal(2, 1)"
        c_bytes = bytes
        c_date = date
        c_timestamp = timestamp
      }
    }
  }
}
```

## 我们什么时候应该使用它，什么时候不应该使用它

如果选项中有`schema`配置项目，则连接器可以自定义schema。 比如 `Fake` `Pulsar` `Http` 源连接器等。
