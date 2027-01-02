import ChangeLog from '../changelog/connector-fake.md';

# FakeSource

> FakeSource 连接器

## 支持以下引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

FakeSource 是一个虚拟数据源，它根据用户定义的 schema 数据结构随机生成指定数量的行数据，主要用于类型转换、连接器新功能测试和本地管道验证等场景。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义分片](../../introduction/concepts/connector-v2-features.md)

> FakeSource 实现了 `SupportParallelism`。其 `FakeSourceSplitEnumerator` 会按 reader 以行数分块的方式生成分片，分块大小由 `split.num` 推导（每块 `ceil(row.num / split.num)` 行），因此每张表实际的 split 数量受可用行数限制，并不总是正好等于 `numReaders × split.num`（例如 `row.num = 5`、`split.num = 10`、2 个 reader 时总共只会有 10 个 split；`row.num = 0` 时没有 split）。split 通过 `assignSplit(splitId % currentParallelism, ...)` 确定性地分配给各个 reader 子任务，因此多个 reader 可以并行运行。在生成行时 reader 之间并不互相协作——虚拟数据生成不需要跨 reader 状态——split → reader 的路由集中在枚举器中完成。

## 数据源选项

| 名称                        | 类型       | 必填 | 默认值                    | 描述                                                                                                                                                                                              |
|---------------------------|---------|------|---------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| tables_configs            | list     | 否       | -                      | 定义多个 FakeSource 表，每个项都可以包含单个 FakeSource 支持的完整配置，例如独立的 schema 和 rows。`tables_configs` 与顶层 `schema` 二选一配置。 |
| schema                    | config   | 条件必填 | -                    | 定义 Schema 信息。未配置 `tables_configs` 时必填。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。 |
| auto.increment.enabled    | boolean  | 否       | false                  | 启用自动递增ID                                                                                                                                                                            |
| auto.increment.start      | long     | 否       | 1                      | 自动递增 ID 的起始值，仅在 `auto.increment.enabled` 为 `true` 时生效。 |
| rows                      | config   | 否       | -                      | 自定义输出行列表，每个并行度都会输出这组数据。详情见下文 `rows` 示例。 |
| row.num                   | int      | 否       | 5                      | 每个并行度生成的数据总行数                                                                                                                                                                        |
| split.num                 | int      | 否       | 1                      | 枚举器为每个并行度生成的分片数量                                                                                                                                                                    |
| split.read-interval       | int      | 否       | 1                      | 读取器在两个分片读取之间的间隔时间（毫秒）。 |
| map.size                  | int      | 否       | 5                      | 连接器生成的 `map` 类型的大小                                                                                                                                                                     |
| array.size                | int      | 否       | 5                      | 连接器生成的 `array` 类型的大小                                                                                                                                                                   |
| bytes.length              | int      | 否       | 5                      | 连接器生成的 `bytes` 类型的长度                                                                                                                                                                   |
| string.length             | int      | 否       | 5                      | 连接器生成的 `string` 类型的长度                                                                                                                                                                  |
| string.fake.mode          | string   | 否       | range                  | 生成字符串数据的伪数据模式，支持 `range` 和 `template`，默认为 `range`，如果配置为 `template`，用户还需配置 `string.template` 选项                                                                   |
| string.template           | list     | 否       | -                      | 连接器生成的字符串类型的模板列表，如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                             |
| tinyint.fake.mode         | string   | 否       | range                  | 生成 tinyint 数据的伪数据模式，支持 `range` 和 `template`，默认为 `range`，如果配置为 `template`，用户还需配置 `tinyint.template` 选项                                                               |
| tinyint.min               | tinyint  | 否       | 0                      | 连接器生成的 tinyint 数据的最小值                                                                                                                                                                 |
| tinyint.max               | tinyint  | 否       | 127                    | 连接器生成的 tinyint 数据的最大值                                                                                                                                                                 |
| tinyint.template          | list     | 否       | -                      | `template` 模式要求列表非空。在默认的 `range` 模式下，空列表表示按配置的范围生成数据。列表非空时，两种模式都会从中随机选取一个值。每个值都必须是非空整数，取值范围为 `-128` 到 `127`（含两端）。如果任一值为空或越界，配置校验会在生成数据前失败。 |
| smallint.fake.mode        | string   | 否       | range                  | 生成 smallint 数据的伪数据模式，支持 `range` 和 `template`，默认为 `range`，如果配置为 `template`，用户还需配置 `smallint.template` 选项                                                             |
| smallint.min              | smallint | 否       | 0                      | 连接器生成的 smallint 数据的最小值                                                                                                                                                                |
| smallint.max              | smallint | 否       | 32767                  | 连接器生成的 smallint 数据的最大值                                                                                                                                                                |
| smallint.template         | list     | 否       | -                      | `template` 模式要求列表非空。在默认的 `range` 模式下，空列表表示按配置的范围生成数据。列表非空时，两种模式都会从中随机选取一个值。每个值都必须是非空整数，取值范围为 `-32768` 到 `32767`（含两端）。如果任一值为空或越界，配置校验会在生成数据前失败。 |
| int.fake.mode             | string   | 否       | range                  | 生成 int 数据的模式，支持 `range` 和 `template`，默认为 `range`。如果配置为 `template`，还需要配置 `int.template`。 |
| int.min                   | int      | 否       | 0                      | 连接器生成的 int 数据的最小值 |
| int.max                   | int      | 否       | 0x7fffffff             | 连接器生成的 int 数据的最大值 |
| int.template              | list     | 否       | -                      | 连接器生成的 int 类型的模板列表，如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                             |
| bigint.fake.mode          | string   | 否       | range                  | 生成 bigint 数据的伪数据模式，支持 `range` 和 `template`，默认为 `range`，如果配置为 `template`，用户还需配置 `bigint.template` 选项                                                                 |
| bigint.min                | bigint   | 否       | 0                      | 连接器生成的 bigint 数据的最小值                                                                                                                                                                  |
| bigint.max                | bigint   | 否       | 0x7fffffffffffffff     | 连接器生成的 bigint 数据的最大值                                                                                                                                                                  |
| bigint.template           | list     | 否       | -                      | 连接器生成的 bigint 类型的模板列表，如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                         |
| float.fake.mode           | string   | 否       | range                  | 生成 float 数据的伪数据模式，支持 `range` 和 `template`，默认为 `range`，如果配置为 `template`，用户还需配置 `float.template` 选项                                                                   |
| float.min                 | float    | 否       | 0                      | 连接器生成的 float 数据的最小值                                                                                                                                                                   |
| float.max                 | float    | 否       | 0x1.fffffeP+127        | 连接器生成的 float 数据的最大值                                                                                                                                                                   |
| float.template            | list     | 否       | -                      | 连接器生成的 float 类型的模板列表，如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                           |
| double.fake.mode          | string   | 否       | range                  | 生成 double 数据的伪数据模式，支持 `range` 和 `template`，默认为 `range`，如果配置为 `template`，用户还需配置 `double.template` 选项                                                                 |
| double.min                | double   | 否       | 0                      | 连接器生成的 double 数据的最小值                                                                                                                                                                  |
| double.max                | double   | 否       | 0x1.fffffffffffffP+1023 | 连接器生成的 double 数据的最大值                                                                                                                                                                  |
| double.template           | list     | 否       | -                      | 连接器生成的 double 类型的模板列表，如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                         |
| date.year.template        | list     | 否       | -                      | 日期年份的模板列表（如 `yyyy`），如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                              |
| date.month.template       | list     | 否       | -                      | 日期月份的模板列表（如 `MM`），如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                |
| date.day.template         | list     | 否       | -                      | 日期天数的模板列表（如 `dd`），如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                |
| time.hour.template        | list     | 否       | -                      | 时间小时的模板列表（如 `HH`），如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                |
| time.minute.template      | list     | 否       | -                      | 时间分钟的模板列表（如 `mm`），如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                |
| time.second.template      | list     | 否       | -                      | 时间秒数的模板列表（如 `ss`），如果用户配置了此选项，连接器将从模板列表中随机选择一个项                                                                                                |
| vector.dimension          | int      | 否       | 4                      | 生成的向量的维度，不包括二进制向量                                                                                                                                                                   |
| binary.vector.dimension   | int      | 否       | 8                      | 生成的二进制向量的维度                                                                                                                                                                            |
| vector.float.min          | float    | 否       | 0                      | 连接器生成的向量中 float 数据的最小值                                                                                                                                                              |
| vector.float.max          | float    | 否       | 0x1.fffffeP+127        | 连接器生成的向量中 float 数据的最大值                                                                                                                                                              |
| common-options            |          | 否       | -                      | 数据源插件通用参数，详情请参考 [Source Common Options](../common-options/source-common-options.md)                                                                                                                |

## 任务示例

### 简单示例

> 此示例随机生成指定类型的数据。如果您想了解如何声明字段类型，请点击 [这里](../../introduction/concepts/schema-feature.md#如何声明支持的类型)。

```hocon
schema = {
  fields {
    c_map = "map<string, array<int>>"
    c_map_nest = "map<string, {c_int = int, c_string = string}>"
    c_array = "array<int>"
    c_string = string
    c_boolean = boolean
    c_tinyint = tinyint
    c_smallint = smallint
    c_int = int
    c_bigint = bigint
    c_float = float
    c_double = double
    c_decimal = "decimal(30, 8)"
    c_null = "null"
    c_bytes = bytes
    c_date = date
    c_timestamp = timestamp
    c_row = {
      c_map = "map<string, map<string, string>>"
      c_array = "array<int>"
      c_string = string
      c_boolean = boolean
      c_tinyint = tinyint
      c_smallint = smallint
      c_int = int
      c_bigint = bigint
      c_float = float
      c_double = double
      c_decimal = "decimal(30, 8)"
      c_null = "null"
      c_bytes = bytes
      c_date = date
      c_timestamp = timestamp
    }
  }
}
```

### 随机生成

> 随机生成 16 条符合类型的数据

```hocon
source {
  # 这是一个示例输入插件，**仅用于测试和演示功能输入插件**
  FakeSource {
    row.num = 16
    schema = {
      fields {
        c_map = "map<string, string>"
        c_array = "array<int>"
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_decimal = "decimal(30, 8)"
        c_null = "null"
        c_bytes = bytes
        c_date = date
        c_timestamp = timestamp
      }
    }
    plugin_output = "fake"
  }
}
```

### 自定义数据内容简单示例

> 这是一个自定义数据源信息的示例，定义每条数据是添加还是删除修改操作，并定义每个字段存储的内容

```hocon
source {
  FakeSource {
    schema = {
      fields {
        c_map = "map<string, string>"
        c_array = "array<int>"
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_decimal = "decimal(30, 8)"
        c_null = "null"
        c_bytes = bytes
        c_date = date
        c_timestamp = timestamp
      }
    }
    rows = [
      {
        kind = INSERT
        fields = [{"a": "b"}, [101], "c_string", true, 117, 15987, 56387395, 7084913402530365000, 1.23, 1.23, "2924137191386439303744.39292216", null, "bWlJWmo=", "2023-04-22", "2023-04-22T23:20:58"]
      }
      {
        kind = UPDATE_BEFORE
        fields = [{"a": "c"}, [102], "c_string", true, 117, 15987, 56387395, 7084913402530365000, 1.23, 1.23, "2924137191386439303744.39292216", null, "bWlJWmo=", "2023-04-22", "2023-04-22T23:20:58"]
      }
      {
        kind = UPDATE_AFTER
        fields = [{"a": "e"}, [103], "c_string", true, 117, 15987, 56387395, 7084913402530365000, 1.23, 1.23, "2924137191386439303744.39292216", null, "bWlJWmo=", "2023-04-22", "2023-04-22T23:20:58"]
      }
      {
        kind = DELETE
        fields = [{"a": "f"}, [104], "c_string", true, 117, 15987, 56387395, 7084913402530365000, 1.23, 1.23, "2924137191386439303744.39292216", null, "bWlJWmo=", "2023-04-22", "2023-04-22T23:20:58"]
      }
    ]
  }
}
```

> 由于 [HOCON](https://github.com/lightbend/config/blob/main/HOCON.md) 规范的限制，用户无法直接创建字节序列对象。FakeSource 使用字符串来分配 `bytes` 类型的值。在上面的示例中，`bytes` 类型字段被分配了 `"bWlJWmo="`，这是通过 **base64** 编码的 "miIZj"。因此，在为 `bytes` 类型字段赋值时，请使用 **base64** 编码的字符串。

### 指定数据数量简单示例

> 此案例指定生成数据的数量以及生成值的长度

```hocon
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
      c_decimal = "decimal(30, 8)"
      c_null = "null"
      c_bytes = bytes
      c_date = date
      c_timestamp = timestamp
      c_row = {
        c_map = "map<string, map<string, string>>"
        c_array = "array<int>"
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_decimal = "decimal(30, 8)"
        c_null = "null"
        c_bytes = bytes
        c_date = date
        c_timestamp = timestamp
      }
    }
  }
}
```

### 模板数据简单示例

> 根据指定模板随机生成

使用模板

```hocon
FakeSource {
  row.num = 5
  string.fake.mode = "template"
  string.template = ["tyrantlucifer", "hailin", "kris", "fanjia", "zongwen", "gaojun"]
  tinyint.fake.mode = "template"
  tinyint.template = [1, 2, 3, 4, 5, 6, 7, 8, 9]
  smallint.fake.mode = "template"
  smallint.template = [10, 11, 12, 13, 14, 15, 16, 17, 18, 19]
  int.fake.mode = "template"
  int.template = [20, 21, 22, 23, 24, 25, 26, 27, 28, 29]
  bigint.fake.mode = "template"
  bigint.template = [30, 31, 32, 33, 34, 35, 36, 37, 38, 39]
  float.fake.mode = "template"
  float.template = [40.0, 41.0, 42.0, 43.0]
  double.fake.mode = "template"
  double.template = [44.0, 45.0, 46.0, 47.0]
  schema {
    fields {
      c_string = string
      c_tinyint = tinyint
      c_smallint = smallint
      c_int = int
      c_bigint = bigint
      c_float = float
      c_double = double
    }
  }
}
```

### 范围数据简单示例

> 在指定的数据生成范围内随机生成

```hocon
FakeSource {
  row.num = 5
  string.template = ["tyrantlucifer", "hailin", "kris", "fanjia", "zongwen", "gaojun"]
  tinyint.min = 1
  tinyint.max = 9
  smallint.min = 10
  smallint.max = 19
  int.min = 20
  int.max = 29
  bigint.min = 30
  bigint.max = 39
  float.min = 40.0
  float.max = 43.0
  double.min = 44.0
  double.max = 47.0
  schema {
    fields {
      c_string = string
      c_tinyint = tinyint
      c_smallint = smallint
      c_int = int
      c_bigint = bigint
      c_float = float
      c_double = double
    }
  }
}
```


### 生成多张表

> 这是一个生成多数据源测试表 `test.table1` 和 `test.table2` 的示例

```hocon
FakeSource {
  tables_configs = [
    {
      row.num = 16
      schema {
        table = "test.table1"
        fields {
          c_string = string
          c_tinyint = tinyint
          c_smallint = smallint
          c_int = int
          c_bigint = bigint
          c_float = float
          c_double = double
        }
      }
    },
    {
      row.num = 17
      schema {
        table = "test.table2"
        fields {
          c_string = string
          c_tinyint = tinyint
          c_smallint = smallint
          c_int = int
          c_bigint = bigint
          c_float = float
          c_double = double
        }
      }
    }
  ]
}
```

### `rows` 选项示例

```hocon
rows = [
  {
    kind = INSERT
    fields = [1, "A", 100]
  },
  {
    kind = UPDATE_BEFORE
    fields = [1, "A", 100]
  },
  {
    kind = UPDATE_AFTER
    fields = [1, "A_1", 100]
  },
  {
    kind = DELETE
    fields = [1, "A_1", 100]
  }
]
```

### `defaultValue` 选项示例

可以通过 `row` 和 `columns` 生成自定义数据。对于时间类型，可以通过 `CURRENT_TIMESTAMP`、`CURRENT_TIME`、`CURRENT_DATE` 获取当前时间。

```hocon
    schema = {
        fields {
            pk_id = bigint
            name = string
            score = int
            time1 = timestamp
            time2 = time
            time3 = date
        }
    }
    # 使用 rows
    rows = [
        {
            kind = INSERT
            fields = [1, "A", 100, CURRENT_TIMESTAMP, CURRENT_TIME, CURRENT_DATE]
        }
    ]
```

```hocon
      schema = {
          # 使用 columns
           columns = [
           {
              name = book_publication_time
              type = timestamp
              defaultValue = "2024-09-12 15:45:30"
              comment = "书籍出版时间"
           },
           {
              name = book_publication_time2
              type = timestamp
              defaultValue = CURRENT_TIMESTAMP
              comment = "书籍出版时间2"
           },
           {
              name = book_publication_time3
              type = time
              defaultValue = "15:45:30"
              comment = "书籍出版时间3"
           },
           {
              name = book_publication_time4
              type = time
              defaultValue = CURRENT_TIME
              comment = "书籍出版时间4"
           },
           {
              name = book_publication_time5
              type = date
              defaultValue = "2024-09-12"
              comment = "书籍出版时间5"
           },
           {
              name = book_publication_time6
              type = date
              defaultValue = CURRENT_DATE
              comment = "书籍出版时间6"
           }
       ]
      }
```

### 使用向量示例

```hocon
source {
  FakeSource {
      row.num = 10
      # 低优先级 
      vector.dimension= 4
      binary.vector.dimension = 8
      # 低优先级 
      schema = {
           table = "simple_example"
           columns = [
           {
              name = book_id
              type = bigint
              nullable = false
              defaultValue = 0
              comment = "主键 ID"
           },
            {
              name = book_intro_1
              type = binary_vector
              columnScale =8
              comment = "向量"
           },
           {
              name = book_intro_2
              type = float16_vector
              columnScale =4
              comment = "向量"
           },
           {
              name = book_intro_3
              type = bfloat16_vector
              columnScale =4
              comment = "向量"
           },
           {
              name = book_intro_4
              type = sparse_float_vector
              columnScale =4
              comment = "向量"
           }
       ]
     }
  }
}
```

### 自增主键示例

```hocon

source {
  # This is a example source plugin **only for test and demonstrate the feature source plugin**
  FakeSource {
    plugin_output = "fake"
    auto.increment.enabled = true
    auto.increment.start = 1000
    row.num = 50000
    schema = {
      fields {
        id = "int"
        name = "string"
        age = "int"
      }
      primaryKey {
        name = "pk"
        columnNames = [id]
      }
    }
  }
}

```

## 开箱即用作业示例

下面的作业完整可跑：用字符串模板生成 5 行数据并逐行打印到 SeaTunnel 日志。这也是验证新装环境连接器是否可用的标准方式。

1. 将连接器加入 `${SEATUNNEL_HOME}/config/plugin_config` 并安装：

```plugin_config
--seatunnel-connectors--
connector-fake
--end--
```

```bash
sh bin/install-plugin.sh
```

2. 把下面的作业保存为 `${SEATUNNEL_HOME}/config/fake-to-console.conf`：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 5
    string.fake.mode = "template"
    string.template = ["Hello SeaTunnel", "Hello World"]
    schema = {
      fields {
        name = string
        age = int
      }
    }
  }
}

sink {
  Console {}
}
```

3. 运行作业：

```bash
sh bin/seatunnel.sh --config config/fake-to-console.conf -m local
```

4. 查看结果：作业结束后日志中会出现 `Job Statistic Information`，其上方会逐行打印相关数据。

## 变更日志

<ChangeLog />
