# 定义写入字段类型

> DefineSinkType 转换插件

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

DefineSinkType 转换用于指定 sink 在创建目标表时部分字段所使用的存储类型。每个字段的 SeaTunnel 数据类型以及行数据都完全保持不变，只修改字段的元数据（字段的 sink 类型）。当 sink 根据 SeaTunnel 数据类型推导出的类型不符合预期时可以使用它，例如希望把 `STRING` 字段建成 `varchar(64)`，而不是使用 sink 的默认类型映射。声明的类型只在 sink 创建目标表时使用：它不会修改已存在的表的结构，而 sink 是否建表取决于其 `schema_save_mode`，参见下方的注意事项。DefineSinkType 支持多表配置，参见 [多表配置](#多表配置)。

:::caution

对于使用默认 schema 保存模式处理逻辑的 sink（例如 JDBC），声明的类型按以下方式生效：

- `CREATE_SCHEMA_WHEN_NOT_EXIST`：表不存在时，按声明的类型建表。已存在的表的结构保持不变，因此声明的类型对它不起作用。
- `RECREATE_SCHEMA`：作业作为新作业提交时，已存在的表会**连同其全部数据一起被删除**，然后按声明的类型重新建表。不要仅仅为了修改字段类型而对存有需要保留的数据的表使用该模式。作业从恢复状态启动时，已存在的表会被保留（与 `CREATE_SCHEMA_WHEN_NOT_EXIST` 相同），只会创建不存在的表。
- `ERROR_WHEN_SCHEMA_NOT_EXIST` 和 `IGNORE`：sink 不会建表，因此不会使用声明的类型。

schema 保存模式只决定表结构如何处理。表中已有的数据由 `data_save_mode` 单独处理，新提交的作业会在 schema 保存模式之后应用它：例如，即使使用 `CREATE_SCHEMA_WHEN_NOT_EXIST`，`DROP_DATA` 也会删除已有的数据，而 `APPEND_DATA` 会保留这些数据。

:::

## 主要特性

- 为指定字段声明目标字段类型，其余字段继续使用 sink 的默认类型映射
- 不修改行数据、字段名、字段顺序、主键和约束键
- 配置错误（缺少名称或类型、字段重复、字段不存在）会在作业处理任何数据之前报出
- 一个转换即可处理多张表，参见 [多表转换](transform-multi-table.md)

## 选项

| 名称                | 类型             | 是否必须 | 默认值           | 描述                                                                                                            |
|-------------------|----------------|------|---------------|---------------------------------------------------------------------------------------------------------------|
| columns           | Array&lt;Map&gt; | 条件必须 | -             | 需要定义 sink 类型的字段，每个条目包含字段名 `column` 和类型 `type`。未配置 `table_transform` 或其为空时必须设置；每个 `table_transform` 条目都需要各自的 `columns`。 |
| table_match_regex | String         | 否    | `.*`          | 转换级别规则所适用的表路径的正则表达式。                                                                                          |
| table_transform   | Array&lt;Map&gt; | 否    | `[]`          | 针对单表的规则，参见 [多表转换](transform-multi-table.md)。每个条目包含 `table_path` 以及该表的 `columns`。                               |
| rule_match_mode   | String         | 否    | `FIRST_MATCH` | 当多个 `table_transform` 条目的 `table_path` 相同时，决定它们的匹配方式。                                                          |
| common options    | -              | 否    | -             | 转换插件的通用参数，参见 [Transform Plugin](common-options/common-options.md)。                                                |

:::caution

sink 类型会原样写入 sink 的建表定义中，DefineSinkType 不会对其进行校验。请使用目标系统能够识别的类型，否则 sink 在建表时会失败。

:::

### columns [Array&lt;Map&gt;]

需要定义 sink 类型的字段列表。每个条目是一个包含两个键的 map：

| 键      | 类型     | 是否必须 | 描述                                           |
|--------|--------|------|----------------------------------------------|
| column | String | 是    | 输入表中已存在的字段名。字段名精确匹配（区分大小写）。                  |
| type   | String | 是    | sink 建表时该字段使用的类型，例如 `varchar(64)`。          |

例如，下面的规则把 `name` 建成 `varchar(64)`，把 `create_time` 建成 `datetime(6)`，其余字段仍使用 sink 的默认类型映射：

```hocon
columns = [
  {
    column = "name"
    type = "varchar(64)"
  }
  {
    column = "create_time"
    type = "datetime(6)"
  }
]
```

以下约束会在提交作业时进行校验：

- 如果设置了 `columns`，列表不能为空。
- 每个条目都必须包含 `column` 和 `type`，且二者都不能为空或仅包含空白字符。
- 同一条规则中，同一个字段名不能出现两次。

创建转换时，每个 `column` 都必须存在于该规则所应用的表中，否则作业会以 `Column <name> not found in table <table path>` 错误失败。

`type` 的值会原样传递给 sink，因此其语法取决于具体的 sink。会生成 `CREATE TABLE` 语句的 sink，例如 JDBC（如 MySQL、PostgreSQL、Oracle、SQL Server）、Doris、StarRocks、ClickHouse 和 MaxCompute，会把它作为字段类型写入建表语句。Paimon 会把它解析为 Paimon 数据类型，Iceberg 会把它解析为 Iceberg 基本类型（例如 `decimal(10, 2)`），Milvus 会把它作为 Milvus 数据类型的名称（例如 `VarChar`）。其他 sink 会忽略它。

### table_match_regex [String]

与完整的上游表路径进行匹配的正则表达式，例如 `test.abc` 或 `database.schema.table`。转换级别规则（位于 `table_transform` 之外的 `columns`）只会应用于匹配的表。默认值 `.*` 匹配所有表。既不匹配该正则表达式、也没有 `table_transform` 条目的表，将保持不变地传递下去。

注意，这里匹配的是真实的上游表路径，而不是 `plugin_input` 或 `plugin_output`。

### table_transform [Array&lt;Map&gt;]

针对单表的规则列表。每个条目必须包含 `table_path`（格式为 `databaseName[.schemaName].tableName`，精确匹配，且不能为空），以及该表的一条完整的 DefineSinkType 规则，即一个 `columns` 列表，其约束与转换级别的 `columns` 相同。

当某张表在 `table_transform` 中有对应条目时，转换级别规则不会应用于该表，两条规则也不会合并：只有条目中列出的字段会被设置 sink 类型。参见 [多表配置](#多表配置)。

### rule_match_mode [String]

控制当多个 `table_transform` 条目的 `table_path` 相同时的处理方式。支持的值为 `FIRST_MATCH`（只应用第一个匹配的条目）和 `ALL_MATCH`（按顺序应用所有匹配的条目，每个条目接收前一个条目的输出）。使用 `ALL_MATCH` 时，所有匹配条目定义的 sink 类型会合并生效；如果同一个字段出现在多个条目中，以最后一个条目为准。

如果未设置 `rule_match_mode`，重复的 `table_path` 条目会被拒绝。当多个条目使用相同的 `table_path` 时，请显式设置为 `FIRST_MATCH` 或 `ALL_MATCH`。

### common options

转换插件的通用参数，请参考 [Transform Plugin](common-options/common-options.md) 了解详情。

## 多表配置

当上游数据源输出多张表时（例如 JDBC 或 MySQL-CDC），一个 DefineSinkType 转换就可以处理所有这些表。对于每张输入表，按以下顺序选择规则：

1. 如果该表有一个或多个 `table_transform` 条目，则按照 `rule_match_mode` 使用这些条目。`table_transform` 中的条目优先于转换级别规则，即使该表不匹配 `table_match_regex` 也是如此。
2. 否则，如果配置了转换级别的 `columns` 并且表路径匹配 `table_match_regex`，则应用转换级别规则。
3. 否则，该表保持不变地传递下去。

每个条目必须是一条完整的单表规则（`table_path` 加上 `columns`）。配置了 `table_transform` 时，转换级别规则是可选的：只配置 `table_transform` 时，没有对应条目的表保持不变。

下面的配置对 `test.a.*` 表使用转换级别规则，对 `test.xyz` 使用单表规则，并保持 `test.www` 不变。Assert sink 会校验每个声明的 `sink_type`，如果某个字段没有得到预期的 sink 类型，作业就会失败：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    tables_configs = [
      {
        schema = {
          table = "test.abc"
          columns = [
            {name = "id", type = "bigint"},
            {name = "name", type = "string"}
          ]
        }
        rows = [
          {fields = [1, "Jia Fan"], kind = INSERT}
        ]
      },
      {
        schema = {
          table = "test.xyz"
          columns = [
            {name = "id", type = "bigint"},
            {name = "name", type = "string"}
          ]
        }
        rows = [
          {fields = [2, "Hailin Wang"], kind = INSERT}
        ]
      },
      {
        schema = {
          table = "test.www"
          columns = [
            {name = "id", type = "bigint"},
            {name = "name", type = "string"}
          ]
        }
        rows = [
          {fields = [3, "Tomas"], kind = INSERT}
        ]
      }
    ]
  }
}

transform {
  DefineSinkType {
    # 转换级别规则：应用于 test.abc，下面的条目会为 test.xyz 覆盖它
    table_match_regex = "test.a.*"
    columns = [
      {
        column = "name"
        type = "nvarchar2(10)"
      }
    ]

    table_transform = [
      {
        table_path = "test.xyz"
        columns = [
          {
            column = "name"
            type = "varchar(64)"
          }
        ]
      }
    ]
  }
}

sink {
  Assert {
    rules = {
      tables_configs = [
        {
          table_path = "test.abc"
          catalog_table_rule {
            table_path = "test.abc"
            column_rule = [
              {name = "id", type = "bigint"},
              {name = "name", type = "string", sink_type = "nvarchar2(10)"}
            ]
          }
        },
        {
          table_path = "test.xyz"
          catalog_table_rule {
            table_path = "test.xyz"
            column_rule = [
              {name = "id", type = "bigint"},
              {name = "name", type = "string", sink_type = "varchar(64)"}
            ]
          }
        },
        {
          table_path = "test.www"
          catalog_table_rule {
            table_path = "test.www"
            column_rule = [
              {name = "id", type = "bigint"},
              {name = "name", type = "string"}
            ]
          }
        }
      ]
    }
  }
}
```

各表的结果：

| 表        | 应用的规则                          | `name` 的 sink 类型 | `id` 的 sink 类型 |
|----------|--------------------------------|------------------|----------------|
| test.abc | 转换级别规则（匹配 `test.a.*`）         | `nvarchar2(10)`  | 未设置            |
| test.xyz | `table_transform` 条目           | `varchar(64)`    | 未设置            |
| test.www | 无                              | 未设置              | 未设置            |

“未设置”表示 sink 对该字段使用默认的类型映射。三张表的行数据都保持不变地传递下去。

## 示例

### 单表

从数据源读取的表 `test.abc` 如下：

| id | name    |
|----|---------|
| 1  | Jia Fan |

如果希望在 sink 中把 `name` 字段建成 `nvarchar2(10)`，可以添加一个 `DefineSinkType` 转换。该作业中的 Assert sink 会校验字段类型、`name` 的 sink 类型以及行数：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    schema = {
      table = "test.abc"
      columns = [
        {name = "id", type = "bigint"},
        {name = "name", type = "string"}
      ]
    }
    rows = [
      {fields = [1, "Jia Fan"], kind = INSERT}
    ]
  }
}

transform {
  DefineSinkType {
    columns = [
      {
        column = "name"
        type = "nvarchar2(10)"
      }
    ]
  }
}

sink {
  Assert {
    rules = {
      tables_configs = [
        {
          table_path = "test.abc"
          catalog_table_rule {
            table_path = "test.abc"
            column_rule = [
              {name = "id", type = "bigint"},
              {name = "name", type = "string", sink_type = "nvarchar2(10)"}
            ]
          }
          row_rules = [
            {rule_type = MIN_ROW, rule_value = 1},
            {rule_type = MAX_ROW, rule_value = 1}
          ]
        }
      ]
    }
  }
}
```

转换不会修改数据，只会修改字段的元数据：

| 字段   | SeaTunnel 类型 | sink 类型         | 值         |
|------|--------------|-----------------|-----------|
| id   | bigint       | 未设置             | `1`       |
| name | string       | `nvarchar2(10)` | `Jia Fan` |

### 在 sink 建表时使用 sink 类型

在实际作业中，该转换位于会创建目标表的 sink 之前。下面的作业通过 JDBC sink 写入 MySQL：由于 `test.abc` 还不存在，sink 会创建该表，并且 `name` 字段会被建成 `varchar(64)`，而不是 sink 根据 `string` 字段推导出的类型。如果 `test.abc` 已经存在，`CREATE_SCHEMA_WHEN_NOT_EXIST` 会保留该表的结构，因此声明的类型不会生效，而 `APPEND_DATA` 会保留表中已有的数据。请把连接配置替换为你自己的配置；需要先安装 MySQL JDBC 驱动，参见 [JDBC sink](../connectors/sink/Jdbc.md)。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    schema = {
      table = "test.abc"
      columns = [
        {name = "id", type = "bigint"},
        {name = "name", type = "string"}
      ]
    }
    rows = [
      {fields = [1, "Jia Fan"], kind = INSERT}
    ]
  }
}

transform {
  DefineSinkType {
    plugin_input = "fake"
    plugin_output = "typed"
    columns = [
      {
        column = "name"
        type = "varchar(64)"
      }
    ]
  }
}

sink {
  Jdbc {
    plugin_input = "typed"
    url = "jdbc:mysql://localhost:3306/test"
    driver = "com.mysql.cj.jdbc.Driver"
    username = "root"
    password = "change_me"
    generate_sink_sql = true
    database = "test"
    table = "abc"
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```

### 多表

`env`、`source` 和 `sink` 部分与 [多表配置](#多表配置) 中的相同，只有 `transform` 部分以及预期的 sink 类型不同。假设数据源输出 `test.abc`、`test.xyz` 和 `test.www` 三张表，每张表都有字段 `id` 和 `name`。

**1. 仅使用转换级别规则。** 由于 `table_match_regex` 默认为 `.*`，该规则应用于所有表。三张表的 `name` 字段都会得到 sink 类型 `nvarchar2(10)`。

```hocon
transform {
  DefineSinkType {
    columns = [
      {
        column = "name"
        type = "nvarchar2(10)"
      }
    ]
  }
}
```

**2. 转换级别规则加上单表规则。** 完整的作业参见 [多表配置](#多表配置)。

```hocon
transform {
  DefineSinkType {
    table_match_regex = "test.a.*"
    columns = [
      {
        column = "name"
        type = "nvarchar2(10)"
      }
    ]
    table_transform = [
      {
        table_path = "test.xyz"
        columns = [
          {
            column = "name"
            type = "varchar(64)"
          }
        ]
      }
    ]
  }
}
```

**3. 仅使用单表规则。** 没有配置转换级别的 `columns`，因此只有存在对应条目的表会被修改：`test.abc` 的 `name` 得到 `nvarchar2(10)`，`test.xyz` 的 `name` 得到 `varchar(64)`，`test.www` 保持不变。

```hocon
transform {
  DefineSinkType {
    table_transform = [
      {
        table_path = "test.abc"
        columns = [
          {
            column = "name"
            type = "nvarchar2(10)"
          }
        ]
      },
      {
        table_path = "test.xyz"
        columns = [
          {
            column = "name"
            type = "varchar(64)"
          }
        ]
      }
    ]
  }
}
```
