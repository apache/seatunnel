# 多表合并

> TableMerge 转换插件

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

TableMerge 转换用于把多张上游表合并为一张表，例如把某个数据库中的分表 `user_1`、`user_2`……合并为一张表 `user_all`。TableMerge 规则所应用的每张表都会被重命名为由 `database`、`schema` 和 `table` 组成的目标表路径，目标表路径相同的所有表会合并为一张输出表。字段和字段值都不会改变，因此合并到同一目标的表必须具有相同的表结构。没有任何规则应用的表会保持不变地传递下去。TableMerge 支持多表配置，参见 [多表配置](#多表配置)。

## 主要特性

- 把分表或任何表结构相同的表合并为一张目标表
- 一个转换中可以使用多个目标，例如通过目标表不同的 `table_transform` 条目
- 不匹配任何规则的表保持原表名不变
- 一个转换即可处理多张表，参见 [多表转换](transform-multi-table.md)

## 选项

| 名称                | 类型             | 是否必须 | 默认值           | 描述                                                                                                  |
|-------------------|----------------|------|---------------|-----------------------------------------------------------------------------------------------------|
| table             | String         | 条件必须 | -             | 目标表的名称。仅在未配置 `table_transform` 或其为空时必须设置；每个 `table_transform` 条目仍需各自配置 `table`。                         |
| database          | String         | 否    | -             | 目标表的 database 名称。                                                                                  |
| schema            | String         | 否    | -             | 目标表的 schema 名称。                                                                                    |
| table_match_regex | String         | 否    | `.*`          | 转换级别规则所适用的表路径的正则表达式。                                                                                |
| table_transform   | Array&lt;Map&gt; | 否    | `[]`          | 针对单表的规则，参见 [多表转换](transform-multi-table.md)。精确表路径条目优先于正则表达式。                                          |
| rule_match_mode   | String         | 否    | `FIRST_MATCH` | 当多个 `table_transform` 条目的 `table_path` 相同时，决定它们的匹配方式。不配置时拒绝重复条目；`FIRST_MATCH` 选择第一个匹配的条目。                |
| common options    | -              | 否    | -             | 转换插件的通用参数，参见 [Transform Plugin](common-options/common-options.md)。                                      |

:::caution

合并到同一张目标表的所有表必须具有相同的字段，字段名、类型以及顺序都必须一致，否则作业会以 `The schema of the tables to be merged must be the same` 错误失败。目标表使用这些表中第一张表的表结构，包括其主键和约束键。

:::

:::caution

TableMerge 会改变其所合并的表的表标识。不要在配置了 `schema-changes.enabled = true` 的作业中使用它，参见 [Schema 演进](../introduction/configuration/schema-evolution.md)。

:::

### table [String]

目标表的名称，例如 `table = "user_all"`。该值不能为空白。

没有配置非空的 `table_transform` 列表时，`table` 必须设置。配置了 `table_transform` 时，转换级别的 `table` 是可选的：如果不设置，就没有转换级别规则，只有存在 `table_transform` 条目的表会被合并。每个 `table_transform` 条目都需要各自的 `table`。

目标表路径由 `database`、`schema` 和 `table` 组成，未设置的部分会被省略：

| database  | schema | table      | 目标表路径                   |
|-----------|--------|------------|-------------------------|
| `user_db` | -      | `user_all` | `user_db.user_all`      |
| `user_db` | `main` | `user_all` | `user_db.main.user_all` |
| -         | -      | `user_all` | `user_all`              |

未设置的部分不会从上游表继承。当 sink 需要时，请设置 `database`（如果 sink 使用 schema，也请设置 `schema`），例如 sink 的表名由 `${database_name}` 构造时。

### database [String]

目标表的 database 名称，参见 [table](#table-string)。该选项是可选的。如果在转换级别设置了 `database`，则也必须在转换级别设置 `table`，否则作业在提交时会被拒绝。

### schema [String]

目标表的 schema 名称，参见 [table](#table-string)。该选项是可选的。如果在转换级别设置了 `schema`，则也必须在转换级别设置 `table`，否则作业在提交时会被拒绝。

### table_match_regex [String]

与完整的上游表路径进行匹配的正则表达式，例如 `source.user_.*` 或 `database.schema.table`。转换级别规则（位于 `table_transform` 之外的 `table`、`database` 和 `schema`）只会应用于匹配的表。默认值 `.*` 匹配所有表。既不匹配该正则表达式、也没有 `table_transform` 条目的表，将保持不变地传递下去。

`table_match_regex` 本身不会创建规则：如果设置了它但没有设置转换级别的 `table`，就没有转换级别规则；在使用 `table_transform` 的配置中，没有对应条目的表保持不变。

注意，这里匹配的是真实的上游表路径，而不是 `plugin_input` 或 `plugin_output`。

### table_transform [Array&lt;Map&gt;]

针对单表的规则列表。每个条目必须包含 `table_path`（格式为 `databaseName[.schemaName].tableName`，精确匹配，且不能为空），以及该表的一条完整的 TableMerge 规则：一个非空白的 `table`，以及可选的 `database` 和 `schema`。

条目不会继承转换级别的 `database` 或 `schema`：如果目标表路径需要它们，请在条目中设置。当某张表在 `table_transform` 中有对应条目时，即使该表匹配 `table_match_regex`，转换级别规则也不会应用于该表。目标表路径相同的条目会被合并为一张表，参见 [多表配置](#多表配置)。

### rule_match_mode [String]

控制当多个 `table_transform` 条目的 `table_path` 相同时的处理方式。支持的值为 `FIRST_MATCH`（只应用第一个匹配的条目）和 `ALL_MATCH`（按顺序应用所有匹配的条目，每个条目接收前一个条目的输出，因此由最后一个匹配的条目决定目标表）。

如果未设置 `rule_match_mode`，重复的 `table_path` 条目会被拒绝。当多个条目使用相同的 `table_path` 时，请显式设置为 `FIRST_MATCH` 或 `ALL_MATCH`。

### common options

转换插件的通用参数，请参考 [Transform Plugin](common-options/common-options.md) 了解详情。

## 多表配置

当上游数据源输出多张表时（例如 JDBC 或 MySQL-CDC），一个 TableMerge 转换就可以处理所有这些表。对于每张输入表，按以下顺序选择规则：

1. 如果该表有一个或多个 `table_transform` 条目，则按照 `rule_match_mode` 使用这些条目。`table_transform` 中的条目优先于转换级别规则，即使该表不匹配 `table_match_regex` 也是如此。
2. 否则，如果配置了转换级别的 `table` 并且表路径匹配 `table_match_regex`，则应用转换级别规则。
3. 否则，该表保持不变地传递下去。

每个条目必须是一条完整的单表规则（`table_path` 加上 `table`，以及可选的 `database` 和 `schema`）。配置了 `table_transform` 时，转换级别规则是可选的：只配置 `table_transform` 时，没有对应条目的表保持不变。应用规则之后，目标表路径相同的所有表会合并为一张输出表。

下面的配置使用转换级别规则把 `test.user_*` 表合并为 `sink.user_all`，使用单表规则把 `test.order_1` 和 `test.order_2` 合并为 `sink.order_all`，并保持 `test.xyz` 不变。Assert sink 会校验每张输出表的行数：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "source1"
    tables_configs = [
      {
        row.num = 3
        schema = {
          table = "test.user_1"
          columns = [
            {name = "id", type = "bigint"},
            {name = "name", type = "string"}
          ]
        }
      },
      {
        row.num = 3
        schema = {
          table = "test.user_2"
          columns = [
            {name = "id", type = "bigint"},
            {name = "name", type = "string"}
          ]
        }
      },
      {
        row.num = 2
        schema = {
          table = "test.order_1"
          columns = [
            {name = "id", type = "bigint"},
            {name = "amount", type = "int"}
          ]
        }
      },
      {
        row.num = 2
        schema = {
          table = "test.order_2"
          columns = [
            {name = "id", type = "bigint"},
            {name = "amount", type = "int"}
          ]
        }
      },
      {
        row.num = 5
        schema = {
          table = "test.xyz"
          columns = [
            {name = "id", type = "bigint"},
            {name = "age", type = "int"}
          ]
        }
      }
    ]
  }
}

transform {
  TableMerge {
    plugin_input = "source1"
    plugin_output = "transform1"

    # 转换级别规则：应用于 test.user_1 和 test.user_2
    table_match_regex = "test.user_.*"
    database = "sink"
    table = "user_all"

    # 单表规则：test.order_1 和 test.order_2 的目标相同，因此会被合并
    table_transform = [
      {
        table_path = "test.order_1"
        database = "sink"
        table = "order_all"
      },
      {
        table_path = "test.order_2"
        database = "sink"
        table = "order_all"
      }
    ]
  }
}

sink {
  Assert {
    plugin_input = "transform1"
    rules = {
      tables_configs = [
        {
          table_path = "sink.user_all"
          row_rules = [
            {rule_type = MIN_ROW, rule_value = 6},
            {rule_type = MAX_ROW, rule_value = 6}
          ]
        },
        {
          table_path = "sink.order_all"
          row_rules = [
            {rule_type = MIN_ROW, rule_value = 4},
            {rule_type = MAX_ROW, rule_value = 4}
          ]
        },
        {
          table_path = "test.xyz"
          row_rules = [
            {rule_type = MIN_ROW, rule_value = 5},
            {rule_type = MAX_ROW, rule_value = 5}
          ]
        }
      ]
    }
  }
}
```

各表的结果：

| 输入表          | 应用的规则                              | 输出表              |
|--------------|------------------------------------|------------------|
| test.user_1  | 转换级别规则（匹配 `test.user_.*`）          | `sink.user_all`  |
| test.user_2  | 转换级别规则（匹配 `test.user_.*`）          | `sink.user_all`  |
| test.order_1 | `table_transform` 条目               | `sink.order_all` |
| test.order_2 | `table_transform` 条目               | `sink.order_all` |
| test.xyz     | 无                                  | `test.xyz`       |

该转换输出三张表：`sink.user_all` 有 6 行，`sink.order_all` 有 4 行，`test.xyz` 有 5 行。

## 示例

### 合并分表

数据源输出分表 `test.user_1` 和 `test.user_2`，各有 3 行，以及一张有 5 行的表 `test.xyz`：

| 表           | 字段                     | 行数 |
|-------------|------------------------|----|
| test.user_1 | id bigint, name string | 3  |
| test.user_2 | id bigint, name string | 3  |
| test.xyz    | id bigint, age int     | 5  |

如果希望把两张 `user` 表合并为 `sink.user_all`，可以添加一个 `TableMerge` 转换，并让其 `table_match_regex` 只匹配这两张表。Assert sink 会校验每张输出表的行数：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "source1"
    tables_configs = [
      {
        row.num = 3
        schema = {
          table = "test.user_1"
          columns = [
            {name = "id", type = "bigint"},
            {name = "name", type = "string"}
          ]
        }
      },
      {
        row.num = 3
        schema = {
          table = "test.user_2"
          columns = [
            {name = "id", type = "bigint"},
            {name = "name", type = "string"}
          ]
        }
      },
      {
        row.num = 5
        schema = {
          table = "test.xyz"
          columns = [
            {name = "id", type = "bigint"},
            {name = "age", type = "int"}
          ]
        }
      }
    ]
  }
}

transform {
  TableMerge {
    plugin_input = "source1"
    plugin_output = "transform1"
    table_match_regex = "test.user_.*"
    database = "sink"
    table = "user_all"
  }
}

sink {
  Assert {
    plugin_input = "transform1"
    rules = {
      tables_configs = [
        {
          table_path = "sink.user_all"
          row_rules = [
            {rule_type = MIN_ROW, rule_value = 6},
            {rule_type = MAX_ROW, rule_value = 6}
          ]
        },
        {
          table_path = "test.xyz"
          row_rules = [
            {rule_type = MIN_ROW, rule_value = 5},
            {rule_type = MAX_ROW, rule_value = 5}
          ]
        }
      ]
    }
  }
}
```

该转换输出两张表：

| 表             | 字段                     | 行数 |
|---------------|------------------------|----|
| sink.user_all | id bigint, name string | 6  |
| test.xyz      | id bigint, age int     | 5  |

### 把 MySQL-CDC 中的分表合并后写入 MySQL

既没有命中 `table_match_regex`、也没有配置对应 `table_transform` 条目的表将原样透传。在下面的示例中，`source.shop` 不匹配 `source.user_.*`，因此保持原表名不变，而 `source.user_1` 和 `source.user_2` 会被合并为 `user_db.user_all`。JDBC sink 通过 `${database_name}` 和 `${table_name}` 根据每张表构造目标库名和表名，因此合并后的数据会写入数据库 `user_db` 中的 `user_all`，`source.shop` 的数据会写入数据库 `source` 中的 `shop`。请把连接配置替换为你自己的配置。

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
}

source {
  MySQL-CDC {
    plugin_output = "customers_mysql_cdc"

    username = "root"
    password = "123456"
    table-names = ["source.user_1", "source.user_2", "source.shop"]
    url = "jdbc:mysql://localhost:3306/source"
  }
}

transform {
  TableMerge {
    plugin_input = "customers_mysql_cdc"
    plugin_output = "trans_result"

    table_match_regex = "source.user_.*"
    database = "user_db"
    table = "user_all"
  }
}

sink {
  Jdbc {
    plugin_input = "trans_result"

    driver = "com.mysql.cj.jdbc.Driver"
    url = "jdbc:mysql://localhost:3306/sink"
    username = "myuser"
    password = "mypwd"

    generate_sink_sql = true
    database = "${database_name}"
    table = "${table_name}"
    primary_keys = ["${primary_key}"]

    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
    data_save_mode = "APPEND_DATA"
  }
}
```

### 多表

`env`、`source` 和 `sink` 部分与 [多表配置](#多表配置) 中的相同，只有 `transform` 部分以及预期的输出表不同。假设数据源输出 `test.user_1`、`test.user_2`、`test.order_1`、`test.order_2` 和 `test.xyz`。

**1. 仅使用转换级别规则。** 该规则应用于匹配 `table_match_regex` 的表。`test.user_1` 和 `test.user_2` 被合并为 `sink.user_all`，其他表保持不变。

```hocon
transform {
  TableMerge {
    plugin_input = "source1"
    plugin_output = "transform1"
    table_match_regex = "test.user_.*"
    database = "sink"
    table = "user_all"
  }
}
```

**2. 转换级别规则加上单表规则。** 完整的作业参见 [多表配置](#多表配置)。

```hocon
transform {
  TableMerge {
    plugin_input = "source1"
    plugin_output = "transform1"
    table_match_regex = "test.user_.*"
    database = "sink"
    table = "user_all"
    table_transform = [
      {
        table_path = "test.order_1"
        database = "sink"
        table = "order_all"
      },
      {
        table_path = "test.order_2"
        database = "sink"
        table = "order_all"
      }
    ]
  }
}
```

**3. 仅使用单表规则。** 没有配置转换级别的 `table`，因此只有存在对应条目的表会被修改：`test.user_1` 和 `test.user_2` 被合并为 `sink.user_all`，其他表都保持不变。

```hocon
transform {
  TableMerge {
    plugin_input = "source1"
    plugin_output = "transform1"
    table_transform = [
      {
        table_path = "test.user_1"
        database = "sink"
        table = "user_all"
      },
      {
        table_path = "test.user_2"
        database = "sink"
        table = "user_all"
      }
    ]
  }
}
```
