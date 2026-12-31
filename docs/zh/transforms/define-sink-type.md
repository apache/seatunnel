# 定义写入字段类型

## 支持的引擎

> SeaTunnel Zeta<br/>
> Flink<br/>
> Spark

## 描述

DefineSinkType 用于在输出的目录表结构中为指定字段声明目标存储类型（`sinkType`）。当 Sink 开启 `savemode` 自动建表，且需要将某些字段显式创建为特定目标类型（例如 `nvarchar2(10)` 或 `datetime(6)`）时使用。该插件不会修改行数据、表标识、主键或约束键：数据行会原样透传，未在 `columns` 中列出的字段保留原有结构定义。

:::caution
`columns` 中列出的每个字段都必须存在于目标表的结构中，否则转换初始化会抛出 `IllegalArgumentException`。此外，DefineSinkType 目前未列为支持 `schema-changes.enabled = true`（参见[模式变更](../introduction/configuration/schema-evolution.md)）。
:::

## 属性

| 名称 | 类型 | 是否必须 | 默认值 | 描述 |
|------|------|----------|--------|------|
| columns | Array&lt;Map&gt; | 条件必需 | - | 字段的目标类型定义列表；每个条目必须包含非空白的 `column` 和 `type` 字符串，且同一列表内 `column` 名称不能重复。`table_transform` 未配置或为空时必填。 |
| table_match_regex | String | 否 | `.*` | 与完整上游表路径匹配的正则表达式，用于为转换级规则选择表。 |
| table_transform | Array&lt;Map&gt; | 否 | `[]` | 按精确 `table_path` 匹配的完整表级规则列表。详见[多表转换](transform-multi-table.md)。 |
| rule_match_mode | Enum | 否 | `FIRST_MATCH` | 当多条 `table_transform` 条目具有相同精确 `table_path` 时的处理方式。重复路径行为见下文。 |
| common options | - | 否 | - | `plugin_input`、`plugin_output` 等转换插件通用参数。详见[转换插件](common-options/common-options.md)。 |

### columns [Array&lt;Map&gt;]

需要为匹配表设置目标类型的字段映射列表。每个条目包含以下字段：

| 字段 | 类型 | 是否必须 | 描述 |
|------|------|----------|------|
| `column` | String | 是 | 上游表中已存在的字段名。不能为 null 或空白，且同一 `columns` 列表内不能重复。 |
| `type` | String | 是 | 目标 Sink 的存储类型字符串（例如 `nvarchar2(10)`、`varchar(64)` 或 `datetime(6)`）。不能为 null 或空白。 |

校验规则（对应 `DefineSinkTypeTransformFactory#optionRule()` 和 `DefineSinkTypeTransform`）：

- 当 `table_transform` 未配置或为空（`[]`）时，转换级 `columns` 为必填且不能为空。
- 当 `table_transform` 非空时，可以省略转换级 `columns`；如果配置了，则仍必须非空并满足相同的条目和唯一性要求。
- 每条 `table_transform` 条目都必须独立提供有效且非空的 `columns` 列表。
- 每个 `column` 名称必须存在于规则所作用的表结构中，否则初始化会抛出 `IllegalArgumentException`。
- 表中未列出的字段保持其原有定义（以及已有的 `sinkType`）。

### table_match_regex [String]

针对完整上游表路径匹配的 Java 正则表达式（例如 `test.abc` 或 `database.schema.table`）。默认值 `.*` 匹配所有表路径。这里匹配的是目录表路径，而不是 `plugin_input` 或 `plugin_output` 中的数据集名称。

此选项仅用于为转换级 `columns` 规则选择表，不会限制显式的 `table_transform` 条目；省略转换级 `columns` 时，此选项不生效。

### table_transform [Array&lt;Map&gt;]

表级规则列表，默认为空列表 `[]`。每个条目必须包含非空白的精确 `table_path`（不是正则表达式）以及完整且有效的 `columns` 列表。

每个条目都会替代对应表的转换级规则，不会继承转换级 `columns`。即使表路径不匹配 `table_match_regex`，匹配的 `table_transform` 条目仍具有更高优先级。

### rule_match_mode [Enum]

控制多条 `table_transform` 条目具有相同精确 `table_path` 时的行为：

- 显式设置 `FIRST_MATCH`：按列表顺序仅应用第一条匹配的条目。
- 显式设置 `ALL_MATCH`：按列表顺序串联应用所有匹配的条目。后续条目可以为其他字段设置 `sinkType`，或覆盖前面条目为同一字段设置的 `sinkType`。

:::info Note
虽然 `rule_match_mode` 的默认值为 `FIRST_MATCH`，但如果省略该选项且存在重复的 `table_path` 条目，初始化阶段会抛出 `IllegalStateException`。如果确实需要重复的 `table_path` 条目，请显式设置 `rule_match_mode`。
:::

### common options

使用 `plugin_input` 和 `plugin_output` 连接上游和下游插件。通用参数详见[转换插件](common-options/common-options.md)。

## 多表配置

对于每张上游表，DefineSinkType 按以下顺序选择有效规则：

1. 根据 `rule_match_mode` 使用匹配的一条或多条 `table_transform` 条目。
2. 否则，如果配置了转换级 `columns` 规则且表路径匹配 `table_match_regex`，则应用转换级规则。
3. 否则，原样透传该表的数据与表结构。

仅配置 `table_transform` 时，未列出的表保持不变。共享的多表匹配规则详见[多表转换](transform-multi-table.md)。

## 示例

以下完整批处理配置使用 FakeSource 和 Assert（通过 `catalog_table_rule` 校验声明的 `sink_type`）。在 SeaTunnel 发行包中安装这两个连接器后，可使用 `bin/seatunnel.sh --config <file> -e local` 运行。

### 仅使用转换级规则

输入表 `test.abc` 包含 `id`（`bigint`）和 `name`（`string`）。输出保留相同数据行，并为 `name` 声明 `sink_type = "nvarchar2(10)"`。

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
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
              {
                name = "id"
                type = "bigint"
              },
              {
                name = "name"
                type = "string"
                sink_type = "nvarchar2(10)"
              }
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

### 转换级规则与表级规则组合

`test.abc` 匹配 `table_match_regex`，使用转换级规则；`test.xyz` 被其 `table_transform` 条目覆盖；`test.www` 不匹配任何规则，保持不变。

| 表 | `name` 的 sink 类型 | 有效规则 |
|----|---------------------|----------|
| `test.abc` | `nvarchar2(10)` | 转换级 `columns` |
| `test.xyz` | `varchar(64)` | 表级 `table_transform` 条目 |
| `test.www` | 不变（未设置） | 无匹配规则 |

```hocon
env {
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
    table_match_regex = "test[.]a.*"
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
              {
                name = "id"
                type = "bigint"
              },
              {
                name = "name"
                type = "string"
                sink_type = "nvarchar2(10)"
              }
            ]
          }
        },
        {
          table_path = "test.xyz"
          catalog_table_rule {
            table_path = "test.xyz"
            column_rule = [
              {
                name = "id"
                type = "bigint"
              },
              {
                name = "name"
                type = "string"
                sink_type = "varchar(64)"
              }
            ]
          }
        },
        {
          table_path = "test.www"
          catalog_table_rule {
            table_path = "test.www"
            column_rule = [
              {
                name = "id"
                type = "bigint"
              },
              {
                name = "name"
                type = "string"
              }
            ]
          }
        }
      ]
    }
  }
}
```

### 仅使用表级规则

未配置转换级 `columns` 规则。只有 `test.abc` 和 `test.xyz` 设置了目标类型，`test.www` 原样透传。

| 表 | `name` 的 sink 类型 |
|----|---------------------|
| `test.abc` | `nvarchar2(10)` |
| `test.xyz` | `varchar(64)` |
| `test.www` | 不变（未设置） |

```hocon
env {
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

sink {
  Assert {
    rules = {
      tables_configs = [
        {
          table_path = "test.abc"
          catalog_table_rule {
            table_path = "test.abc"
            column_rule = [
              {
                name = "id"
                type = "bigint"
              },
              {
                name = "name"
                type = "string"
                sink_type = "nvarchar2(10)"
              }
            ]
          }
        },
        {
          table_path = "test.xyz"
          catalog_table_rule {
            table_path = "test.xyz"
            column_rule = [
              {
                name = "id"
                type = "bigint"
              },
              {
                name = "name"
                type = "string"
                sink_type = "varchar(64)"
              }
            ]
          }
        },
        {
          table_path = "test.www"
          catalog_table_rule {
            table_path = "test.www"
            column_rule = [
              {
                name = "id"
                type = "bigint"
              },
              {
                name = "name"
                type = "string"
              }
            ]
          }
        }
      ]
    }
  }
}
```
