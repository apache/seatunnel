# 替换

> 替换转换插件

## 描述

Replace 用于替换指定字段中的匹配文本。默认 `is_regex = false`，此时 `pattern` 按字面量匹配；设置为 `true` 时，`pattern` 按 Java 正则表达式处理。字段值会先转换为字符串再进行替换。对于非字符串字段，替换结果是字符串，但输出模式仍保留原字段类型；建议对字符串字段使用 Replace，或先在上游转换字段类型，并确认下游能够接受该值。转换不会改变输入模式或表路径；null 值保持不变。

## 属性

| 名称 | 类型 | 是否必须 | 默认值 | 描述 |
|------|------|----------|---------|-------------|
| replace_fields | Array&lt;String&gt; | 是 | - | 要修改的非空字段列表。为兼容旧配置，也接受 `replace_field`。 |
| pattern | String | 是 | - | 要查找的字面量或正则表达式，具体取决于 `is_regex`。 |
| replacement | String | 是 | - | 用于替换每个匹配项的文本。 |
| is_regex | Boolean | 否 | `false` | 为 true 时，将 `pattern` 作为 Java 正则表达式处理。 |
| replace_first | Boolean | 否 | `false` | 正则模式下，true 只替换第一个匹配项；false 替换所有匹配项。字面量模式下忽略此项。 |
| table_match_regex | String | 否 | `.*` | 用于匹配表路径的正则表达式，决定转换级别规则适用的表。 |
| table_transform | Array&lt;Map&gt; | 否 | `[]` | 按精确 `table_path` 选择的完整单表规则。 |
| rule_match_mode | Enum | 否 | `FIRST_MATCH` | 控制重复 `table_path` 条目的行为。省略该项时拒绝重复路径，详见下文。 |
| common options | - | 否 | - | 转换插件的通用参数，例如 `plugin_input` 和 `plugin_output`，详见 [Transform Plugin](common-options/common-options.md)。 |

### replace_fields [Array&lt;String&gt;]

要修改的字段名非空列表，例如 `replace_fields = ["name", "title"]`。每个字段都必须存在于输入模式中。转换前，字段值会被转为字符串；null 值保持不变。

Replace 按字段在 `replace_fields` 中首次出现的顺序处理，每行的每个字段只处理一次。例如，`["name", "name"]` 与 `["name"]` 的效果相同。

为了向后兼容，仍接受旧配置 `replace_field = "name"`。新配置请使用 `replace_fields`。

输入模式刷新时，Replace 会重新解析配置的字段名。重排其他列不会改变选中的字段。如果模式刷新后缺少某个配置字段，转换会在处理后续数据行之前失败；重启作业前请更新 `replace_fields`。

### pattern [String]

要查找的文本。默认 `is_regex = false` 时按字面量匹配；`is_regex = true` 时按 Java 正则表达式编译。正则表达式无效时，转换初始化会失败。

### replacement [String]

用于替换匹配项的文本。正则模式下可使用 `$1` 等 Java 替换分组语法。

### is_regex [Boolean]

默认值为 `false`，此时 `pattern` 中的字符不具有正则表达式含义。设为 `true` 后，使用 Java 正则表达式匹配。

### replace_first [Boolean]

默认值为 `false`。在正则模式下，`false` 替换每个字段值中的所有匹配项，`true` 只替换第一个匹配项。字面量模式始终替换字面量内容的所有出现位置，此选项不影响字面量模式。

### table_match_regex [String]

用于匹配上游表路径的 Java 正则表达式，例如 `test.users`。默认 `.*` 匹配所有表路径。此选项决定转换级别规则适用的表，不限制显式配置的 `table_transform` 条目。

### table_transform [Array&lt;Map&gt;]

单表完整规则列表。每个条目都必须包含非空的 `table_path`（格式为 `databaseName[.schemaName].tableName`），以及必需的 `replace_fields`、`pattern` 和 `replacement`。可选项 `is_regex` 和 `replace_first` 在条目中省略时使用各自默认值，不会继承转换级别的配置。

条目通过精确表路径匹配，并优先于该表的转换级别规则。所有表都由条目覆盖时，可以省略转换级别规则；如果同时配置了转换级别规则，该规则必须完整。

### rule_match_mode [Enum]

控制多个 `table_transform` 条目使用相同精确 `table_path` 时的行为：

- 显式设置 `FIRST_MATCH`：按列表顺序只应用第一个匹配条目。
- 显式设置 `ALL_MATCH`：按列表顺序应用所有匹配条目；后一个条目会接收前一个条目的输出。

虽然该选项默认值为 `FIRST_MATCH`，但省略 `rule_match_mode` 时会拒绝重复路径。只有确实要使用重复路径时才需要显式设置。

### common options

使用 `plugin_input` 和 `plugin_output` 连接上游与下游插件。通用参数详见 [Transform Plugin](common-options/common-options.md)。

## 多表配置

对每张输入表，Replace 会先应用匹配的 `table_transform` 条目。如果没有条目，则仅当表路径匹配 `table_match_regex` 时应用转换级别规则。没有适用规则的表会原样通过。没有单表条目时必须配置转换级别规则；配置了条目后，转换级别规则可以省略，也可以配置成完整规则。

## 示例

以下是一个完整的批处理作业配置：将 `name` 中所有字面量空格替换为 `_`（`is_regex` 默认是 `false`）：

```hocon
env {
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    schema {
      fields {
        id = "int"
        name = "string"
      }
    }
    rows = [
      { kind = INSERT, fields = [1, "Joy Ding"] },
      { kind = INSERT, fields = [2, "Plain"] }
    ]
  }
}

transform {
  Replace {
    plugin_input = "fake"
    plugin_output = "replaced"
    replace_fields = ["name"]
    pattern = " "
    replacement = "_"
  }
}

sink {
  Console {
    plugin_input = "replaced"
  }
}
```

`FakeSource.rows` 提供固定输入，因此输出可复现：`Joy Ding` 会变成 `Joy_Ding`，`Plain` 则保持不变。

下面的完整作业为匹配 `test.a.*` 的表使用转换级别字面量规则，为 `test.xyz` 使用精确的正则规则，其他表原样通过。固定输入可以清楚展示这三种结果。正则规则会将每个 `name` 中第一段数字替换为 `#`：

```hocon
env {
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    tables_configs = [
      {
        schema = {
          table = "test.abc"
          columns = [
            { name = "id", type = "int" },
            { name = "name", type = "string" }
          ]
        }
        rows = [
          { kind = INSERT, fields = [1, "Joy Ding"] }
        ]
      },
      {
        schema = {
          table = "test.xyz"
          columns = [
            { name = "id", type = "int" },
            { name = "name", type = "string" }
          ]
        }
        rows = [
          { kind = INSERT, fields = [2, "A12B34"] }
        ]
      },
      {
        schema = {
          table = "test.www"
          columns = [
            { name = "id", type = "int" },
            { name = "name", type = "string" }
          ]
        }
        rows = [
          { kind = INSERT, fields = [3, "Plain"] }
        ]
      }
    ]
  }
}

transform {
  Replace {
    plugin_input = "fake"
    plugin_output = "replaced"
    table_match_regex = "test.a.*"
    replace_fields = ["name"]
    pattern = " "
    replacement = "_"
    table_transform = [{
      table_path = "test.xyz"
      replace_fields = ["name"]
      pattern = "[0-9]+"
      replacement = "#"
      is_regex = true
      replace_first = true
    }]
  }
}

sink {
  Console {
    plugin_input = "replaced"
  }
}
```

预期的 `name` 值如下：

| 表路径 | 输入值 | 输出值 |
|--------|--------|--------|
| `test.abc` | `Joy Ding` | `Joy_Ding` |
| `test.xyz` | `A12B34` | `A#B34` |
| `test.www` | `Plain` | `Plain`（原样通过） |

示例使用 FakeSource 的 `rows` 选项提供固定输入。

## 更新日志

### 新版本

- 添加替换转换连接器
