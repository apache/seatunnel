# JSON 路径提取

> JSON 路径提取转换插件

## 支持的引擎

> SeaTunnel Zeta<br/>
> Flink<br/>
> Spark<br/>

## 描述

JsonPath 从输入行指定字段包含的 JSON 数据中提取值，并追加为指定类型的输出字段（若目标字段名已存在，则替换该字段）。每条提取规则需指定源字段、JSONPath 表达式和目标字段。例如，可以从事件的 JSON 内容中提取用户 ID，作为后续转换或写入的列。JsonPath 支持多表配置，参见 [多表配置](#多表配置)。

## 选项

| 名称 | 类型 | 是否必须 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| columns | Array&lt;Map&gt; | 条件必填 | - | 转换级别提取规则列表，将 JSONPath 表达式映射到输出字段。 |
| row_error_handle_way | Enum | 否 | `FAIL` | 当出错列未设置显式策略时，决定如何处理该行。 |
| table_match_regex | String | 否 | `.*` | 转换级别规则所适用的上游表路径正则表达式。 |
| table_transform | Array&lt;Map&gt; | 否 | `[]` | 针对单表的完整提取规则列表，参见 [多表转换](transform-multi-table.md)。 |
| rule_match_mode | Enum | 否 | `FIRST_MATCH` | 当多个 `table_transform` 条目的 `table_path` 相同时，决定它们的匹配方式。 |
| common options | - | 否 | - | 转换插件的通用参数，参见 [Transform Plugin](common-options/common-options.md)。 |

:::caution

`table_transform` 未配置或为 `[]` 时，必须提供非空的转换级别 `columns`。`table_transform` 非空时，可以省略转换级别的 `columns`。每个单表规则以及已配置的转换级别规则都必须包含非空的 `columns` 列表。

:::

### columns [Array&lt;Map&gt;]

提取规则列表，每个列表项读取一个输入字段，并从中提取一个或多个值。

| 名称 | 类型 | 是否必须 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| src_field | String | 是 | - | 包含 JSON 数据的已有输入字段。 |
| path | String 或 Array&lt;String&gt; | 是 | - | 单个 JSONPath 表达式或表达式数组。 |
| dest_field | String 或 Array&lt;String&gt; | 是 | - | 输出字段名或字段名数组。 |
| dest_type | String 或 Array&lt;String&gt; | 单个输出时可省略 | `string` | 各输出字段的 SeaTunnel 类型。 |
| column_error_handle_way | Enum | 否 | - | 当前配置项输出字段的错误处理策略。省略时继承行级策略。 |

- `src_field` 支持 `STRING`、`BYTES`、`ARRAY`、`MAP` 和 `ROW` 类型。其中 `ROW` 按表结构中的字段顺序读取为数组，例如 `$[0]` 表示选择第一个字段。
- `path`、`dest_field` 和 `dest_type` 按位置一一对应。输出多个字段时，这三项都必须提供长度相同的数组。例如，从同一个 `payload` 字段提取两个值时，可设置 `path = ["$.user.id", "$.user.name"]`、`dest_field = ["user_id", "user_name"]` 和 `dest_type = ["int", "string"]`。支持的类型写法参见 [表结构配置](../introduction/concepts/schema-feature.md)。
- `column_error_handle_way` 优先于行级策略，可选值为 `FAIL`（使作业失败）、`SKIP`（将出错的目标字段设为 `null`）和 `SKIP_ROW`（丢弃整行）。列级同样接受 `ROUTE_TO_TABLE`，其行为与 `FAIL` 一致：异常继续向上传播，不会真正路由到表。适用的错误类型参见 [配置异常数据处理策略](#配置异常数据处理策略)。

### row_error_handle_way [Enum]

行级错误处理策略。可选值为 `FAIL`（默认值，使作业失败）和 `SKIP`（丢弃出错的行）。当出错列未配置 `column_error_handle_way` 时生效。

:::info

配置项接受 `ROUTE_TO_TABLE`。当发生错误且适用此策略时，JsonPath 会传播异常，不会路由记录。正常数据行照常处理。

:::

### table_match_regex [String]

与上游表路径进行匹配的正则表达式。转换级别规则（位于 `table_transform` 之外的 `columns`）只会应用于匹配的表。默认值 `.*` 匹配所有表。

在 `table_transform` 中有精确匹配条目的表，优先使用单表规则，不受此正则表达式影响。

### table_transform [Array&lt;Map&gt;]

针对单表的提取规则列表。每个条目必须包含非空白的 `table_path` 以及非空的 `columns` 列表。`table_path` 必须与上游表的实际完整路径精确匹配，例如 `databaseName.tableName` 或 `databaseName.schemaName.tableName`。如果上游表路径只有表名，则填写该表名，例如 `orders`。

单表规则可以设置独立的 `row_error_handle_way`，省略时默认使用 `FAIL`。当某张表在 `table_transform` 中有对应条目时，转换级别规则不会应用于该表。参见 [多表配置](#多表配置)。

### rule_match_mode [Enum]

控制当多个 `table_transform` 条目的 `table_path` 相同时的处理方式：

- `FIRST_MATCH`：按列表顺序只应用第一条匹配的规则。
- `ALL_MATCH`：按列表顺序应用所有匹配的规则，前一条规则的输出将作为下一条规则的输入。

如果未显式设置 `rule_match_mode`，重复的 `table_path` 条目会被拒绝。当多个条目使用相同的 `table_path` 时，请显式设置为 `FIRST_MATCH` 或 `ALL_MATCH`。

### common options

转换插件的通用参数，请参考 [Transform Plugin](common-options/common-options.md) 了解详情。

## 多表配置

当上游数据源输出多张表时，SeaTunnel 为每张上游表独立选择匹配规则：

1. **优先匹配单表规则**：如果表路径匹配 `table_transform` 中的某项，使用该单表规则。
2. **其次匹配转换级别规则**：否则，如果已配置转换级别的 `columns`，且表路径匹配 `table_match_regex`，使用转换级别规则。
3. **其余表透传**：不匹配上述任何规则的表，将保留原有表结构和数据行直接传给下游。

共享配置的详细说明参见 [多表转换](transform-multi-table.md)。

## 示例

### 多表

两张输入表各有一个名为 `payload` 的 `STRING` 字段：

| 表 | payload |
| --- | --- |
| `demo.orders` | `{"user":{"id":42,"name":"Ada"}}` |
| `demo.refunds` | `{"user":{"id":7,"name":"Lin"}}` |

#### 1. 只配置转换级别规则

将下面的批处理配置保存为 `jsonpath.conf`。在 SeaTunnel 安装目录下运行 `bin/seatunnel.sh --config jsonpath.conf -e local`。默认的 `table_match_regex`（`.*`）会使两张表应用相同的提取规则：

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  FakeSource {
    tables_configs = [
      {
        schema {
          table = "demo.orders"
          fields { payload = string }
        }
        rows = [
          { kind = INSERT, fields = ["""{"user":{"id":42,"name":"Ada"}}"""] }
        ]
      },
      {
        schema {
          table = "demo.refunds"
          fields { payload = string }
        }
        rows = [
          { kind = INSERT, fields = ["""{"user":{"id":7,"name":"Lin"}}"""] }
        ]
      }
    ]
  }
}

transform {
  JsonPath {
    columns = [
      { src_field = "payload", path = "$.user.id", dest_field = "user_id", dest_type = "int" }
    ]
  }
}

sink {
  Console {}
}
```

两张表都保留原有的 `payload` 字段，输出结果如下：

| 表 | 新增字段 |
| --- | --- |
| `demo.orders` | `user_id`（INT）= `42` |
| `demo.refunds` | `user_id`（INT）= `7` |

#### 2. 同时配置转换级别规则和单表规则

在上面的批处理作业中，用下面的配置替换整个 `transform` 块并重新运行：

```hocon
transform {
  JsonPath {
    columns = [
      { src_field = "payload", path = "$.user.id", dest_field = "user_id", dest_type = "int" }
    ]
    table_transform = [
      {
        table_path = "demo.refunds"
        columns = [
          { src_field = "payload", path = "$.user.name", dest_field = "user_name" }
        ]
      }
    ]
  }
}
```

两张表都保留原有的 `payload` 字段，输出结果如下：

| 表 | 新增字段 |
| --- | --- |
| `demo.orders` | `user_id`（INT）= `42` |
| `demo.refunds` | `user_name`（STRING）= `"Lin"` |

#### 3. 只配置单表规则

在同一个批处理作业中，用下面的配置替换整个 `transform` 块（省略转换级别的 `columns`）：

```hocon
transform {
  JsonPath {
    table_transform = [
      {
        table_path = "demo.refunds"
        columns = [
          { src_field = "payload", path = "$.user.name", dest_field = "user_name" }
        ]
      }
    ]
  }
}
```

输出结果如下：

| 表 | 输出字段 |
| --- | --- |
| `demo.orders` | 只有原有的 `payload` |
| `demo.refunds` | 原有的 `payload` 和 `user_name`（STRING）= `"Lin"` |

## 配置异常数据处理策略

通过配置 `row_error_handle_way` 与 `column_error_handle_way`（均为非必填项），可以控制异常数据的处理方式。

### 策略优先级与行为

- **策略优先级**：显式的列级策略优先于行级策略。例如，即使行级策略设为 `SKIP`，配置了 `column_error_handle_way = FAIL` 的列出错时仍会导致作业失败。
- **处理动作**：
  - 列级 `SKIP`：将失败的目标字段设为 `null`，并继续处理同行的其他列。
  - 列级 `SKIP_ROW` / 行级 `SKIP`：丢弃整行数据。
  - 列级 `FAIL` / 行级 `FAIL`（默认）：立即使作业失败。
  - `ROUTE_TO_TABLE`：当发生错误且适用此策略时，传播异常，不路由记录。

### 适用范围与限制

- **可捕获的异常**：仅适用于 JSONPath 路径读取错误，以及可识别的数据类型转换失败（包括数字、日期/时间、二进制数据及其嵌套结构转换）。
- **不可跳过的异常**：以下错误无法通过 `SKIP` 或 `SKIP_ROW` 跳过，会直接导致作业失败：
  - 非法的 JSONPath 配置路径。
  - 不支持的类型转换，例如无效的 `float_vector` 结构或包含非数值的向量元素。
  - 意外的程序错误、配置错误或致命的 JVM 错误。

### 诊断信息与隐私保护

为避免在日志中泄露敏感业务数据，JsonPath 的错误诊断和跳过日志遵循以下规则：

- **脱敏范围**：对于路径读取错误和可识别的值转换失败，JsonPath 的诊断信息和跳过日志会省略源记录、提取值、JSONPath 表达式和原始异常详情。路径读取错误若以 `ErrorDataTransformException` 抛出，会附带脱敏后的 `JsonPathException` 作为异常原因。可识别的值转换失败会生成单独的脱敏诊断信息，不附带异常原因。未识别的转换异常和致命错误会直接传播，不经过 JsonPath 脱敏。
- **可查看的定位字段**：
  - **字段标识符**：仅输出安全的源/目标字段名；不符合 `[A-Za-z_][A-Za-z0-9_]{0,63}` 规范的字段名会显示为 `<redacted>`。
  - **列索引（`column_index`）**：从 `0` 开始，表示展开后的输出字段位置（包含同一 `columns` 配置项中由数组展开的字段），即使字段名被脱敏也可据此定位具体列。
  - **错误分类**：路径读取错误会输出异常类型；可识别的数据转换失败统一使用错误码 `JSONPATH_ERROR_CODE-07`、目标 SQL 类型以及通用的 `data conversion failure` 类别。

### 示例：跳过无法转换的值

当 `json_data` 字段的输入为 `{"amount":"invalid","description":"retained"}` 时，以下配置会将 `amount` 设为 `null`，同时保留 `description` 并使作业继续运行：

```hocon
transform {
  JsonPath {
    row_error_handle_way = FAIL
    columns = [
      { src_field = "json_data", path = "$.amount", dest_field = "amount", dest_type = "int", column_error_handle_way = SKIP },
      { src_field = "json_data", path = "$.description", dest_field = "description", dest_type = "string" }
    ]
  }
}
```

## 更新日志

### 新版本

- 添加 JsonPath 转换
