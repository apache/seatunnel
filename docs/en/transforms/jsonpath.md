# JsonPath

> JSON path extraction transform plugin

## Support Those Engines

> SeaTunnel Zeta<br/>
> Flink<br/>
> Spark<br/>

## Description

JsonPath extracts values from JSON data in a specified input field and appends them as output fields of the specified types (replacing an existing field if the destination name already exists). Each extraction rule specifies a source field, a JSONPath expression, and a destination field. For example, it can extract a user ID from an event payload for use by subsequent transforms or sinks. JsonPath supports multi-table configuration. See [Multi-Table Configuration](#multi-table-configuration).

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| columns | Array&lt;Map&gt; | Conditional | - | Transform-level extraction rules mapping JSONPath expressions to output fields. |
| row_error_handle_way | Enum | No | `FAIL` | Determines how to handle a row when the failing column has no explicit policy. |
| table_match_regex | String | No | `.*` | Regular expression for upstream table paths to which the transform-level rule applies. |
| table_transform | Array&lt;Map&gt; | No | `[]` | Complete per-table extraction rules. See [Multi-Table Transform](transform-multi-table.md). |
| rule_match_mode | Enum | No | `FIRST_MATCH` | Determines how multiple `table_transform` entries with the same `table_path` are matched. |
| common options | - | No | - | Common transform parameters. See [Transform Plugin](common-options/common-options.md). |

:::caution

A non-empty transform-level `columns` list is required when `table_transform` is omitted or set to `[]`. The transform-level `columns` can be omitted when `table_transform` is non-empty. Each per-table rule and any configured transform-level rule must contain a non-empty `columns` list.

:::

### columns [Array&lt;Map&gt;]

Extraction rules. Each entry reads an input field and extracts one or more values from it.

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| src_field | String | Yes | - | Existing input field containing JSON data. |
| path | String or Array&lt;String&gt; | Yes | - | A JSONPath expression or an array of expressions. |
| dest_field | String or Array&lt;String&gt; | Yes | - | An output field name or an array of names. |
| dest_type | String or Array&lt;String&gt; | Optional for a single output | `string` | SeaTunnel type of each output field. |
| column_error_handle_way | Enum | No | - | Error policy for the output fields of this entry. Inherits the row policy when omitted. |

- `src_field` supports `STRING`, `BYTES`, `ARRAY`, `MAP`, and `ROW`. A `ROW` is read as an array in schema field order. For example, `$[0]` selects the first field.
- `path`, `dest_field`, and `dest_type` correspond by position. For multiple output fields, all three must be arrays of equal length. For example, to extract two values from `payload`, set `path = ["$.user.id", "$.user.name"]`, `dest_field = ["user_id", "user_name"]`, and `dest_type = ["int", "string"]`. See [Schema Feature](../introduction/concepts/schema-feature.md) for supported type syntax.
- `column_error_handle_way` takes precedence over the row policy. Available values are `FAIL` (fails the job), `SKIP` (sets the failing destination field to `null`), and `SKIP_ROW` (discards the entire row). `ROUTE_TO_TABLE` is also accepted at column level and behaves like `FAIL`: the error propagates and no routing happens. See [Configure Error Data Handling](#configure-error-data-handling) for applicable errors.

### row_error_handle_way [Enum]

Row-level error policy. Available values are `FAIL` (the default, fails the job) and `SKIP` (discards the failing row). Applies when the failing column has no `column_error_handle_way` configured.

:::info

The configuration accepts `ROUTE_TO_TABLE`. If this policy applies to an error, JsonPath propagates the error without routing the record. Valid rows are processed as usual.

:::

### table_match_regex [String]

Regular expression matched against upstream table paths. The transform-level rule (`columns` outside `table_transform`) applies only to matching tables. The default `.*` matches all tables.

Tables with an exact match in `table_transform` use the per-table rule first and are unaffected by this regular expression.

### table_transform [Array&lt;Map&gt;]

Per-table extraction rules. Each entry must contain a non-blank `table_path` and a non-empty `columns` list. The `table_path` must exactly match the actual full upstream table path, such as `databaseName.tableName` or `databaseName.schemaName.tableName`. If the upstream table path contains only a table name, use that name, such as `orders`.

A per-table rule can set its own `row_error_handle_way`, which defaults to `FAIL` when omitted. When a table has a matching entry in `table_transform`, the transform-level rule does not apply to that table. See [Multi-Table Configuration](#multi-table-configuration).

### rule_match_mode [Enum]

Controls how multiple `table_transform` entries with the same `table_path` are processed:

- `FIRST_MATCH`: Applies only the first matching rule in list order.
- `ALL_MATCH`: Applies all matching rules in list order, passing each rule's output to the next rule.

If `rule_match_mode` is not explicitly set, duplicate `table_path` entries are rejected. When multiple entries use the same `table_path`, explicitly set `FIRST_MATCH` or `ALL_MATCH`.

### common options

For common transform parameters, see [Transform Plugin](common-options/common-options.md).

## Multi-Table Configuration

When the upstream source outputs multiple tables, SeaTunnel selects matching rules independently for each table:

1. **Per-table rules take precedence**: If the table path matches a `table_transform` entry, use that per-table rule.
2. **Then match the transform-level rule**: Otherwise, if transform-level `columns` is configured and the table path matches `table_match_regex`, use the transform-level rule.
3. **Pass through the remaining tables**: Tables matching neither rule retain their original schema and rows and pass directly downstream.

See [Multi-Table Transform](transform-multi-table.md) for shared configuration details.

## Example

### Multiple tables

Both input tables have a `STRING` field named `payload`:

| Table | payload |
| --- | --- |
| `demo.orders` | `{"user":{"id":42,"name":"Ada"}}` |
| `demo.refunds` | `{"user":{"id":7,"name":"Lin"}}` |

#### 1. Transform-level rule only

Save the following batch configuration as `jsonpath.conf`. Run `bin/seatunnel.sh --config jsonpath.conf -e local` from the SeaTunnel installation directory. The default `table_match_regex` (`.*`) makes both tables use the same extraction rule:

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

Both tables retain the original `payload` field. The output is:

| Table | Appended field |
| --- | --- |
| `demo.orders` | `user_id` (INT) = `42` |
| `demo.refunds` | `user_id` (INT) = `7` |

#### 2. Transform-level and per-table rules

In the batch job above, replace the entire `transform` block with the following and run it again:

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

Both tables retain the original `payload` field. The output is:

| Table | Appended field |
| --- | --- |
| `demo.orders` | `user_id` (INT) = `42` |
| `demo.refunds` | `user_name` (STRING) = `"Lin"` |

#### 3. Per-table rules only

In the same batch job, replace the entire `transform` block with the following (omitting transform-level `columns`):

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

The output is:

| Table | Output fields |
| --- | --- |
| `demo.orders` | Original `payload` only |
| `demo.refunds` | Original `payload` and `user_name` (STRING) = `"Lin"` |

## Configure Error Data Handling

Configure `row_error_handle_way` and `column_error_handle_way` (both optional) to control how abnormal data is handled.

### Policy precedence and behavior

- **Policy precedence**: An explicit column policy takes precedence over the row policy. For example, even when the row policy is `SKIP`, an error in a column configured with `column_error_handle_way = FAIL` fails the job.
- **Actions**:
  - Column `SKIP`: Sets the failing destination field to `null` and continues processing other columns in the row.
  - Column `SKIP_ROW` / row `SKIP`: Discards the entire row.
  - Column `FAIL` / row `FAIL` (default): Immediately fails the job.
  - `ROUTE_TO_TABLE`: Propagates the error when this policy applies, without routing the record.

### Scope and limitations

- **Handled errors**: Applies only to JSONPath path-reading errors and recognized data conversion failures (including numbers, dates/times, binary data, and their nested conversions).
- **Errors that cannot be skipped**: The following errors cannot be skipped through `SKIP` or `SKIP_ROW` and directly fail the job:
  - Invalid configured JSONPath expressions.
  - Unsupported type conversions, such as invalid `float_vector` structures or non-numeric vector elements.
  - Unexpected programming errors, configuration errors, or fatal JVM errors.

### Diagnostics and privacy protection

To avoid exposing sensitive business data in logs, JsonPath error diagnostics and skip logs follow these rules:

- **Redaction scope**: For path-reading errors and recognized value-conversion failures, JsonPath omits source records, extracted values, JSONPath expressions, and original exception details from its diagnostics and skip logs. If JsonPath throws an `ErrorDataTransformException` for a path-reading error, it attaches a sanitized `JsonPathException` as the cause. For a recognized value-conversion failure, it reports a separate sanitized diagnostic and leaves the cause unset. Unrecognized conversion exceptions and fatal errors propagate without redaction by JsonPath.
- **Available diagnostic fields**:
  - **Field identifiers**: Only safe source/destination field names are shown. Names outside `[A-Za-z_][A-Za-z0-9_]{0,63}` appear as `<redacted>`.
  - **Column index (`column_index`)**: Starts at `0` and identifies the flattened output field position, including fields expanded from arrays in a single `columns` entry. It identifies the column even when its name is redacted.
  - **Error category**: Path-reading errors report the exception type. Recognized conversion failures use error code `JSONPATH_ERROR_CODE-07`, the destination SQL type, and the generic `data conversion failure` category.

### Example: Skip an invalid converted value

For input `{"amount":"invalid","description":"retained"}` in `json_data`, the following configuration sets `amount` to `null`, retains `description`, and lets the job continue:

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

## Changelog

### New version

- Add JsonPath Transform
