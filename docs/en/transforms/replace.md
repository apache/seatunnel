# Replace

> Replace transform plugin

## Description

Replace substitutes matching text in selected fields. Set `is_regex = false` (the default) to match the literal `pattern`, or set it to `true` to treat `pattern` as a Java regular expression. Field values are converted to strings for replacement. For a non-string field, the replacement result is a string while the output schema retains the original field type; use Replace on string fields or convert the value upstream and ensure the sink accepts it. The transform keeps the input schema and table path; null values pass through unchanged.

## Options

| Name | Type | Required | Default | Description |
|------|------|----------|---------|-------------|
| replace_fields | Array&lt;String&gt; | Yes | - | Non-empty list of fields to change. Legacy `replace_field` is accepted as a fallback. |
| pattern | String | Yes | - | Literal text or regular expression to find, depending on `is_regex`. |
| replacement | String | Yes | - | Text to use for each match. |
| is_regex | Boolean | No | `false` | When true, interpret `pattern` as a Java regular expression. |
| replace_first | Boolean | No | `false` | In regex mode, replace only the first match when true; otherwise replace every match. Ignored in literal mode. |
| table_match_regex | String | No | `.*` | Regular expression matched against upstream table paths for the transform-level rule. |
| table_transform | Array&lt;Map&gt; | No | `[]` | Complete per-table rules selected by exact `table_path`. |
| rule_match_mode | Enum | No | `FIRST_MATCH` | How duplicate `table_path` entries are handled. Omitting it rejects duplicate paths; see below. |
| common options | - | No | - | Common transform options such as `plugin_input` and `plugin_output`; see [Transform Plugin](common-options/common-options.md). |

### replace_fields [Array&lt;String&gt;]

The non-empty list of field names whose values should be changed, for example `replace_fields = ["name", "title"]`. Each field must exist in the input schema. Values are converted to strings before replacement; null values remain null.

For backward compatibility, the legacy option `replace_field = "name"` is accepted as a fallback. Prefer `replace_fields` in new configurations.

When the input schema is refreshed, Replace resolves the configured names again. Reordering other columns does not change which fields are selected. If a configured field is missing after a schema refresh, the refresh fails before subsequent rows are processed; update `replace_fields` before restarting the job.

### pattern [String]

The text to find. With the default `is_regex = false`, it is matched literally. With `is_regex = true`, it is compiled as a Java regular expression; an invalid expression fails when the transform is initialized.

### replacement [String]

The text used in place of each match. In regex mode, Java replacement-group syntax such as `$1` can be used.

### is_regex [Boolean]

Defaults to `false`, so characters in `pattern` have no regular-expression meaning. Set it to `true` to use Java regular-expression matching.

### replace_first [Boolean]

Defaults to `false`. In regex mode, `false` replaces all matches and `true` replaces only the first match in each field value. This option does not change literal mode, which replaces all occurrences of the literal pattern.

### table_match_regex [String]

A Java regular expression matched against the upstream table path, such as `test.users`. The default `.*` matches all table paths. It selects the tables to which the transform-level rule applies; it does not restrict explicit `table_transform` entries.

### table_transform [Array&lt;Map&gt;]

A list of complete per-table rules. Each entry must contain a non-blank `table_path` in the form `databaseName[.schemaName].tableName`, plus the required `replace_fields`, `pattern`, and `replacement` options. Optional `is_regex` and `replace_first` values use their defaults when omitted; they do not inherit values from the transform-level rule.

An entry uses exact table-path matching and takes precedence over the transform-level rule for that table. The transform-level rule can be omitted when every table is covered by an entry. If configured alongside entries, it must be complete.

### rule_match_mode [Enum]

Controls multiple `table_transform` entries with the same exact `table_path`:

- Explicit `FIRST_MATCH` applies only the first matching entry in list order.
- Explicit `ALL_MATCH` applies each matching entry in list order; each replacement receives the previous entry's output.

Although the option default is `FIRST_MATCH`, duplicate paths are rejected if `rule_match_mode` is omitted. Set it explicitly when duplicate paths are intentional.

### common options

Use `plugin_input` and `plugin_output` to connect this transform to upstream and downstream plugins. See [Transform Plugin](common-options/common-options.md) for common parameters.

## Multi-Table Configuration

For each input table, Replace applies the matching `table_transform` entry or entries first. If there is no entry, it applies the transform-level rule only when the table path matches `table_match_regex`. A table with no applicable rule passes through unchanged. The transform-level rule is required when there are no per-table entries; with entries, it may be omitted or configured as a complete rule.

## Examples

The following is a complete batch job. It replaces every literal space in `name` with `_` (`is_regex` defaults to `false`):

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

`FakeSource.rows` supplies fixed input values, so the output is reproducible: `Joy Ding` becomes `Joy_Ding`, while `Plain` is unchanged.

The following complete job uses a transform-level literal rule for paths matching `test.a.*`, an exact regex rule for `test.xyz`, and passes other tables through. The fixed source rows make all three outcomes visible. The regex rule replaces only the first run of digits in each `name` with `#`:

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

The expected `name` values are:

| Table path | Input | Output |
|------------|-------|--------|
| `test.abc` | `Joy Ding` | `Joy_Ding` |
| `test.xyz` | `A12B34` | `A#B34` |
| `test.www` | `Plain` | `Plain` (passed through) |

The examples use FakeSource's explicit `rows` option to provide fixed input values. The configurations were checked against the Replace option definitions, factory validation, and existing E2E fixtures, but were not run as part of this documentation-only change.

## Changelog

### new version

- Add Replace Transform Connector
