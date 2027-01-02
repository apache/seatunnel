# DefineSinkType

## Support Those Engines

> SeaTunnel Zeta<br/>
> Flink<br/>
> Spark

## Description

DefineSinkType declares the target storage type (`sinkType`) of selected columns in the produced catalog schema. Use it when a sink enables save mode automatic table creation and you want specific columns created with an explicit sink-side type (for example `nvarchar2(10)` or `datetime(6)`). It does not modify row values, table identifiers, primary keys, or constraint keys: rows pass through unchanged, and columns not listed in `columns` keep their existing schema definition.

:::caution
Every column listed in `columns` must exist in the upstream table schema; otherwise transform initialization fails with an `IllegalArgumentException`. Note also that DefineSinkType is not listed as supporting `schema-changes.enabled = true` (see [Schema Evolution](../introduction/configuration/schema-evolution.md)).
:::

## Options

| Name | Type | Required | Default | Description |
|------|------|----------|---------|-------------|
| columns | Array&lt;Map&gt; | Conditional | - | Column sink-type definitions; each entry must contain non-blank `column` and `type` strings, with no duplicate `column` names. Required when `table_transform` is unset or empty. |
| table_match_regex | String | No | `.*` | Regex matched against the full upstream table path to select tables for the transform-level rule. |
| table_transform | Array&lt;Map&gt; | No | `[]` | Complete per-table rules selected by exact `table_path`. See [Multi-Table Transform](transform-multi-table.md). |
| rule_match_mode | Enum | No | `FIRST_MATCH` | How multiple `table_transform` entries sharing the same exact `table_path` are evaluated. See the duplicate-path behavior below. |
| common options | - | No | - | Common transform plugin parameters such as `plugin_input` and `plugin_output`. See [Transform Plugin](common-options/common-options.md). |

### columns [Array&lt;Map&gt;]

A list of column type mappings to apply to the matched table schema. Each entry is a map with the following fields:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `column` | String | Yes | Name of an existing column in the upstream table. Must not be null or blank, and must be unique within the same `columns` list. |
| `type` | String | Yes | Target sink storage type string (for example `nvarchar2(10)`, `varchar(64)`, or `datetime(6)`). Must not be null or blank. |

Validation rules (checked in `DefineSinkTypeTransformFactory#optionRule()` and `DefineSinkTypeTransform`):

- When `table_transform` is unset or empty (`[]`), `columns` is required at the transform level and must be non-empty.
- When `table_transform` is non-empty, `columns` at the transform level may be omitted. If provided, it must still be non-empty and satisfy the same entry and uniqueness rules.
- Each `table_transform` entry must independently specify a valid non-empty `columns` list.
- Every `column` name must exist in the schema of each table to which the rule applies, or initialization throws an `IllegalArgumentException`.
- Unlisted columns in a table retain their original column definition (and any existing `sinkType`).

### table_match_regex [String]

A Java regular expression matched against the full upstream table path (for example `test.abc` or `database.schema.table`). The default `.*` matches all table paths. This matches the catalog table path rather than the dataset name in `plugin_input` or `plugin_output`.

This option only selects tables for the transform-level `columns` rule. It does not restrict explicit `table_transform` entries, and it has no effect when transform-level `columns` is omitted.

### table_transform [Array&lt;Map&gt;]

A list of per-table rules; the default is `[]`. Each entry must contain a non-blank exact `table_path` (not a regular expression) and a complete, valid `columns` list.

Each entry replaces the transform-level rule for its table—it does not inherit transform-level `columns`. A matching entry takes precedence over the transform-level rule even if the table does not match `table_match_regex`.

### rule_match_mode [Enum]

Controls what happens when multiple `table_transform` entries share the same exact `table_path`:

- Explicit `FIRST_MATCH`: apply only the first matching entry in list order.
- Explicit `ALL_MATCH`: chain all matching entries in list order. Later entries can set additional columns' `sinkType` or overwrite the `sinkType` set by an earlier entry for the same column.

:::info Note
Although the default value of `rule_match_mode` is `FIRST_MATCH`, omitting `rule_match_mode` rejects duplicate `table_path` entries during initialization with an `IllegalStateException`. Set `rule_match_mode` explicitly if repeated `table_path` entries are intentional.
:::

### common options

Use `plugin_input` and `plugin_output` to wire this transform between upstream and downstream plugins. See [Transform Plugin](common-options/common-options.md) for common transform parameters.

## Multi-Table Configuration

For each upstream table, DefineSinkType selects the effective rule in this order:

1. Use the matching `table_transform` entry or entries according to `rule_match_mode`.
2. Otherwise, apply the transform-level `columns` rule if it is configured and the table path matches `table_match_regex`.
3. Otherwise, pass the table and its schema through unchanged.

When only `table_transform` is configured, tables without a matching entry remain unchanged. See [Multi-Table Transform](transform-multi-table.md) for shared multi-table matching rules.

## Examples

These complete batch configurations use FakeSource and Assert (which verifies the declared `sink_type` via `catalog_table_rule`). Install those connectors in your SeaTunnel distribution before running a configuration with `bin/seatunnel.sh --config <file> -e local`.

### Transform-level rule only

Input table `test.abc` has columns `id` (`bigint`) and `name` (`string`). Output keeps the same row data and declares `sink_type = "nvarchar2(10)"` on `name`.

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

### Transform-level rule with per-table rules

`test.abc` matches `table_match_regex` and uses the transform-level rule. `test.xyz` is overridden by its `table_transform` entry. `test.www` does not match either rule and remains unchanged.

| Table | `name` sink type | Effective rule |
|-------|------------------|----------------|
| `test.abc` | `nvarchar2(10)` | Transform-level `columns` |
| `test.xyz` | `varchar(64)` | Per-table `table_transform` entry |
| `test.www` | unchanged (unset) | No matching rule |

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

### Per-table rules only

There is no transform-level `columns` rule. Only `test.abc` and `test.xyz` receive declared sink types; `test.www` passes through unchanged.

| Table | `name` sink type |
|-------|------------------|
| `test.abc` | `nvarchar2(10)` |
| `test.xyz` | `varchar(64)` |
| `test.www` | unchanged (unset) |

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
