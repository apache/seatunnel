# TableMerge

> TableMerge transform plugin

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

The TableMerge transform merges several upstream tables into one table, for example the sharded tables `user_1`, `user_2`, ... of a database into a single table `user_all`. Every table that a TableMerge rule applies to is renamed to the target table path built from `database`, `schema` and `table`, and all tables with the same target path become one output table. The columns and field values are not changed, so the tables that are merged into the same target must have the same schema. Tables that no rule applies to are passed through unchanged. TableMerge supports multi-table configuration, see [Multi-Table Configuration](#multi-table-configuration).

## Key Features

- Merge sharded tables, or any tables with the same schema, into one target table
- Use several targets in one transform, for example by using `table_transform` entries with different target tables
- Tables that do not match any rule keep their original name
- Works on multiple tables in one transform, see [Multi-Table Transform](transform-multi-table.md)

## Options

| Name              | Type           | Required    | Default       | Description                                                                                                                                                           |
|-------------------|----------------|-------------|---------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| table             | String         | conditional | -             | Name of the target table. Required only when `table_transform` is unset or empty; each `table_transform` entry still requires its own `table`.                         |
| database          | String         | no          | -             | Database name of the target table.                                                                                                                                    |
| schema            | String         | no          | -             | Schema name of the target table.                                                                                                                                      |
| table_match_regex | String         | no          | `.*`          | Regex of the table paths that the transform level rule applies to.                                                                                                    |
| table_transform   | Array&lt;Map&gt; | no          | `[]`          | Per-table rules, see [Multi-Table Transform](transform-multi-table.md). Exact table-path entries take precedence over the regex.                                       |
| rule_match_mode   | String         | no          | `FIRST_MATCH` | How multiple `table_transform` entries with the same `table_path` are evaluated. Omitting it rejects duplicate entries; `FIRST_MATCH` selects the first one.           |
| common options    | -              | no          | -             | Transform plugin common parameters, see [Transform Plugin](common-options/common-options.md).                                                                         |

:::caution

All tables that are merged into the same target table must have the same fields, with the same names and types in the same order. Otherwise the job fails with `The schema of the tables to be merged must be the same`. The target table takes the schema of the first of these tables, including its primary key and constraint keys.

:::

:::caution

TableMerge changes the table identifier of the tables it merges. Do not use it in a job with `schema-changes.enabled = true`, see [Schema Evolution](../introduction/configuration/schema-evolution.md).

:::

### table [String]

The name of the target table, for example `table = "user_all"`. The value must not be blank.

Without a non-empty `table_transform` list, `table` is required. When `table_transform` is configured, the transform level `table` is optional: if it is not set, there is no transform level rule, and only the tables with a `table_transform` entry are merged. Each `table_transform` entry needs its own `table`.

The target table path is built from `database`, `schema` and `table`, leaving out the parts that are not set:

| database  | schema  | table      | Target table path         |
|-----------|---------|------------|---------------------------|
| `user_db` | -       | `user_all` | `user_db.user_all`        |
| `user_db` | `main`  | `user_all` | `user_db.main.user_all`   |
| -         | -       | `user_all` | `user_all`                |

The parts that are not set are not taken from the upstream table. Set `database` (and `schema`, if the sink uses schemas) when the sink needs them, for example when the sink table name is built from `${database_name}`.

### database [String]

The database name of the target table, see [table](#table-string). It is optional. If `database` is set at the transform level, `table` must be set there as well, otherwise the job is rejected when it is submitted.

### schema [String]

The schema name of the target table, see [table](#table-string). It is optional. If `schema` is set at the transform level, `table` must be set there as well, otherwise the job is rejected when it is submitted.

### table_match_regex [String]

A regular expression matched against the whole upstream table path, for example `source.user_.*` or `database.schema.table`. The transform level rule (`table`, `database` and `schema` outside of `table_transform`) is applied only to the tables that match. The default `.*` matches every table. Tables that match neither this regex nor a `table_transform` entry are passed through unchanged.

`table_match_regex` does not create a rule on its own: if it is set without the transform level `table`, there is no transform level rule, and in a `table_transform` configuration the tables without an entry stay unchanged.

Note that this refers to the real upstream table path, not to `plugin_input` or `plugin_output`.

### table_transform [Array&lt;Map&gt;]

A list of per-table rules. Each entry must contain `table_path` in the form `databaseName[.schemaName].tableName` (matched exactly, it must not be blank) and a complete TableMerge rule for that table: a non-blank `table`, and optionally `database` and `schema`.

An entry does not inherit `database` or `schema` from the transform level: set them in the entry if the target table path needs them. When a table has an entry in `table_transform`, the transform level rule is not applied to it, even if the table matches `table_match_regex`. Entries with the same target table path are merged into one table, see [Multi-Table Configuration](#multi-table-configuration).

### rule_match_mode [String]

Controls what happens when several `table_transform` entries have the same `table_path`. Supported values are `FIRST_MATCH` (apply only the first matching entry) and `ALL_MATCH` (apply all matching entries in order, each one receiving the output of the previous one, so the last matching entry decides the target table).

If `rule_match_mode` is not set, duplicate `table_path` entries are rejected. Set it explicitly to `FIRST_MATCH` or `ALL_MATCH` when several entries use the same `table_path`.

### common options

Transform plugin common parameters, please refer to [Transform Plugin](common-options/common-options.md) for details.

## Multi-Table Configuration

When the upstream source outputs several tables (for example JDBC or MySQL-CDC), one TableMerge transform can handle all of them. For each input table, the rule is selected in this order:

1. If the table has one or more `table_transform` entries, they are used according to `rule_match_mode`. Entries in `table_transform` take precedence over the transform level rule, even when the table does not match `table_match_regex`.
2. Otherwise, if the transform level `table` is configured and the table path matches `table_match_regex`, the transform level rule is applied.
3. Otherwise, the table is passed through unchanged.

Every entry must be a complete single-table rule (`table_path` plus `table`, and optionally `database` and `schema`). The transform level rule is optional when `table_transform` is configured: when only `table_transform` is configured, the tables without an entry stay unchanged. After the rules are applied, all tables with the same target table path are merged into one output table.

The configuration below merges the `test.user_*` tables into `sink.user_all` with the transform level rule, merges `test.order_1` and `test.order_2` into `sink.order_all` with per-table rules, and leaves `test.xyz` unchanged. The Assert sink checks the number of rows of each output table:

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

    # transform level rule: applies to test.user_1 and test.user_2
    table_match_regex = "test.user_.*"
    database = "sink"
    table = "user_all"

    # per-table rules: test.order_1 and test.order_2 have the same target, so they are merged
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

Result of each table:

| Input table  | Rule applied                                   | Output table     |
|--------------|------------------------------------------------|------------------|
| test.user_1  | transform level rule (matches `test.user_.*`)  | `sink.user_all`  |
| test.user_2  | transform level rule (matches `test.user_.*`)  | `sink.user_all`  |
| test.order_1 | `table_transform` entry                        | `sink.order_all` |
| test.order_2 | `table_transform` entry                        | `sink.order_all` |
| test.xyz     | none                                           | `test.xyz`       |

The transform outputs three tables: `sink.user_all` with 6 rows, `sink.order_all` with 4 rows and `test.xyz` with 5 rows.

## Example

### Merge sharded tables

The source outputs the sharded tables `test.user_1` and `test.user_2` with 3 rows each, and a table `test.xyz` with 5 rows:

| Table       | Fields               | Rows |
|-------------|----------------------|------|
| test.user_1 | id bigint, name string | 3  |
| test.user_2 | id bigint, name string | 3  |
| test.xyz    | id bigint, age int     | 5  |

To merge the two `user` tables into `sink.user_all`, add a `TableMerge` transform whose `table_match_regex` matches only them. The Assert sink checks the number of rows of each output table:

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

The transform outputs two tables:

| Table         | Fields                 | Rows |
|---------------|------------------------|------|
| sink.user_all | id bigint, name string | 6    |
| test.xyz      | id bigint, age int     | 5    |

### Merge sharded tables from MySQL-CDC into MySQL

Tables that match neither `table_match_regex` nor a `table_transform` entry are passed through unchanged. In the example below, `source.shop` does not match `source.user_.*`, so it keeps its original name while `source.user_1` and `source.user_2` are merged into `user_db.user_all`. The JDBC sink builds the target database and table names from each table with `${database_name}` and `${table_name}`, so the merged rows are written to `user_all` in the database `user_db` and the rows of `source.shop` to `shop` in the database `source`. Replace the connection settings with your own.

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

### Multiple tables

The `env`, `source` and `sink` blocks are the same as in [Multi-Table Configuration](#multi-table-configuration), only the `transform` block and the expected output tables change. Assume the source outputs `test.user_1`, `test.user_2`, `test.order_1`, `test.order_2` and `test.xyz`.

**1. Transform level rule only.** The rule applies to the tables that match `table_match_regex`. `test.user_1` and `test.user_2` are merged into `sink.user_all`, the other tables stay unchanged.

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

**2. Transform level rule plus per-table rules.** See the complete job in [Multi-Table Configuration](#multi-table-configuration).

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

**3. Per-table rules only.** There is no transform level `table`, so only the tables with an entry are changed: `test.user_1` and `test.user_2` are merged into `sink.user_all`, and all other tables stay unchanged.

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
