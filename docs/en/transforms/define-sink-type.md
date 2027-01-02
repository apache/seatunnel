# Define Sink Type

> DefineSinkType transform plugin

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Description

The DefineSinkType transform sets the storage type that a sink should use for some columns when it creates the target table. The SeaTunnel data type of each column and the row values stay exactly the same: only the column metadata (the column's sink type) is changed. Use it when the type that the sink derives from the SeaTunnel data type is not the one you want, for example to create a `STRING` column as `varchar(64)` instead of the sink's default mapping. The declared type is only used when the sink creates the target table: it never alters the schema of an existing table, and whether the sink creates the table depends on its `schema_save_mode`, see the caution below. DefineSinkType supports multi-table configuration, see [Multi-Table Configuration](#multi-table-configuration).

:::caution

For sinks that use the default schema save mode handling, for example JDBC, the declared types are applied as follows:

- `CREATE_SCHEMA_WHEN_NOT_EXIST`: a missing table is created with the declared types. The schema of an existing table is kept unchanged, so the declared types have no effect on it.
- `RECREATE_SCHEMA`: when the job is submitted as a new job, an existing table is **dropped together with all of its data** and created again with the declared types. Do not use this mode only to change column types of a table that holds data you want to keep. When the job is restored, an existing table is kept, as with `CREATE_SCHEMA_WHEN_NOT_EXIST`, and only a missing table is created.
- `ERROR_WHEN_SCHEMA_NOT_EXIST` and `IGNORE`: the sink does not create the table, so the declared types are not used.

The schema save mode only decides what happens to the table definition. The existing rows of the table are handled separately by `data_save_mode`, which a newly submitted job applies after the schema save mode: for example, `DROP_DATA` deletes the existing rows even with `CREATE_SCHEMA_WHEN_NOT_EXIST`, while `APPEND_DATA` keeps them.

:::

## Key Features

- Declare the target column type for selected columns, the other columns keep the sink's default type mapping
- Rows, column names, column order, primary key and constraint keys are not changed
- Configuration errors (missing name or type, duplicate columns, unknown columns) are reported before the job processes any row
- Works on multiple tables in one transform, see [Multi-Table Transform](transform-multi-table.md)

## Options

| Name              | Type           | Required    | Default       | Description                                                                                                                                                  |
|-------------------|----------------|-------------|---------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------|
| columns           | Array&lt;Map&gt; | conditional | -             | The columns whose sink type is defined. Each entry has a `column` name and a `type`. Required when `table_transform` is not set or empty; each `table_transform` entry needs its own `columns`. |
| table_match_regex | String         | no          | `.*`          | Regex of the table paths that the transform level rule applies to.                                                                                           |
| table_transform   | Array&lt;Map&gt; | no          | `[]`          | Per-table rules, see [Multi-Table Transform](transform-multi-table.md). Each entry contains `table_path` and the `columns` of that table.                     |
| rule_match_mode   | String         | no          | `FIRST_MATCH` | How multiple `table_transform` entries with the same `table_path` are evaluated.                                                                             |
| common options    | -              | no          | -             | Transform plugin common parameters, see [Transform Plugin](common-options/common-options.md).                                                                |

:::caution

The sink type is written into the sink's table definition as it is, DefineSinkType does not check it. Use a type that the target system understands, otherwise the sink fails when it creates the table.

:::

### columns [Array&lt;Map&gt;]

The list of columns whose sink type is defined. Each entry is a map with two keys:

| Key    | Type   | Required | Description                                                                              |
|--------|--------|----------|------------------------------------------------------------------------------------------|
| column | String | yes      | Name of an existing column of the input table. The name is matched exactly (case sensitive). |
| type   | String | yes      | The type that the sink uses for this column when it creates the table, for example `varchar(64)`. |

For example, the following rule creates `name` as `varchar(64)` and `create_time` as `datetime(6)`, and leaves all other columns to the sink's default type mapping:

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

Constraints, checked when the job is submitted:

- If `columns` is set, the list must not be empty.
- Every entry must contain a `column` and a `type` that are not empty or blank (whitespace only).
- A column name must not appear twice in the same rule.

When the transform is created, every `column` must exist in the table that the rule is applied to, otherwise the job fails with `Column <name> not found in table <table path>`.

The value of `type` is passed to the sink without any change, so its syntax depends on the sink. Sinks that generate a `CREATE TABLE` statement, such as JDBC (for example MySQL, PostgreSQL, Oracle, SQL Server), Doris, StarRocks, ClickHouse and MaxCompute, put it into the statement as the column type. Paimon parses it as a Paimon data type, Iceberg as an Iceberg primitive type (for example `decimal(10, 2)`), and Milvus as the name of a Milvus data type (for example `VarChar`). Other sinks ignore it.

### table_match_regex [String]

A regular expression matched against the whole upstream table path, for example `test.abc` or `database.schema.table`. The transform level rule (`columns` outside of `table_transform`) is applied only to the tables that match. The default `.*` matches every table. Tables that match neither this regex nor a `table_transform` entry are passed through unchanged.

Note that this refers to the real upstream table path, not to `plugin_input` or `plugin_output`.

### table_transform [Array&lt;Map&gt;]

A list of per-table rules. Each entry must contain `table_path` in the form `databaseName[.schemaName].tableName` (matched exactly, it must not be blank) and a complete DefineSinkType rule for that table, which means a `columns` list with the same constraints as the transform level `columns`.

When a table has an entry in `table_transform`, the transform level rule is not applied to it, and the two rules are not merged: only the columns listed in the entry get a sink type. See [Multi-Table Configuration](#multi-table-configuration).

### rule_match_mode [String]

Controls what happens when several `table_transform` entries have the same `table_path`. Supported values are `FIRST_MATCH` (apply only the first matching entry) and `ALL_MATCH` (apply all matching entries in order, each one receiving the output of the previous one). With `ALL_MATCH`, the sink types of all matching entries are combined, and if a column is listed in more than one entry, the last entry wins.

If `rule_match_mode` is not set, duplicate `table_path` entries are rejected. Set it explicitly to `FIRST_MATCH` or `ALL_MATCH` when several entries use the same `table_path`.

### common options

Transform plugin common parameters, please refer to [Transform Plugin](common-options/common-options.md) for details.

## Multi-Table Configuration

When the upstream source outputs several tables (for example JDBC or MySQL-CDC), one DefineSinkType transform can handle all of them. For each input table, the rule is selected in this order:

1. If the table has one or more `table_transform` entries, they are used according to `rule_match_mode`. Entries in `table_transform` take precedence over the transform level rule, even when the table does not match `table_match_regex`.
2. Otherwise, if the transform level `columns` is configured and the table path matches `table_match_regex`, the transform level rule is applied.
3. Otherwise, the table is passed through unchanged.

Every entry must be a complete single-table rule (`table_path` plus `columns`). The transform level rule is optional when `table_transform` is configured: when only `table_transform` is configured, the tables without an entry stay unchanged.

The configuration below uses a transform level rule for the `test.a.*` tables, a per-table rule for `test.xyz`, and leaves `test.www` unchanged. The Assert sink checks every declared `sink_type`, so the job fails if a column does not get the expected sink type:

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
    # transform level rule: applies to test.abc, the entry below overrides it for test.xyz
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

Result of each table:

| Table    | Rule applied                              | Sink type of `name` | Sink type of `id` |
|----------|-------------------------------------------|---------------------|-------------------|
| test.abc | transform level rule (matches `test.a.*`) | `nvarchar2(10)`     | not set           |
| test.xyz | `table_transform` entry                   | `varchar(64)`       | not set           |
| test.www | none                                      | not set             | not set           |

"Not set" means that the sink uses its default type mapping for the column. The rows of all three tables are passed through unchanged.

## Example

### Single table

The data read from source is a table `test.abc` like this:

| id | name    |
|----|---------|
| 1  | Jia Fan |

To create the `name` column as `nvarchar2(10)` in the sink, add a `DefineSinkType` transform. The Assert sink in this job checks the column types, the sink type of `name` and the number of rows:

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

The data is not changed by the transform, only the column metadata is:

| Column | SeaTunnel type | Sink type       | Value     |
|--------|----------------|-----------------|-----------|
| id     | bigint         | not set         | `1`       |
| name   | string         | `nvarchar2(10)` | `Jia Fan` |

### Use the sink type when the sink creates the table

In a real job, the transform is placed in front of a sink that creates the target table. The job below writes to MySQL with the JDBC sink: because `test.abc` does not exist yet, the sink creates it, and the `name` column is created as `varchar(64)` instead of the type that the sink would derive from the `string` column. If `test.abc` already exists, `CREATE_SCHEMA_WHEN_NOT_EXIST` keeps its schema, so the declared type has no effect, and `APPEND_DATA` keeps its existing rows. Replace the connection settings with your own; the MySQL JDBC driver has to be installed, see [JDBC sink](../connectors/sink/Jdbc.md).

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

### Multiple tables

The `env`, `source` and `sink` blocks are the same as in [Multi-Table Configuration](#multi-table-configuration), only the `transform` block and the expected sink types change. Assume the source outputs `test.abc`, `test.xyz` and `test.www`, each with the columns `id` and `name`.

**1. Transform level rule only.** The rule applies to every table because `table_match_regex` defaults to `.*`. The `name` column of all three tables gets the sink type `nvarchar2(10)`.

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

**2. Transform level rule plus per-table rules.** See the complete job in [Multi-Table Configuration](#multi-table-configuration).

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

**3. Per-table rules only.** There is no transform level `columns`, so only the tables with an entry are changed: `name` of `test.abc` gets `nvarchar2(10)`, `name` of `test.xyz` gets `varchar(64)`, and `test.www` stays unchanged.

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
