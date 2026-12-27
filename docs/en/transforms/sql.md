# SQL

> SQL transform plugin

## Description

Use SQL to transform given input row.

SQL transform use memory SQL engine, we can via SQL functions and ability of SQL engine to implement the transform task.

## Options

|       name        |  type  | required | default value |
|-------------------|--------|----------|---------------|
| plugin_input | `list<string>` | no       | -             |
| plugin_output | string | no       | -             |
| query             | string | conditionally yes | -             |
| engine            | string | no       | ZETA          |
| table_match_regex | string | no       | `.*`          |
| table_transform   | array  | no       | `[]`          |
| rule_match_mode   | string | no       | `FIRST_MATCH` |

### table_match_regex [string]

Regex of the table paths that the transform level rule applies to. The default `.*` matches every table.

### table_transform [array]

Per-table rules, see [Multi-Table Transform](transform-multi-table.md).

### rule_match_mode [string]

How multiple `table_transform` entries with the same `table_path` are evaluated.

### plugin_input [`list<string>`]

The upstream plugin identifier(s). The query SQL must reference the input table by the first identifier in this list, which is used as the SQL relation name (alias). If not configured, the input catalog table name is used. In multi-table scenarios this option accepts a list of upstream identifiers, but only the first entry is used, as that relation name. The SQL transform is applied per input catalog table — every connected input table is processed and its rows are routed by table ID — so this list is not a filter that restricts the transform to the first table.

### query [string]

The query SQL, it's a simple SQL supported base function and criteria filter operation. But the complex SQL unsupported yet, include: multi source table/rows JOIN and AGGREGATE operation and the like.

Required in normal single-table use. When you configure multi-table `table_transform` rules instead, the transform-level `query` is not required — each `table_transform` entry must contain its own `query`.

the query expression can be `select [table_name.]column_a` to query the column that named `column_a`. and the table name is optional.  
or `select c_row.c_inner_row.column_b` to query the inline struct column that named `column_b` within `c_row` column and `c_inner_row` column. **In this query expression, can't have table name.**

### engine [string]

The SQL engine used by this transform. Supported values are `ZETA` and `INTERNAL`. If this option is not configured, `ZETA` is used.

## NULL in conditions

A comparison with NULL is unknown, as in standard SQL. `WHERE` drops the row, and `CASE WHEN`, `IF` and `MULTI_IF` treat the condition as not met.

- `status <> 'deleted'` does not keep rows where `status` is NULL. To keep them, use `status <> 'deleted' OR status IS NULL`.
- `IN` and `NOT IN` do not keep rows where the left side is NULL.
- `NOT IN` keeps no rows when the list contains NULL. `IN` still keeps rows that match another item in the list.

## Numeric comparisons

Comparisons preserve numeric precision when both evaluated operands are integral
types (`TINYINT`, `SMALLINT`, `INT`, `BIGINT`) or `DECIMAL`. This applies to `=`,
`!=`, `<>`, `<`, `<=`, `>` and `>=`, numeric `IN` and `NOT IN` membership checks,
and comparisons in searched and simple `CASE` expressions.
For example, a `BIGINT` value of `9007199254740993` does not match
`WHERE id = 9007199254740992`.

If either operand is `FLOAT` or `DOUBLE`, comparisons continue to use
floating-point conversion, retaining the existing behavior for NaN, infinity
and signed zero. Numeric literals containing a decimal point are evaluated as
`DOUBLE`, not `DECIMAL`: comparing a `DECIMAL` column to
`123456789012345678.98` can still match `123456789012345678.99`. Integer literals
evaluated as integral values, such as `-9007199254740993`, use the exact path
when the other operand is also exact. Unary minus preserves `DECIMAL` precision,
so both `-decimal_col` and `-CAST('...' AS DECIMAL(p, s))` retain exact decimal
comparison semantics when the other operand is also exact.

For an exact decimal constant, use a quoted string with sufficient scale, for
example `amount = CAST('123456789012345678.99' AS DECIMAL(38, 2))`.
For a negative constant, either `CAST('-123456789012345678.99' AS DECIMAL(38, 2))`
or `-CAST('123456789012345678.99' AS DECIMAL(38, 2))` preserves decimal precision.
Existing CAST rounding is unchanged: converting a string or `DECIMAL` to
`DECIMAL(p, s)` uses `CEILING` (toward positive infinity) if scale is reduced,
so `CAST('1.231' AS DECIMAL(10, 2))` is `1.24` and
`CAST('-1.239' AS DECIMAL(10, 2))` is `-1.23`. Negating after CAST instead gives
`-1.24` for `-CAST('1.239' AS DECIMAL(10, 2))`: reducing scale rounds before
negation, so the two forms are not interchangeable in that case. Converting
`FLOAT` or `DOUBLE` uses `HALF_UP`; casting a fractional numeric literal cannot recover precision
already lost during its evaluation as `DOUBLE`.

The exact-or-floating choice is made for each operand pair, including each
element of an `IN` list. For `id = 9007199254740993`,
`id IN (9007199254740992)` is false, but
`id IN (9007199254740992, 9007199254740992.0)` is true because the second
comparison uses `DOUBLE`. Equality is therefore not necessarily transitive
across mixed exact and floating types; use exact operands consistently when
precision matters. These rules apply to both `ZETA` and `INTERNAL`.

## Pattern matching

`LIKE`, `NOT LIKE`, `RLIKE`, `REGEXP` and `ILIKE` are supported in `WHERE` clauses and in
`CASE WHEN` conditions.

### LIKE and NOT LIKE

In a LIKE pattern `%` matches any sequence of characters, `_` matches exactly one character, and
every other character matches itself. The wildcards work in every position of the pattern, not
only at the start or the end:

| predicate | value | result |
|---|---|---|
| `name LIKE 'Al%'` | `Alice` | `true` |
| `name LIKE 'A%ce'` | `Alice` | `true` |
| `name LIKE '_li%'` | `Alice` | `true` |
| `name LIKE 'A_i_e'` | `Alice` | `true` |
| `name LIKE '%%%%'` | `Alice` | `true` |
| `name LIKE '1.5'` | `125` | `false` |

Every character other than `%` and `_` is compared literally, so a character that happens to be
special in a regular expression has no special meaning here: `'125' LIKE '1.5'` is `false`
because the `.` must match a literal dot, and `name LIKE 'a(b%'` is a valid pattern rather than an
error.

`%` and `_` also match a line break, so `"a\nb" LIKE 'a%b'` is `true`.

If either operand is `NULL` the predicate evaluates to false for both `LIKE` and `NOT LIKE`,
because a comparison with `NULL` is unknown. In a `where` clause that drops the row; in a
`case when` condition it selects the `else` branch.

### RLIKE and REGEXP

`RLIKE` and `REGEXP` are synonyms. Their right-hand side is a regular expression, evaluated with
the same semantics as `Pattern.matches`: the pattern must match the whole value, so use `.*` when
you want a substring search.

```sql
select id, name from dual where name RLIKE 'A.*e'      -- matches Alice
select id, name from dual where name REGEXP '^A.*e$'   -- same, anchored explicitly
```

The pattern is used verbatim. `%` and `_` are ordinary characters here, not wildcards.

### Limitations

- `LIKE ... ESCAPE` is not supported. There is currently no way to match a literal `%` or `_`
  inside a LIKE pattern, and an `ESCAPE` clause is ignored rather than rejected.
- `ILIKE` is parsed but currently behaves the same as `LIKE`: it is case-sensitive.

## Example

The data read from source is a table like this:

| id |   name   | age |
|----|----------|-----|
| 1  | Joy Ding | 20  |
| 2  | May Ding | 21  |
| 3  | Kin Dom  | 24  |
| 4  | Joy Dom  | 22  |

We use SQL query to transform the source data like this:

```
transform {
  Sql {
    plugin_input = "fake"
    plugin_output = "fake1"
    query = "select id, concat(name, '_') as name, age+1 as age from dual where id>0"
  }
}
```

Then the data in result table `fake1` will update to

| id |   name    | age |
|----|-----------|-----|
| 1  | Joy Ding_ | 21  |
| 2  | May Ding_ | 22  |
| 3  | Kin Dom_  | 25  |
| 4  | Joy Dom_  | 23  |

### Struct query

if your upstream data schema is like this:

```hocon
source {
  FakeSource {
    plugin_output = "fake"
    row.num = 100
    string.template = ["innerQuery"]
    schema = {
      fields {
        name = "string"
        c_date = "date"
        c_row = {
          c_inner_row = {
            c_inner_int = "int"
            c_inner_string = "string"
            c_inner_timestamp = "timestamp"
            c_map_1 = "map<string, string>"
            c_map_2 = "map<string, map<string,string>>"
          }
          c_string = "string"
        }
      }
    }
  }
}
```

Those query all are valid:

```sql
select 
name,
c_date,
c_row,
c_row.c_inner_row,
c_row.c_string,
c_row.c_inner_row.c_inner_int,
c_row.c_inner_row.c_inner_string,
c_row.c_inner_row.c_inner_timestamp,
c_row.c_inner_row.c_map_1,
c_row.c_inner_row.c_map_1.some_key
```

But this query are not valid:

```sql
select 
c_row.c_inner_row.c_map_2.some_key.inner_map_key
```

The map must be the latest struct, can't query the nesting map.

## Job Config Example

```
env {
  job.mode = "BATCH"
}

source {
  FakeSource {
    plugin_output = "fake"
    row.num = 100
    schema = {
      fields {
        id = "int"
        name = "string"
        age = "int"
      }
    }
  }
}

transform {
  Sql {
    plugin_input = "fake"
    plugin_output = "fake1"
    query = "select id, concat(name, '_') as name, age+1 as age from dual where id>0"
  }
}

sink {
  Console {
    plugin_input = "fake1"
  }
}
```

## Schema evolution (DDL)

When the upstream source emits schema change events (for example `MySQL-CDC` with `schema-changes.enabled = true`), the SQL transform translates every column-level change into a change of its own output instead of forwarding the upstream event. The event that reaches the sink therefore always describes the columns the sink actually receives. Only the Zeta engine delivers schema change events to transforms.

```hocon
transform {
  Sql {
    plugin_input = "products_cdc"
    plugin_output = "products_sql"
    query = "select id, name, weight, weight * 2 as double_weight from products"
  }
}
```

With this query an upstream `ADD COLUMN description` is absorbed, an upstream `MODIFY COLUMN name` reaches the sink as a modify of `name`, and an upstream `MODIFY COLUMN weight DECIMAL(12,3)` reaches the sink as a modify of `weight` and, because the derived type of `weight * 2` changes from DOUBLE to DECIMAL(12,3), as a modify of `double_weight`. A `MODIFY COLUMN weight DOUBLE` on a FLOAT column reaches the sink as a modify of `weight` only, because `weight * 2` is already derived as DOUBLE.

### Rules

| Upstream change | Query shape | Effect on the output and on the sink |
|-----------------|-------------|--------------------------------------|
| `ADD COLUMN` | `select *` | The column is added at the same position. |
| `ADD COLUMN` | `select *, expr AS x` | The column is added after the last star column, before the expression columns. |
| `ADD COLUMN` | Query without `*` | Absorbed; nothing reaches the sink. |
| `DROP COLUMN` | `select *` | The column is dropped. |
| `DROP COLUMN` | Column not referenced by the query | Absorbed. |
| `DROP COLUMN` or rename of a column the query references | Any | The job fails with `TRANSFORM_COMMON-09`, unless the same statement re-creates a column with that name (see lineage below). |
| Rename (`CHANGE COLUMN`) | `select *` | The column is renamed. |
| `MODIFY COLUMN` | `select *`, `select c`, `select c AS d` | The output column is modified with the new source type. |
| `MODIFY COLUMN` | Expression such as `weight * 2 AS double_weight` | The expression column is modified only when its derived type changes; its sink type is converted from the SeaTunnel type, not copied from the source type. |
| `MODIFY COLUMN` | `cast(c AS ...)` | Absorbed; the cast fixes the output type. |
| Column comment | `select *`, `select c` | The comment of the output column is updated. |
| Table comment | Any | Forwarded unchanged. |

Lineage. Changes are attributed to output columns by the identity of the physical source column. One statement that renames a column and adds a new column with the old name (`ALTER TABLE t CHANGE a b INT, ADD COLUMN a INT`) renames the sink column and adds a new one; one statement that drops and re-creates a column (`ALTER TABLE t DROP COLUMN a, ADD COLUMN a BIGINT`) drops and re-creates the sink column, also when the query references `a` directly. A rename that is reverted in the same statement changes nothing.

Failover. After a restore from a checkpoint or savepoint the source emits a restore event that carries the table as it was at the checkpoint. The SQL transform re-evaluates its query on that table, hands its own restored output on and derives no DDL from it, so DDL that was applied before the checkpoint is never executed twice on the sink. A DDL that arrives after the restore is translated against the restored state.

### Limits

- Dropping or renaming a column that belongs to the primary key, a constraint key or the partition keys of the output fails the job with `TRANSFORM_COMMON-09`, because sinks cannot update keys through schema change events. Modifying such a column is supported.
- Renames that form a cycle in one statement (`a -> b, b -> a`) fail the job.
- A change that would produce two output columns with the same name (for example `select *, id AS age` when the source adds `age`) fails the job.
- Type changes are checked at the event for the select list and for ordering comparisons in `WHERE` such as `c > 0`. A type change that only surfaces inside a function call, a UDF or a lateral view argument is not detected at the event and fails at row time, as before.
- Transforms placed before the SQL transform must describe their own output in the events they forward. The upstream produced table decides the column order: a wrapper that keeps its own appended columns last, such as Metadata or RowKindExtractor, is accepted and the added column is placed before them. If the upstream produced schema does not hold the columns the event describes, the job fails with `TRANSFORM_COMMON-09` instead of writing misaligned rows.

## Collection expressions

ARRAY and MAP arguments may use unary `+`/`-` and parentheses. For example, `ARRAY(-1, +2, (3))` produces `[-1, 2, 3]`, and `MAP('negative', (-1))` produces a map with value `-1`.

Signed collection expressions retain the numeric element type and propagate NULL operands. TINYINT arrays now use `ARRAY<TINYINT>` rather than the previous incorrect `ARRAY<STRING>` schema.

## Changelog

- Support schema evolution (DDL) events
- Support struct query

### new version

- Add SQL Transform Connector
