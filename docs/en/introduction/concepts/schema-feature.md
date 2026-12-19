# Intro To Schema Feature

## Why We Need Schema

Some NoSQL databases or message queue are not strongly limited schema, so the schema cannot be obtained through the api.
At this time, a schema needs to be defined to convert to TableSchema and obtain data.

## SchemaOptions

We can use SchemaOptions to define schema, the SchemaOptions contains some configs to define the schema. e.g. columns, primaryKey, constraintKeys.

```
schema = {
    table = "database.schema.table"
    schema_first = false
    comment = "comment"
    partition_keys = ["dt"]
    columns = [
    ...
    ]
    primaryKey {
    ...
    }
    
    constraintKeys {
    ...
    }
}
```

### table

The table full name of the table identifier which the schema belongs to, it contains database, schema, table name. e.g. `database.schema.table`, `database.table`, `table`.

### metadata_table_id

The Metadata SPI (Service Provider Interface) is an extension mechanism introduced in SeaTunnel for centralized management of data source connection configurations and table schema metadata. It allows external metadata systems to manage data source metadata, while SeaTunnel jobs reference these configurations via a simple `metadata_table_id`.

When specified, the connector will fetch table schema from the external metadata service instead of using manual `columns` definition.

For Gravitino, the `metadata_table_id` should be formatted as `{catalog}.{database}.{table}`. For example, `mysql-catalog.test_db.users`.

> When using Gravitino as the metadata source, the column types from Gravitino will be automatically converted to SeaTunnel data types. For detailed type mapping information, please refer to [Gravitino Type Mapping](./gravitino-type-mapping.md).

See [Metadata SPI](./metadata-spi.md) for more information.

#### metadata_table_id Examples

**1. Single table with metadata_table_id:**

```hocon
source {
  LocalFile {
    path = "/tmp/data"
    file_format_type = "json"
    schema {
      table = "db.table2"
      metadata_table_id = "mysql-catalog.test_db.table2"
    }
  }
}
```

**2. Multi-table with metadata_table_id:**

```hocon
source {
  LocalFile {
    tables_configs = [
      {
        path = "/tmp/data/table1"
        file_format_type = "json"
        schema {
          table = "db.table1"
          columns = [
            { name = id, type = bigint, nullable = false },
            { name = name, type = string },
            { name = age, type = int }
          ]
        }
      },
      {
        path = "/tmp/data/table2"
        file_format_type = "json"
        schema {
          table = "db.table2"
          metadata_table_id = "mysql-catalog.test_db.table2"
        }
      }
    ]
  }
}
```

### schema_first

Default is false.

If the schema_first is true, the schema will be used first, this means if we set `table = "a.b"`, `a` will be parsed as schema rather than database, then we can support write `table = "schema.table"`.

### comment

The comment of the CatalogTable which the schema belongs to.

### partition_keys

The partition keys of the CatalogTable which the schema belongs to.
This metadata can be used by sink options placeholders such as `${partition_keys}` (for example, to create partitioned Iceberg tables in multi-table sync jobs).

### Columns

Columns is a list of configs used to define the column in schema, each column can contains name, type, nullable, defaultValue, comment field.

```
columns = [
       {
          name = id
          type = bigint
          nullable = false
          columnLength = 20
          defaultValue = 0
          comment = "primary key id"
       }
]
```

| Field        | Required | Default Value |                                   Description                                    |
|:-------------|:---------|:--------------|----------------------------------------------------------------------------------|
| name         | Yes      | -             | The name of the column                                                           |
| type         | Yes      | -             | The data type of the column                                                      |
| nullable     | No       | true          | If the column can be nullable                                                    |
| columnLength | No       | 0             | The length of the column which will be useful when you need to define the length |
| columnScale  | No       | -             | The scale of the column which will be useful when you need to define the scale   |
| defaultValue | No       | null          | The default value of the column                                                  |
| comment      | No       | null          | The comment of the column                                                        |

> **How `defaultValue` is applied when deserializing JSON-formatted data**
>
> In supported ordinary JSON deserialization paths that build a `JsonDeserializationSchema` from a `CatalogTable`, a configured `defaultValue` is applied when a field is missing from the JSON message or is explicitly `null`; the deserializer normalizes the value to the column type. A field present with a non-null value keeps that value. A configured default is applied before the missing-field check and therefore satisfies `failOnMissingField` for that field. Without a configured `defaultValue`, explicit `null` remains `null`, and a missing field still follows `failOnMissingField`.
>
> Canal, Maxwell and OGG CDC main row images apply catalog defaults only to missing fields; explicit `null` values remain real database NULLs. Canal and Maxwell reconstruct sparse `old`/`before` images without defaults: explicit nulls remain null, and omitted unchanged fields are copied from the full `data` image.
>
> ```hocon
> schema {
>   columns = [
>     { name = "GROUPID", type = "int", nullable = false, defaultValue = 0 }
>     { name = "status", type = "string", nullable = false, defaultValue = "PENDING" }
>   ]
> }
> ```
>
> With the schema above, the JSON message `{"GROUPID": 5}` produces `GROUPID = 5, status = "PENDING"`, and `{}` produces `GROUPID = 0, status = "PENDING"`.
>
> Temporal default tokens are supported for their matching column types: `CURRENT_DATE` for `DATE`, `CURRENT_TIME` for `TIME`, and `CURRENT_TIMESTAMP` for `TIMESTAMP` or `TIMESTAMP_TZ`. Token matching is case-insensitive. The token is evaluated for each record where the field is missing (or explicitly `null` in ordinary JSON only), using the worker's local clock and system time zone; it is not evaluated when the schema or deserializer is constructed. For a `STRING` column, the same text is a literal string, not a temporal token. Other literal defaults continue to be converted to the declared column type, and invalid literals continue to fail fast.
>
> For all file sources using the shared `JsonReadStrategy` to read JSON (including LocalFile), schema defaults are supported only when `parse_partition_from_path = false`. The default `true` selects the merge-partition path, which does not apply schema defaults even when the file path has no partition fields. See [LocalFile `parse_partition_from_path`](../../connectors/source/LocalFile.md#parse_partition_from_path-boolean).

#### What type supported at now

| Data type    | Value type in Java                                 | Description                                                                                                                                                                                                                                                                                                                                                 |
|:-------------|:---------------------------------------------------|:------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| string       | `java.lang.String`                                 | string                                                                                                                                                                                                                                                                                                                                                      |
| boolean      | `java.lang.Boolean`                                | boolean                                                                                                                                                                                                                                                                                                                                                     |
| tinyint      | `java.lang.Byte`                                   | -128 to 127 regular. 0 to 255 unsigned*. Specify the maximum number of digits in parentheses.                                                                                                                                                                                                                                                               |
| smallint     | `java.lang.Short`                                  | -32768 to 32767 General. 0 to 65535 unsigned*. Specify the maximum number of digits in parentheses.                                                                                                                                                                                                                                                         |
| int          | `java.lang.Integer`                                | All numbers from -2,147,483,648 to 2,147,483,647 are allowed.                                                                                                                                                                                                                                                                                               |
| bigint       | `java.lang.Long`                                   | All numbers between -9,223,372,036,854,775,808 and 9,223,372,036,854,775,807 are allowed.                                                                                                                                                                                                                                                                   |
| float        | `java.lang.Float`                                  | Float-precision numeric data from -3.4028235E+38 to 3.4028235E+38.                                                                                                                                                                                                                                                                                          |
| double       | `java.lang.Double`                                 | Double precision floating point. Handle most decimals.                                                                                                                                                                                                                                                                                                      |
| decimal      | `java.math.BigDecimal`                             | Fixed-precision decimal number with user-defined precision and scale, backed by `java.math.BigDecimal`.                                                                                                                                                                                                                                                     |
| null         | `java.lang.Void`                                   | null                                                                                                                                                                                                                                                                                                                                                        |
| bytes        | `byte[]`                                           | bytes                                                                                                                                                                                                                                                                                                                                                       |
| date         | `java.time.LocalDate`                              | Only the date is stored. From January 1, 0001 to December 31, 9999.                                                                                                                                                                                                                                                                                         |
| time         | `java.time.LocalTime`                              | Only store time. Nanosecond precision (up to 9 fractional digits), backed by `java.time.LocalTime`.                                                                                                                                                                                                                                                          |
| timestamp    | `java.time.LocalDateTime`                          | Stores date and time information without time zone. Represents the time of an event in local time. It does not include any offset or zone information.                                                                                                                                           |
| timestamp_tz | `java.time.OffsetDateTime`                         | Stores date and time information with an offset from UTC. It includes both the local date-time and the offset from UTC, providing more precise temporal information when working with multiple time zones.                                                                                     |
| row          | `org.apache.seatunnel.api.table.type.SeaTunnelRowType` | Row type, can be nested.                                                                                                                                                                                                                                                                                                                                    |
| map          | `java.util.Map`                                    | A Map is an object that maps keys to values. The key type includes `int` `string` `boolean` `tinyint` `smallint` `bigint` `float` `double` `decimal` `date` `time` `timestamp` `null` , and the value type includes `int` `string` `boolean` `tinyint` `smallint` `bigint` `float` `double` `decimal` `date` `time` `timestamp` `null` `array` `map` `row`. |
| array        | `ValueType[]`                                      | A array is a data type that represents a collection of elements. The element type includes `int` `string` `boolean` `tinyint` `smallint` `bigint` `float` `double` `map` and a nested `array`.                                                                                                                                                             |

#### How to declare type supported

SeaTunnel provides a simple and direct way to declare basic types. Basic type keywords include `string`, `boolean`, `tinyint`, `smallint`, `int`, `bigint`, `float`, `double`, `date`, `time`, `timestamp`, and `null`. The keyword names for basic types can be used directly as type declarations, and SeaTunnel is case-insensitive to type keywords. For example, if you need to declare a field with integer type, you can simply define the field as `int` or `"int"`.

> The null type declaration must be enclosed in double quotes, like `"null"`. This approach helps avoid confusion with [HOCON](https://github.com/lightbend/config/blob/main/HOCON.md)'s `null` type which represents undefined object.

When declaring complex types (such as **decimal**, **array**, **map**, and **row**), pay attention to specific considerations.
- When declaring a decimal type, precision and scale settings are required, and the type definition follows the format `decimal(precision, scale)`. It's essential to emphasize that the declaration of the decimal type must be enclosed in `"`; you cannot use the type name directly, as with basic types. For example, when declaring a decimal field with precision 10 and scale 2, you specify the field type as `"decimal(10,2)"`.
- When declaring an array type, you need to specify the element type, and the type definition follows the format `array<T>`, where `T` represents the element type. The element type includes `int`,`string`,`boolean`,`tinyint`,`smallint`,`bigint`,`float`,`double`, a `map<K,V>` and a nested `array<T>`. Similar to the decimal type declaration, it also be enclosed in `"`. For example, when declaring a field with an array of integers, you specify the field type as `"array<int>"`; an array of string-to-int maps is `"array<map<string, int>>"`.
- When declaring a map type, you need to specify the key and value types. The map type definition follows the format `map<K,V>`, where `K` represents the key type and `V` represents the value type. `K` can be any basic type and decimal type, and `V` can be any type supported by SeaTunnel. Similar to previous type declarations, the map type declaration must be enclosed in double quotes. For example, when declaring a field with map type, where the key type is string and the value type is integer, you can declare the field as `"map<string, int>"`.
- When declaring a row type, you need to define a [HOCON](https://github.com/lightbend/config/blob/main/HOCON.md) object to describe the fields and their types. The field types can be any type supported by SeaTunnel. For example, when declaring a row type containing an integer field `a` and a string field `b`, you can declare it as `{a = int, b = string}`. Enclosing the definition in `"` as a string is also acceptable, so `"{a = int, b = string}"` is equivalent to `{a = int, b = string}`. Since HOCON is compatible with JSON, `"{\"a\":\"int\", \"b\":\"string\"}"` is equivalent to `"{a = int, b = string}"`.

Here is an example of complex type declarations:

```hocon
schema {
  fields {
    c_decimal = "decimal(10, 2)"
    c_array = "array<int>"
    c_row = {
        c_int = int
        c_string = string
        c_row = {
            c_int = int
        }
    }
    # Hocon style declare row type in generic type
    map0 = "map<string, {c_int = int, c_string = string, c_row = {c_int = int}}>"
    # Json style declare row type in generic type
    map1 = "map<string, {\"c_int\":\"int\", \"c_string\":\"string\", \"c_row\":{\"c_int\":\"int\"}}>"
  }
}
```

### PrimaryKey

Primary key is a config used to define the primary key in schema, it contains name, columnNames field.

```
primaryKey {
    name = id
    columnNames = [id]
}
```

| Field       | Required | Default Value |            Description            |
|:------------|:---------|:--------------|-----------------------------------|
| name        | Yes      | -             | The name of the primaryKey        |
| columnNames | Yes      | -             | The column list in the primaryKey |

### ConstraintKeys

Constraint keys is a list of config used to define the constraint keys in schema, it contains constraintName, constraintType, constraintColumns field.

```
constraintKeys = [
      {
         constraintName = "id_index"
         constraintType = INDEX_KEY
         constraintColumns = [
            {
                columnName = "id"
                sortType = ASC
            }
         ]
      },
   ]
```

| Field             | Required | Default Value |                                                                Description                                                                |
|:------------------|:---------|:--------------|-------------------------------------------------------------------------------------------------------------------------------------------|
| constraintName    | Yes      | -             | The name of the constraintKey                                                                                                             |
| constraintType    | Yes      | -             | The type of the constraintKey. Supported values are listed in [What constraintType supported at now](#what-constrainttype-supported-at-now). |
| constraintColumns | Yes      | -             | The column list in the constraintKey. Each column must contain `columnName`. For `INDEX_KEY`/`UNIQUE_KEY`/`FOREIGN_KEY`, `sortType` is supported (ASC/DESC, default ASC). For `VECTOR_INDEX_KEY`, `indexName` is optional; `indexType` and `metricType` are optional at the schema parsing level but may be required by specific connectors that create vector indexes (e.g., Milvus). |

#### What constraintType supported at now

| ConstraintType | Description |
|:---------------|:------------|
| INDEX_KEY      | key         |
| UNIQUE_KEY     | unique key  |
| FOREIGN_KEY     | foreign key  |
| VECTOR_INDEX_KEY | vector index key |

##### VECTOR_INDEX_KEY

When `constraintType = VECTOR_INDEX_KEY`, each item in `constraintColumns` must contain:

- `columnName`: the vector column name
- `indexName`: the index name (optional, defaults to column name if not specified)
- `indexType`: the vector index type (optional at parse level, but required by connectors that create vector indexes such as Milvus). Case-insensitive. Supported values:
  - For float vectors: `FLAT`, `IVF_FLAT`, `IVF_SQ8`, `IVF_PQ`, `HNSW`, `DISKANN`, `AUTOINDEX`, `SCANN`
  - For binary vectors: `BIN_FLAT`, `BIN_IVF_FLAT`
  - For GPU (float vectors): `GPU_IVF_FLAT`, `GPU_IVF_PQ`, `GPU_BRUTE_FORCE`, `GPU_CAGRA`
  - For varchar: `TRIE`
  - For scalar fields: `STL_SORT` (numeric), `INVERTED` (all scalar except JSON)
  - For sparse vectors: `SPARSE_INVERTED_INDEX`, `SPARSE_WAND`
  - Case-insensitive (e.g., `hnsw`, `HNSW`, `Hnsw` are all valid)
- `metricType`: the distance metric type (optional at parse level, but required by connectors that create vector indexes such as Milvus). Case-insensitive. Supported values:
  - For float vectors: `L2`, `IP`, `COSINE`
  - For binary vectors: `HAMMING`, `JACCARD`
  - Case-insensitive (e.g., `cosine`, `COSINE`, `Cosine` are all valid)

Example:

```hocon
constraintKeys = [
  {
    constraintName = "vec_index"
    constraintType = VECTOR_INDEX_KEY
    constraintColumns = [
      {
        columnName = "vec"
        indexName = "idx1"
        indexType = "HNSW"
        metricType = "L2"
      }
    ]
  }
]
```

## Multi table schemas

```
tables_configs = [
  {
    schema {
      table = "database.schema.table1"
      schema_first = false
      comment = "comment"
      columns = [
        ...
      ]
      primaryKey {
        ...
      }
      constraintKeys {
        ...
      }
    }
  },
  {
    schema = {
      table = "database.schema.table2"
      schema_first = false
      comment = "comment"
      columns = [
        ...
      ]
      primaryKey {
        ...
      }
      constraintKeys {
        ...
      }
    }
  }
]

```

## How to use schema

### Recommended

```
source {
  FakeSource {
    parallelism = 2
    plugin_output = "fake"
    row.num = 16
    schema {
        table = "FakeDatabase.FakeTable"
        columns = [
           {
              name = id
              type = bigint
              nullable = false
              defaultValue = 0
              comment = "primary key id"
           },
           {
              name = name
              type = "string"
              nullable = true
              comment = "name"
           },
           {
              name = age
              type = int
              nullable = true
              comment = "age"
           }
       ]
       primaryKey {
          name = "id"
          columnNames = [id]
       }
       constraintKeys = [
          {
             constraintName = "unique_name"
             constraintType = UNIQUE_KEY
             constraintColumns = [
                {
                    columnName = "name"
                    sortType = ASC
                }
             ]
          },
       ]
      }
    }
}
```

### Deprecated

If you only need to define the column, you can use fields to define the column, this is a simple way but will be remove in the future.

```
source {
  FakeSource {
    parallelism = 2
    plugin_output = "fake"
    row.num = 16
    schema = {
      fields {
        id = bigint
        c_map = "map<string, smallint>"
        c_array = "array<tinyint>"
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_decimal = "decimal(2, 1)"
        c_bytes = bytes
        c_date = date
        c_timestamp = timestamp
      }
    }
  }
}
```

## When we should use it or not

If there is a `schema` configuration project in Options,the connector can then customize the schema. Like `Fake` `Pulsar` `Http` source connector etc.
