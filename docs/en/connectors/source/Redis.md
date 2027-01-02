import ChangeLog from '../changelog/connector-redis.md';

# Redis

> Redis source connector

## Description

Used to read data from Redis.

### Connectivity dry-run

Zeta's `--dry-run connect` checks that Redis is reachable and accepts the configured credentials.
The client is created through the same connection setup as normal job execution, so `user` and
`auth` are verified exactly as at runtime: `AUTH user auth` when `user` is set, `AUTH auth` when only
`auth` is set. In `SINGLE` mode it then sends `SELECT db_num` and `PING`. In `CLUSTER` mode it
initializes the cluster slot cache from `nodes` (`CLUSTER SLOTS`) and reads `INFO` from one node.
The runtime connect and socket timeouts (2 seconds) apply, and every client is closed on success and
on failure. No key is read, scanned, written or expired, no key space is created and no ACL entry is
modified. Normal job execution is unchanged.

Output schemas come from the configured `schema` or `tables_configs`, through the same path as normal
execution; no Redis value is inspected. Successful validation does **not** prove that matching keys
exist, that stored values match `data_type` or `format`, or that the credentials may read those keys.
In `CLUSTER` mode, validation passes as long as one node answers, so partially unreachable clusters
are not detected.

## Support Those Engines

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## Key Features

- [x] [batch](../../introduction/concepts/connector-v2-features.md)
- [ ] [stream](../../introduction/concepts/connector-v2-features.md)
- [ ] [exactly-once](../../introduction/concepts/connector-v2-features.md)
- [ ] [column projection](../../introduction/concepts/connector-v2-features.md)
- [ ] [parallelism](../../introduction/concepts/connector-v2-features.md)
- [ ] [support user-defined split](../../introduction/concepts/connector-v2-features.md)
- [x] [support multiple table read](../../introduction/concepts/connector-v2-features.md)

## Supported DataSource Info

To use the Redis connector, the following dependency is required. It can be installed by `install-plugin.sh` or
downloaded from Maven Central.

| Datasource | Dependency |
|------------|------------|
| Redis      | [Download](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-redis) |

## Options

| name           | type   | required                | default value | Description |
|----------------|--------|-------------------------|---------------|-------------|
| host           | string | yes when mode=single    | -             | Redis server host |
| port           | int    | no                      | 6379          | Redis server port |
| user           | string | no                      | -             | Redis authentication user |
| auth           | string | no                      | -             | Redis authentication password |
| db_num         | int    | no                      | 0             | Redis database index |
| mode           | enum   | no                      | single        | Redis mode: `single` or `cluster` |
| nodes          | list   | yes when mode=cluster   | -             | Redis cluster nodes in format `["host1:port1", "host2:port2"]` |
| keys           | string | yes when tables_configs is absent | -   | Redis key pattern to scan. Supports fuzzy matching; users need to ensure the matched keys have the same type. Mutually exclusive with `tables_configs`. |
| data_type      | enum   | yes when tables_configs is absent | -   | Redis data type of the matched keys: `key`, `string`, `hash`, `list`, `set`, `zset`. Required together with `keys` for single key pattern reading. |
| tables_configs | list   | yes when `keys` is absent | -           | List of table configurations for multi-table reading. Mutually exclusive with `keys`; exactly one of them must be configured. |
| hash_key_parse_mode | string | no                | all           | Parse mode for HASH data (also honored per `tables_configs` entry): `all` emits the whole hash value as a single JSON string column, `kv` maps the hash fields (plus the key under `key_field_name`) onto the configured `schema`, one row per Redis hash key |
| read_key_enabled | boolean | no                      | false         | If set to true, the source reads Redis values together with their keys. When enabled, `single_field_name` must be set |
| key_field_name | string | no                      | key (`hash_key` for `data_type = hash`) | Field name used for the Redis key in the output row; always applied to `hash` data, and used when `read_key_enabled = true` |
| single_field_name | string | yes when read_key_enabled=true | -      | Field name used for the value in the output row when reading single-value types (`string`, `list`, `set`, `zset`) |
| batch_size     | int    | no                      | 10            | Batch size used to control the number of items fetched from Redis per round |
| format         | string | no                      | json          | The format of upstream data: `json` or `text` |
| schema         | config | no                      | -             | Schema of the produced rows. Optional; it is needed for `hash_key_parse_mode = kv` to take effect (without it, hash data is emitted as a single JSON string column regardless of the parse mode). For `format = text`, when omitted the whole text value is read into one column |
| field_delimiter | string | no                      | ,             | The separator between columns in a row of data. Only needed for `text` format |
| common-options |        | no                      | -             | Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details |

Use `keys` and `data_type` for a single key pattern. Use `tables_configs` for multiple key patterns; `keys` and
`tables_configs` cannot be configured at the same time.

### Table list configuration

When using `tables_configs` to read multiple key patterns, each table configuration can include the following parameters:

| name                | type   | required | default value | description |
|---------------------|--------|----------|---------------|-------------|
| keys                | string | yes      | -             | Redis key pattern to scan |
| data_type           | enum   | yes      | -             | Redis data type: `key`, `string`, `hash`, `list`, `set`, `zset` |
| batch_size          | int    | no       | 10            | Batch size for SCAN operations |
| format              | enum   | no       | json          | Data format: `json` or `text` |
| schema              | config | no       | -             | Schema configuration for this table |
| hash_key_parse_mode | enum   | no       | all           | Hash key parse mode: `all` or `kv` |
| read_key_enabled | boolean | no | false | Include the Redis key in the output. This requires a `schema` and `format = json`. |
| key_field_name | string | no | `hash_key` for `hash`, `key` otherwise | Output field that holds the Redis key. |
| single_field_name | string | conditional | - | Required when `read_key_enabled = true` and a `string` value or a `list`, `set`, or `zset` element is a scalar or array. This option names the output field that holds the value. JSON objects supply their own fields. |
| field_delimiter     | string | no       | ','           | Delimiter for text format |

**Note:** When this configuration corresponds to a single table, configure these table-level options at the outer layer instead of using `tables_configs`. For example, put `keys`, `data_type`, `format`, and `schema` directly under `Redis`.

**Important:** In multi-table mode, the above table-level parameters should be configured within each item of `tables_configs`.

### host [string]

redis host

### port [int]

redis port

### hash_key_parse_mode [string]

hash key parse mode, support `all` `kv`, used to tell connector how to parse hash keys.

For every Redis hash key matched by `keys` (the option is honored by every `tables_configs` entry as well), the
connector fetches the whole hash map and injects the Redis key under `key_field_name` (`hash_key` by default for
`hash` data). When the mode is `kv`, the hash fields of that map are mapped onto the configured `schema`, producing
one row per Redis hash key. When the mode is `all`, the whole hash value is emitted as a single JSON string column.

For example, `keys` matches two hash keys `001` and `002`:

```text
001 -> {"name": "tyrantlucifer", "age": 26}
002 -> {"name": "Zongwen", "age": 26}
```

if hash_key_parse_mode is `all`, each matched hash key produces one row whose column holds the JSON string of the
whole hash map (together with the key field).

if hash_key_parse_mode is `kv` and schema config as the following shown, it will generate the following data:

```hocon
schema {
  fields {
    hash_key = string
    name = string
    age = int
  }
}

```

| hash_key | name          | age  |
| -------- | ------------- | ---- |
| 001      | tyrantlucifer | 26   |
| 002      | Zongwen       | 26   |

**Tips: the Redis key of each hash is stored in the column named by `key_field_name` (`hash_key` by default for `hash` data).**

### keys [string]

keys pattern

### read_key_enabled [boolean]

This option determines whether the Redis source connector includes the Redis key in each output record when reading data.

When set to `true`, both the key and its associated value are included in the record.

By default (`false`), only the value is read and included.

When `read_key_enabled = true`, the option rule requires `single_field_name` to be set at the top level of the source
config, regardless of the configured `data_type` (this conditional is checked on the flattened single-table config;
`tables_configs` entries only need `keys` and `data_type`). The value is used to map non-object values (such as plain
`string`/`list`/`set`/`zset` values) to a schema column; values that already parse as JSON objects (for example `hash`
fields in `json` format) are mapped by their own fields. `key_field_name` is optional and defaults to `hash_key` for
`hash` data and `key` otherwise.

When you configure a schema, include the actual output field names, including the default `key` field or the name set by `key_field_name`.

Example :
```hocon
schema {
  fields {
      key = string
      value = string
  }
}
```

### key_field_name [string]

Specifies the field name to store the Redis key in the output record  when `read_key_enabled = true` or `data_type = hash`.

- When read_key_enabled = true, the default field name will be `key`.

- When data_type = hash and this option is not set, the default field name will be `hash_key`.

This field is useful when the default field name conflicts with existing schema fields, or if a more descriptive name is preferred.

Example :
```hocon
key_field_name = custom_key
hash_key_parse_mode = kv
format = "json"
schema = {
  fields {
      custom_key = string
      name = string
  }
}
```

### batch_size [int]

indicates the number of keys to attempt to return per iteration,default 10

**Tips:Redis source connector support fuzzy key matching, user needs to ensure that the matched keys are the same type**

### data_type [string]

redis data types, support `key` `string` `hash` `list` `set` `zset`

- key/string

> The value of each key will be sent downstream as a single row of data.
> For example, the value of key is `SeaTunnel test message`, the data received downstream is `SeaTunnel test message` and only one message will be received.

- hash

> The hash key-value pairs will be formatted as json to be sent downstream as a single row of data.
> For example, the value of hash is `name:tyrantlucifer age:26`, the data received downstream is `{"name":"tyrantlucifer", "age":"26"}` and only one message will be received.

- list

> Each element in the list will be sent downstream as a single row of data.
> For example, the value of list is `[tyrantlucier, CalvinKirs]`, the data received downstream are `tyrantlucifer` and `CalvinKirs` and only two message will be received.

- set

> Each element in the set will be sent downstream as a single row of data
> For example, the value of set is `[tyrantlucier, CalvinKirs]`, the data received downstream are `tyrantlucifer` and `CalvinKirs` and only two message will be received.

- zset

> Each element in the sorted set will be sent downstream as a single row of data
> For example, the value of sorted set is `[tyrantlucier, CalvinKirs]`, the data received downstream are `tyrantlucifer` and `CalvinKirs` and only two message will be received.

### user [string]

Redis ACL username (Redis 6 or later), supported in both `SINGLE` and `CLUSTER` mode.
When nonblank, the connector authenticates with `AUTH user auth`; it does not create or modify ACL users.
Create the user and grant the required command and key permissions before starting the job, including
`INFO` for connector initialization, `SELECT` in `SINGLE` mode, and `CLUSTER SLOTS` for topology
discovery in `CLUSTER` mode.
If `user` is omitted, empty, or whitespace-only, a nonblank `auth` uses password-only authentication
as the default user; otherwise no authentication command is sent.

### auth [string]

Redis authentication password. With a nonblank `user`, the password is passed unchanged, including
whitespace. An omitted or empty password is sent as an empty string and works only if that ACL user
accepts it (for example, a user configured with `nopass`).

### db_num [int]

Redis database index ID. It is connected to db 0 by default

### mode [string]

redis mode, `single` or `cluster`, default is `single`

### nodes [list]

redis nodes information, used in cluster mode, must like as the following format:

["host1:port1", "host2:port2"]

### format [string]

the format of upstream data, now only support `json` `text`, default `json`.

when you assign format is `json`, you should also assign schema option, for example:

upstream data is the following:

```json
{"code":  200, "data":  "get success", "success":  true}

```

you should assign schema as the following:

```hocon
schema {
    fields {
        code = int
        data = string
        success = boolean
    }
}

```

connector will generate data as the following:

| code | data        | success |
| ---- | ----------- | ------- |
| 200  | get success | true    |

when you assign format is `text`, you can choose to specify the schema information or not. 

For example, upstream data is the following:

```text
200#get success#true
```

If you do not assign data schema connector will treat the upstream data as the following:

| content                                                  |
| -------------------------------------------------------- |
| 200#get success#true |

If you assign data schema, you should also assign the option `schema` and `field_delimiter` as following:

```hocon
field_delimiter = "#"
schema {
    fields {
        code = int
        data = string
        success = boolean
    }
}

```
connector will generate data as the following:

| content                                                  |
| -------------------------------------------------------- |
| {"code":  200, "data":  "get success", "success":  true} |

### field_delimiter [string]
Field delimiter, used to tell connector how to slice and dice fields.

Currently, only need to be configured when format is text. default is ",".

### schema [config]

#### fields [config]

The schema fields of redis data. For more details, please refer to [Schema Feature](../../introduction/concepts/schema-feature.md).

### single_field_name [string]

Specifies the field name for Redis values when `read_key_enabled = true`. In a
single-table configuration this option is required whenever
`read_key_enabled = true`, no matter which `data_type` is configured. For single
primitive values (e.g., `string`, `int`) it names the schema column the value is
mapped to, and reading fails without it.

This name is used in the schema to map the value field.

**Note:** This option is not applied to values that already parse as JSON objects, such as `hash` fields read in `json`
format — those are mapped by their own fields. However, the top-level option rule still requires this option whenever
`read_key_enabled = true`, even if the target data type would not use it at runtime. This requirement applies to the
flattened single-table config only; `tables_configs` entries are not required to set it.

Example :
```hocon
read_key_enabled = true
key_field_name = key
single_field_name = value
schema {
  fields {
    key = string
    value = string
  }
}
```

### common options

Source plugin common parameters, please refer to [Source Common Options](../common-options/source-common-options.md) for details

## Example

simple:

```hocon
Redis {
  host = localhost
  port = 6379
  keys = "key_test*"
  data_type = key
  format = text
}
```

```hocon
Redis {
  host = localhost
  port = 6379
  keys = "key_test*"
  data_type = key
  format = json
  schema {
    fields {
      name = string
      age = int
    }
  }
}
```

read string type keys and write them to a list (LPUSH)

```hocon
env {
  job.mode = "BATCH"
}

source {
  Redis {
    host = "redis-e2e"
    port = 6379
    auth = "U2VhVHVubmVs"
    keys = "string_test*"
    data_type = string
    batch_size = 33
  }
}

sink {
  Redis {
    host = "redis-e2e"
    port = 6379
    auth = "U2VhVHVubmVs"
    key = "string_test_list"
    data_type = list
    batch_size = 33
  }
}
```

read string type keys together with their Redis keys

```hocon
env {
  job.mode = "BATCH"
}

source {
  Redis {
    host = "redis-e2e"
    port = 6379
    auth = "U2VhVHVubmVs"
    keys = "string_test*"
    data_type = string
    batch_size = 33
    read_key_enabled = true
    key_field_name = custom_key
    single_field_name = custom_value
    format = json
    schema = {
      table = "RedisDatabase.RedisTable"
      columns = [
        {
          name = "custom_key"
          type = "string"
        },
        {
          name = "custom_value"
          type = "string"
        }
      ]
    }
  }
}

sink {
  Console {}
}
```

### Multiple Table Mode

**Example 1: Reading multiple key patterns with different data types**

```hocon
env {
  job.mode = "BATCH"
}

source {
  Redis {
    host = "localhost"
    port = 6379
    auth = "password"
    tables_configs = [
      {
        keys = "user:active:*"
        data_type = STRING
        format = JSON
        batch_size = 10
        schema {
          table = "user_table"
          fields {
            id = int
            name = string
            email = string
            created_at = timestamp
          }
        }
      },
      {
        keys = "session:*"
        data_type = HASH
        hash_key_parse_mode = KV
        read_key_enabled = true
        key_field_name = "session_id"
        schema {
          table = "session_table"
          fields {
            session_id = string
            user_id = int
            ip_address = string
            last_active = timestamp
          }
        }
      },
      {
        keys = "queue:task:*"
        data_type = LIST
        format = TEXT
        field_delimiter = "|"
        schema {
          table = "task_table"
          fields {
            content = string
          }
        }
      }
    ]
  }
}

sink {
  Redis {
    host = "localhost"
    port = 6379
    key = "redis-result-${table_name}"
    data_type = LIST
  }
}
```

In multi-table mode, the table name comes from `schema.table`. Downstream sinks can use `${table_name}` to route
different Redis key patterns to different target tables or keys.

**Example 2: Cluster mode with multiple tables**

```hocon
env {
  job.mode = "BATCH"
}

source {
  Redis {
    mode = CLUSTER
    nodes = ["node1:6379", "node2:6379", "node3:6379"]
    auth = "cluster_password"
    tables_configs = [
      {
        keys = "metric:cpu:*"
        data_type = STRING
        format = JSON
        batch_size = 10
        schema {
          fields {
            host = string
            timestamp = timestamp
            usage = double
          }
        }
      },
      {
        keys = "metric:memory:*"
        data_type = STRING
        format = JSON
        batch_size = 10
        schema {
          fields {
            host = string
            timestamp = timestamp
            used = long
            total = long
          }
        }
      }
    ]
  }
}

sink {
  Console {}
}
```
### Read With Custom Key And Value Field Names

Use `key_field_name`, `single_field_name`, and `read_key_enabled = true` to include the Redis key in the output and
control how its value maps to a schema column. `single_field_name` is required whenever `read_key_enabled = true`
(the option rule enforces it for every `data_type`), and it determines which schema column receives the value for
non-object values such as `string`, `list`, `set`, and `zset`.

```hocon
env {
  job.mode = "BATCH"
}

source {
  Redis {
    host = "localhost"
    port = 6379
    keys = "string_test*"
    data_type = string
    read_key_enabled = true
    key_field_name = custom_key
    single_field_name = custom_value
    format = json
    schema = {
      table = "RedisDatabase.RedisTable"
      columns = [
        { name = "custom_key",   type = "string" }
        { name = "custom_value", type = "string" }
      ]
    }
  }
}
```

## Changelog

<ChangeLog />
