import ChangeLog from '../changelog/connector-redis.md';

# Redis

> Redis 源连接器

## 描述

用于从 `Redis` 读取数据

### 连通性 dry-run

Zeta 的 `--dry-run connect` 会校验 Redis 是否可达以及是否接受配置的凭据。客户端通过与正常作业
运行相同的连接逻辑创建，因此 `user` 和 `auth` 会按运行时的方式进行验证：配置了 `user` 时发送
`AUTH user auth`，仅配置了 `auth` 时发送 `AUTH auth`。`SINGLE` 模式下随后发送 `SELECT db_num` 和
`PING`。`CLUSTER` 模式下会基于 `nodes` 初始化集群 slot 缓存（`CLUSTER SLOTS`），并从一个节点读取
`INFO`。连接超时和 socket 超时沿用运行时的默认值（2 秒），无论成功或失败都会关闭所有客户端。校验不会
读取、扫描、写入任何 key，不会设置过期时间或创建 key 空间，也不会修改任何 ACL 条目。正常作业运行保持不变。

输出 schema 通过与正常运行相同的路径，从配置的 `schema` 或 `tables_configs` 中获取，不会读取任何
Redis 值。校验成功**不代表**匹配的 key 存在、已存储的值与 `data_type` 或 `format` 相符，也不代表
凭据具备读取这些 key 的权限。`CLUSTER` 模式下只要有一个节点响应即可通过校验，因此无法发现集群中
部分节点不可达的情况。

## 支持引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 主要功能

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [列投影](../../introduction/concepts/connector-v2-features.md)
- [ ] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义分片](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表读取](../../introduction/concepts/connector-v2-features.md)

## 支持的数据源信息

使用 Redis 连接器时，需要安装以下依赖。可以通过 `install-plugin.sh` 安装，也可以从 Maven 中央仓库下载。

| 数据源 | 依赖 |
|--------|------|
| Redis  | [下载](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-redis) |

## 配置选项

| 名称            | 类型   | 是否必须               | 默认值 | 描述 |
|----------------|--------|--------------------|-------|------|
| host           | string | `mode=single`时必须   | -     | Redis 服务器主机地址 |
| port           | int    | 否                  | 6379  | Redis 服务器端口 |
| user           | string | 否                  | -     | Redis 认证用户名 |
| auth           | string | 否                  | -     | Redis 认证密码 |
| db_num         | int    | 否                  | 0     | Redis 数据库索引 |
| mode           | enum   | 否                  | single | Redis 模式：`single` 或 `cluster` |
| nodes          | list   | `mode=cluster` 时必须 | -     | Redis 集群节点，格式为 `["host1:port1", "host2:port2"]` |
| keys           | string | 未配置 `tables_configs` 时必须 | -     | 要扫描的 Redis key pattern，支持模糊匹配；用户需保证匹配到的 key 类型相同。与 `tables_configs` 互斥。 |
| data_type      | enum   | 未配置 `tables_configs` 时必须 | -     | 匹配到的 key 的 Redis 数据类型：`key`、`string`、`hash`、`list`、`set`、`zset`。单 key pattern 读取时需与 `keys` 一起配置。 |
| tables_configs | list   | 未配置 `keys` 时必须 | -     | 多表读取时的表配置列表。与 `keys` 互斥，二者必须配置其一。 |
| hash_key_parse_mode | string | 否                  | all   | HASH 数据的解析模式（`tables_configs` 表项同样生效）：`all` 将整个 hash 值作为单个 JSON 字符串列输出，`kv` 将 hash 字段（连同 `key_field_name` 下的 key）按配置的 `schema` 映射，每个 Redis hash key 输出一行 |
| read_key_enabled | boolean | 否                  | false | 设置为 true 时，源连接器在读取 Redis 值的同时会读取对应的 key。开启后必须设置 `single_field_name` |
| key_field_name | string | 否                  | `key`（`hash` 类型为 `hash_key`） | 输出行中表示 Redis key 的字段名；对 `hash` 数据始终生效，`read_key_enabled = true` 时也生效 |
| single_field_name | string | `read_key_enabled=true` 时必须 | -     | 读取单值类型（`string`、`list`、`set`、`zset`）时，输出行中表示值的字段名 |
| batch_size     | int    | 否                  | 10    | 读取时每批从 Redis 获取的数据条数 |
| format         | string | 否                  | json  | 上游数据格式：`json` 或 `text` |
| schema         | config | 否                  | -     | 输出行对应的 schema。该选项可选，但配置后 `hash_key_parse_mode = kv` 才会生效（未配置时无论解析模式如何，hash 数据都会作为单个 JSON 字符串列读取）。`format = text` 时可选，不配置时整行文本作为单列读取 |
| field_delimiter | string | 否                  | ,     | 一行数据中列之间的分隔符。仅在 `text` 格式下需要 |
| common-options |        | 否                  | -     | 源连接器插件通用参数，详情请参见 [Source Common Options](../common-options/source-common-options.md) |

读取单个 key pattern 时使用 `keys` 和 `data_type`。读取多个 key pattern 时使用 `tables_configs`；`keys` 和
`tables_configs` 不能同时配置。

### 表级配置参数

使用 `tables_configs` 读取多个 key 模式时，每个表配置可以包含以下参数：

| 名称                  | 类型     | 是否必须 | 默认值 | 描述                                         |
|---------------------|---------|--------|-------|--------------------------------------------|
| keys                | string  | 是     | -     | 要扫描的 Redis key pattern                     |
| data_type           | enum    | 是     | -     | Redis 数据类型：`key`、`string`、`hash`、`list`、`set`、`zset` |
| batch_size          | int     | 否     | 10    | SCAN 操作的批量大小                               |
| format              | enum    | 否     | json  | 数据格式：`json` 或 `text`                       |
| schema              | config  | 否     | -     | Schema 配置                               |
| hash_key_parse_mode | enum    | 否     | all   | Hash key 解析模式：`all` 或 `kv`                 |
| read_key_enabled | boolean | 否 | false | 在输出中加入 Redis key。启用时需要配置 `schema` 并使用 `format = json`。 |
| key_field_name | string | 否 | `hash` 类型为 `hash_key`，其余类型为 `key` | 输出行中保存 Redis key 的字段名。 |
| single_field_name | string | 条件必填 | - | 当 `read_key_enabled = true` 且 `string` 的值或 `list`、`set`、`zset` 的元素为标量或数组时，必须用此参数指定保存该值的输出字段。JSON 对象直接使用自身字段。 |
| field_delimiter     | string  | 否     | ','   | 文本格式的分隔符                                   |

**注意：** 当只读取单表时，请把这些表级参数直接配置在 `Redis` 外层，例如 `keys`、`data_type`、`format`、`schema`，不需要使用 `tables_configs`。

**重要提示：** 在多表模式下，上述表级参数需要配置在 `tables_configs` 的每个表项中。

### host [string]

redis 主机地址

### port [int]

redis 端口号

### hash_key_parse_mode [string]

指定 hash key 解析模式, 支持 `all` `kv` 模式, 用于设定连接器如何解析 hash key。

对于 `keys` 匹配到的每个 Redis hash key（`tables_configs` 表项同样生效），连接器会获取整个 hash map，并将 Redis key 写入 `key_field_name` 对应字段（`hash` 类型默认为 `hash_key`）。设为 `kv` 时，该 map 的 hash 字段会按配置的 `schema` 映射为一行，每个 Redis hash key 输出一行；设为 `all` 时，整个 hash 值作为单个 JSON 字符串列输出。

例如，`keys` 匹配到两个 hash key `001` 和 `002`：

```text
001 -> {"name": "tyrantlucifer", "age": 26}
002 -> {"name": "Zongwen", "age": 26}
```

如果 `hash_key_parse_mode` 设置为 `all` 模式，每个匹配到的 hash key 会输出一行，其列内容为整个 hash map 的 JSON 字符串（连同 key 字段）。

如果 `hash_key_parse_mode` 设置为 `kv` 模式，且 schema config 如下所示，将会生成下表数据：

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

**提示：每个 hash 的 Redis key 会存储在 `key_field_name` 指定的列中（`hash` 类型默认为 `hash_key`）。**

### keys [string]

keys 模式

### read_key_enabled [boolean]

配置为 `true` 时，Redis source 会把 Redis key 和 value 一起读出。

默认值为 `false`，也就是只读取 value。

当 `read_key_enabled = true` 时，选项规则要求必须在源顶层配置中设置 `single_field_name`，与配置的 `data_type` 无关（该校验只针对扁平的单表配置；`tables_configs` 表项只需 `keys` 和 `data_type`）。该字段的值用于把非对象值（例如 `string`、`list`、`set`、`zset` 的普通值）映射到 schema 列；本身就能解析成 JSON 对象的值（例如 `json` 格式下的 `hash` 字段）则按对象自身字段映射。`key_field_name` 是可选项，`hash` 类型默认字段名为 `hash_key`，其它类型默认为 `key`。

配置 schema 时，需要包含实际输出的字段名，包括默认的 `key` 字段或 `key_field_name` 指定的字段名。

示例：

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

### key_field_name [string]

指定 Redis key 输出到哪一个字段。

- 当 `read_key_enabled = true` 时，如果不配置，默认字段名是 `key`。
- 当 `data_type = hash` 且不配置该选项时，默认字段名是 `hash_key`。

当默认字段名和已有字段冲突，或者想使用更明确的字段名时，可以配置该选项。

示例：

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

### single_field_name [string]

`read_key_enabled = true` 时，指定 Redis value 输出到哪一个字段。

该选项主要用于 `string`、`list`、`set`、`zset` 这类不能直接映射成多列对象的数据。对于本身就能解析成 JSON 对象的值（例如 `json` 格式下的 `hash` 字段），该选项不会被应用，对象按自身字段映射。

**注意：** 即使目标数据类型在运行时不会使用该选项，只要配置了 `read_key_enabled = true`，顶层选项规则仍然要求配置该选项。该要求只针对扁平的单表配置；`tables_configs` 表项不要求设置该选项。

### batch_size [int]

表示每次迭代尝试返回的键的数量，默认值为 10。

**提示：Redis 连接器支持模糊键匹配，用户需要确保匹配的键类型相同**

### data_type [string]

redis 数据类型, 支持 `key` `string` `hash` `list` `set` `zset`。

- key/string

> 将每个 key 的值将作为单行数据发送给下游。  
> 例如，key 对应的值为 `SeaTunnel test message`，则下游接收到的数据为 `SeaTunnel test message`，并且仅会收到一条信息。

- hash

> hash 键值对将会被格式化为 json，并以单行数据的形式发送给下游。  
> 例如，hash 值为 `name:tyrantlucifer age:26`，则下游接收到的数据为 `{"name":"tyrantlucifer", "age":"26"}`，并且仅会收到一条信息。

- list

> list 中的每个元素都将作为单行数据向下游发送。  
> 例如，list 值为 `[tyrantlucier, CalvinKirs]`，则下游接收到的数据为 `tyrantlucifer` 和 `CalvinKirs`，并且仅会收到两条信息。

- set

> set 中的每个元素都将作为单行数据向下游发送。  
> 例如，set 值为 `[tyrantlucier, CalvinKirs]`，则下游接收到的数据为 `tyrantlucifer` 和 `CalvinKirs`，并且仅会收到两条信息。

- zset

> zset 中的每个元素都将作为单行数据向下游发送。  
> 例如，zset 值为 `[tyrantlucier, CalvinKirs]`，则下游接收到的数据为 `tyrantlucifer` 和 `CalvinKirs`，并且仅会收到两条信息。

### user [string]

Redis ACL 用户名（需要 Redis 6 或更新版本），支持 `SINGLE` 和 `CLUSTER` 模式。
当用户名非空白时，连接器通过 `AUTH user auth` 认证，不会创建或修改 ACL 用户。
启动作业前，请创建用户并授予所需的命令和键权限，包括初始化连接器所需的 `INFO`，
`SINGLE` 模式所需的 `SELECT`，以及 `CLUSTER` 模式下拓扑发现所需的 `CLUSTER SLOTS`。
若省略 `user`，或其值为空字符串、仅包含空白字符，则非空白的 `auth` 将用于默认用户的密码认证；
否则不发送认证命令。

### auth [string]

Redis 认证密码。当 `user` 非空白时，密码将原样传递，包括空白字符。
省略密码或使用空字符串时，将发送空密码，仅当该 ACL 用户允许时才能成功认证（例如配置了 `nopass` 的用户）。

### db_num [int]

Redis 数据库索引 ID，默认将连接到 db 0

### mode [string]

Redis 模式，`single` 或 `cluster`，默认值为 `single`

### nodes [list]

Redis 节点信息，在 cluster 模式下使用，必须设置为以下格式：

["host1:port1", "host2:port2"]

### format [string]

上游数据格式，目前仅支持 `json` `text`，默认为 `json`

当指定格式为 `json` 时，还需要指定 scheme option，例如：

当上游数据如下时：

```json
{"code":  200, "data":  "get success", "success":  true}

```

需要指定 schema 为如下配置：

```hocon
schema {
    fields {
        code = int
        data = string
        success = boolean
    }
}

```

连接器将会生成如下格式数据：

| code | data        | success |
| ---- | ----------- | ------- |
| 200  | get success | true    |

当指定格式为 `text` 时，可以选择是否指定schema参数。

例如, 当上游数据如下时：

```text
200#get success#true
```

如果不指定schema参数，连接器将按照以下方式处理上游数据：

| content                                                  |
| -------------------------------------------------------- |
| 200#get success#true |

如果指定schema参数，此时需要同时配置`schema`和`field_delimiter`，如下所示：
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

连接器将生成如下数据：

| content                                                  |
| -------------------------------------------------------- |
| {"code":  200, "data":  "get success", "success":  true} |

### field_delimiter [string]
字段分隔符，用于告诉连接器如何分割字段。

目前仅当格式为text时需要配置。默认为","。

### schema [config]

#### fields [config]

Redis 数据的 schema 字段列表。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。

### common options

源连接器插件通用参数，详情请参见 [Source Common Options](../common-options/source-common-options.md)

## 示例

### 单表模式
简单使用示例：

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

读取 string 类型并附加到 list 示例：


```hocon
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

读取 string 类型时同时读取 Redis key：

```hocon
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

### 多表模式

**示例 1：读取具有不同数据类型的多个 key pattern**

```hocon
env {
  job.mode = "BATCH"
}

source {
  Redis {
    host = "localhost"
    port = 6379
    auth = "password"
    db_num = 0
    tables_configs = [
      {
        keys = "user:active:*"
        data_type = STRING
        format = JSON
        batch_size = 50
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

多表模式下，表名来自 `schema.table`。下游 Sink 可以使用 `${table_name}`，把不同 Redis key pattern 的数据路由到不同目标表或 key。

**示例 2：集群模式下的多表配置**

```hocon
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

### 使用自定义键名和值列名读取

通过 `key_field_name`、`single_field_name` 和 `read_key_enabled = true` 可以把 Redis 键纳入输出，并控制其
值映射到 schema 中的哪一列。只要开启 `read_key_enabled = true`，就必须设置 `single_field_name`（选项规则对
所有 `data_type` 都生效），并且对于 `string`、`list`、`set`、`zset` 这类非对象值，该选项决定了哪个 schema 列
接收该值。

```hocon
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

## 变更日志

<ChangeLog />
