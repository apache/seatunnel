import ChangeLog from '../changelog/connector-mongodb.md';

# MongoDB

> MongoDB 源连接器

## 支持这些引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 关键特性

- [x] [批](../../introduction/concepts/connector-v2-features.md)
- [ ] [流](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行性](../../introduction/concepts/connector-v2-features.md)
- [x] [支持用户自定义 split](../../introduction/concepts/connector-v2-features.md)

## 描述

MongoDB 源连接器从 MongoDB 集合中读取文档，并把每个 BSON 文档转换为 SeaTunnel 行记录。
它以**批处理**（有界）方式运行，并通过 `partition.split-key` 把集合按取值范围切分为多个
split，实现并行读取。

在不扫描整张集合的前提下，可以缩小读取范围并控制返回字段：

- 使用 `match.query` 过滤符合条件的文档。
- 使用 `match.projection` 控制结果中返回的字段。
- 使用 `flat.sync-string` 把整篇文档作为一条 JSON `STRING` 列读入，跳过固定 schema 的定义。

checkpoint 只保存尚未读完的 split，split 本身不会记录范围内的读取位置。任务从 checkpoint 重启时，
enumerator 会先恢复这些待处理的 split，然后对整张集合重新执行一次切分策略，因此已经读过的文档可能会被
再次读取。如果无法接受恢复后的重复数据，请让下游写入保持幂等（例如按主键 upsert）。

## 支持的数据源信息

要使用 MongoDB 连接器，需要以下依赖。可以通过 `install-plugin.sh` 或 Maven 中央仓库下载。

| 数据源 | 支持的版本 | 依赖                                                                                    |
|--------|------------|-----------------------------------------------------------------------------------------|
| MongoDB | 通用版本    | [Download](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-mongodb)   |

可选的[连通性预检查](#连通性预检查)要求 MongoDB 4.0 或更高版本。
该要求不改变正常源作业支持的 MongoDB 版本。

## 数据类型映射

下表列出了从 MongoDB BSON 类型到 SeaTunnel 数据类型的字段映射。

| MongoDB BSON 类型 | SeaTunnel 数据类型 |
|-------------------|-------------------|
| ObjectId          | STRING            |
| String            | STRING            |
| Boolean           | BOOLEAN           |
| Binary            | BYTES             |
| Int32             | INT               |
| Int64             | BIGINT            |
| Double            | DOUBLE            |
| Decimal128        | DECIMAL           |
| Date              | Date              |
| Timestamp         | Timestamp         |
| Object            | ROW               |
| Array             | ARRAY             |

当 schema 将 BSON `Double` 映射为 `INT` 或 `BIGINT` 时，数据源会向零截断小数。遇到 `NaN`、无穷大或截断后超出目标类型范围的值时，读取会失败。对于 `BIGINT`，`-2^63` 是有效值，`2^63` 则超出范围。

针对 MongoDB 中的特殊类型，连接器使用扩展 JSON（Extended JSON）格式映射到 SeaTunnel 的
`STRING` 类型。

| MongoDB BSON 类型 |                                       SeaTunnel STRING                                       |
|-------------------|----------------------------------------------------------------------------------------------|
| Symbol            | {"_value": {"$symbol": "12"}}                                                                |
| RegularExpression | {"_value": {"$regularExpression": {"pattern": "^9$", "options": "i"}}}                       |
| JavaScript        | {"_value": {"$code": "function() { return 10; }"}}                                           |
| DbPointer         | {"_value": {"$dbPointer": {"$ref": "db.coll", "$id": {"$oid": "63932a00da01604af329e33c"}}}} |

**提示**

> 1. 在 SeaTunnel 中使用 `DECIMAL` 类型时，最大精度不能超过 34 位。建议使用
>    `decimal(34, 18)` 以满足支持的精度与标度。

读取 `DECIMAL(p,s)` 时，连接器先按 `HALF_UP` 规则将数值舍入到小数点后 `s` 位。如果结果的总位数超过 `p`，连接器会报转换错误。例如，`999.995` 舍入为 `1000.00` 后超出 `DECIMAL(5,2)` 的范围，可将字段类型调整为 `DECIMAL(6,2)`。BSON 空值仍映射为 `NULL`。

## 连通性预检查

Zeta 引擎的 `--dry-run connect` 可以检查 MongoDB 源，而不创建读取器、枚举分片、
读取文档或写入数据。预检查沿用正常源的配置 schema，通过带有集合名称过滤条件以及
`nameOnly`、`authorizedCollections` 的 `listCollections` 命令检查集合是否可见。
仅具有指定集合权限的用户也可以执行，无需集群级 `listDatabases` 权限。
此元数据检查需要 MongoDB 4.0 或以上版本，不影响正常作业执行。

检查成功仅表示连接、身份认证和集合可见性正常，并不验证文档读取权限、查询/投影表达式
或已存储文档的数据类型。集合不存在或当前用户不可见时检查失败；已存在的空集合可以通过。
预检查不会创建集合。

URI 中的认证、TLS 和读取偏好设置保持不变。仅预检查客户端使用单连接池，并将服务器选择、
建连、套接字读取和连接池等待超时分别限制为最多 30 秒；较短的正值 URI 超时仍然有效。
元数据命令也具有 30 秒服务端执行限制。这些是各操作的限制，而非总耗时上限
（例如 DNS 解析由 JVM 控制）。运行时设置不变。

## 源配置项

| 参数名称              | 类型    | 是否必填 | 默认值            | 描述                                                                                                                                                                                                                                                                                          |
|-----------------------|---------|----------|--------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| uri                   | String  | 是       | -                  | MongoDB 标准连接 URI，例如 `mongodb://user:password@hosts:27017/database?readPreference=secondary&slaveOk=true`。更多示例请参考 [参数说明](#参数说明)。                                                                                                                                            |
| database              | String  | 是       | -                  | 要读取的 MongoDB 数据库名称。                                                                                                                                                                                                                                                                  |
| collection            | String  | 是       | -                  | 要读取的 MongoDB 集合名称。                                                                                                                                                                                                                                                                    |
| schema                | Config  | 是       | -                  | MongoDB 的 BSON 与 SeaTunnel 数据结构的映射。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。                                                                                                                                                                       |
| match.query           | String  | 否       | -                  | 用于过滤读取文档的 MongoDB 查询表达式。兼容旧版参数名 `matchQuery`。                                                                                                                                                                                                                            |
| match.projection      | String  | 否       | -                  | 用于控制查询结果中包含字段的 MongoDB 投影表达式。                                                                                                                                                                                                                                              |
| partition.split-key   | String  | 否       | _id                | 用作 MongoDB 分片字段的列名，连接器会按该字段的取值范围切分集合。                                                                                                                                                                                                                              |
| partition.split-size  | Long    | 否       | 64 * 1024 * 1024   | 每个 MongoDB split 的大小。split 越小并行度越高，split 越大并行度越低。                                                                                                                                                                                                                          |
| cursor.no-timeout     | Boolean | 否       | true               | MongoDB 服务端默认会在游标空闲 10 分钟后关闭游标以回收内存。将此选项设置为 `true` 可让游标在长时间运行的批次中保持打开。如果应用持有批次超过 30 分钟，MongoDB 会将当前会话标记为过期并关闭。                                                                                                       |
| fetch.size            | Int     | 否       | 2048               | 每批从服务器获取的文档数。合理设置可以提升查询性能并降低一次性获取大量数据带来的内存压力。                                                                                                                                                                                                       |
| max.time-min          | Long    | 否       | 10                 | 每次 MongoDB 查询的最大执行时间（分钟）。超过该限制 MongoDB 将终止操作并返回错误。                                                                                                                                                                                                              |
| flat.sync-string      | Boolean | 否       | false              | 开启后，连接器会把整篇 MongoDB 文档映射到一个 SeaTunnel `STRING` 字段。此时 schema 只能声明一个字段，且该字段必须是 `STRING` 类型。                                                                                                                                                              |
| common-options        |         | 否       | -                  | 源插件通用参数，详见 [源通用选项](../common-options/source-common-options.md)。                                                                                                                                                                                                                |

### 提示

> 1. `match.query` 兼容旧版参数名 `matchQuery`，二者等价；若同时设置，以 `match.query` 为准。
> 2. 使用 `partition.split-key` 时建议选择有索引的字段，能显著加快 split 边界扫描。
> 3. 当 `flat.sync-string = true` 时，schema 仅用于声明单个接收文档的 `STRING` 字段。
> 4. 分片字段的值可以有多种 BSON 类型，部分文档中也可以缺失或为 null。MongoDB 只会把范围边界与同一类型组
>    （数字、字符串、ObjectId、日期等）的值比较，因此 Source 会按采样值的每个类型组分别构建范围，并用另一个
>    split 读取分片字段缺失、为 null、为 NaN 或属于其他类型的文档；当大多数文档没有分片字段值时，这个 split
>    可能读取很多文档。`match.query` 对每个 split 都生效。带点号的分片字段（如 `a.b`）表示嵌套文档中的字段。
>    分片字段不能是数组：范围会按数组中的每个元素匹配，这样的文档可能被读取多次。

## 如何创建 MongoDB 数据同步作业

下面的示例从 MongoDB 读取数据并打印到本地客户端：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  MongoDB {
    uri = "mongodb://user:password@127.0.0.1:27017"
    database = "test_db"
    collection = "source_table"
    schema = {
      fields {
        c_map = "map<string, string>"
        c_array = "array<int>"
        c_string = string
        c_boolean = boolean
        c_int = int
        c_bigint = bigint
        c_double = double
        c_bytes = bytes
        c_date = date
        c_decimal = "decimal(34, 18)"
        c_timestamp = timestamp
        c_row = {
          c_map = "map<string, string>"
          c_array = "array<int>"
          c_string = string
          c_boolean = boolean
          c_int = int
          c_bigint = bigint
          c_double = double
          c_bytes = bytes
          c_date = date
          c_decimal = "decimal(34, 18)"
          c_timestamp = timestamp
        }
      }
    }
  }
}

sink {
  Console {
    parallelism = 1
  }
}
```

## 参数说明

### MongoDB 数据库连接 URI 示例

无认证的单节点连接：

```bash
mongodb://192.168.0.100:27017/mydb
```

副本集连接：

```bash
mongodb://192.168.0.100:27017/mydb?replicaSet=xxx
```

带认证的副本集连接：

```bash
mongodb://admin:password@192.168.0.100:27017/mydb?replicaSet=xxx&authSource=admin
```

多节点副本集连接：

```bash
mongodb://192.168.0.1:27017,192.168.0.2:27017,192.168.0.3:27017/mydb?replicaSet=xxx
```

分片集群连接（通过一个 `mongos` 路由）：

```bash
mongodb://mongos1.example.com:27017,mongos2.example.com:27017,mongos3.example.com:27017/mydb
```

多个 mongos 节点连接：

```bash
mongodb://192.168.0.1:27017,192.168.0.2:27017,192.168.0.3:27017/mydb
```

> 注意：URI 中的用户名与密码在拼接到连接字符串前必须进行 URL 编码。

### 匹配查询扫描

在数据同步场景中，建议尽早使用 `match.query` 减少下游算子需要处理的文档数量，从而提升整体
性能。下面是一个简单的示例：

```hocon
source {
  MongoDB {
    uri = "mongodb://user:password@127.0.0.1:27017"
    database = "test_db"
    collection = "orders"
    match.query = "{status: \"A\"}"
    schema = {
      fields {
        id = bigint
        status = string
      }
    }
  }
}
```

下面是常见数据类型对应的 `match.query` 表达式：

```bash
# 布尔类型
"{c_boolean: true}"
# 字符串类型
"{c_string: \"OCzCj\"}"
# 整数类型
"{c_int: 2}"
# 日期类型
"{c_date: {\$date: \"2023-06-26T16:00:00.000Z\"}}"
# 浮点类型
"{c_double: {\$gte: 1.71763202185342e+308}}"
```

完整查询语法请参考 MongoDB 官方文档：
<https://www.mongodb.com/docs/manual/tutorial/query-documents>

### 投影扫描

MongoDB 中的 Projection 用来控制查询结果中返回哪些字段：在 `find()` 方法中通过第二个参数
传入一个投影对象，键表示字段，值 `1` 表示包含，`0` 表示排除。例如对于 `users` 集合：

```javascript
// 仅返回 `name` 字段，过滤掉 `email` 字段
db.users.find({}, { name: 1, email: 0 });
```

在数据同步场景中，尽早使用 Projection 可以减少下游算子需要处理的字段数量。下面是 SeaTunnel
中使用投影的简单示例：

```hocon
source {
  MongoDB {
    uri = "mongodb://user:password@127.0.0.1:27017"
    database = "test_db"
    collection = "users"
    match.projection = "{ name: 1, email: 0 }"
    schema = {
      fields {
        name = string
      }
    }
  }
}
```

### 分区扫描

为了加速并行源任务中的数据读取，SeaTunnel 为 MongoDB 集合提供了分区扫描能力。通过
`partition.split-key` 指定分片字段、`partition.split-size` 指定每个 split 的大小，可以控制
数据分片方式：

```hocon
source {
  MongoDB {
    uri = "mongodb://user:password@127.0.0.1:27017"
    database = "test_db"
    collection = "users"
    partition.split-key = "id"
    partition.split-size = 1024
    schema = {
      fields {
        id = bigint
        status = string
      }
    }
  }
}
```

> 建议选择有索引的字段作为 split key，能显著加快 split 边界扫描。

### Flat Sync String

启用 `flat.sync-string` 后，只需声明一个 `STRING` 类型字段，连接器会把每条 MongoDB 文档序列化
为扩展 JSON 字符串写入该字段。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}
source {
  MongoDB {
    uri = "mongodb://user:password@127.0.0.1:27017"
    database = "test_db"
    collection = "users"
    flat.sync-string = true
    schema = {
      fields {
        data = string
      }
    }
  }
}
sink {
  Console {}
}
```

通过该配置写入的样本数据示例。整个文档使用 MongoDB Relaxed Extended JSON 序列化：int32/int64/double
数值会以普通 JSON 数字输出，日期会以 ISO-8601 字符串输出，而 `Decimal128` 数值保留
`{"$numberDecimal": ...}` 包装格式：

```json
{
  "_id": {
    "$oid": "643d41f5fdc6a52e90e59cbf"
  },
  "c_map": {
    "OQBqH": "jllt",
    "rkvlO": "pbfdf",
    "pCMEX": "hczrdtve",
    "DAgdj": "t",
    "dsJag": "voo"
  },
  "c_array": [-865590937, 833905600, -1104586446, 2076336780, -1028686444],
  "c_string": "bddkzxr",
  "c_boolean": false,
  "c_tinyint": 39,
  "c_smallint": 23672,
  "c_int": -495763561,
  "c_bigint": 3768307617923954543,
  "c_double": 1.1706091642478246E308,
  "c_bytes": { "$binary": { "base64": "ZWJ4", "subType": "00" } },
  "c_date": { "$date": "2023-06-13T00:00:00Z" },
  "c_decimal": { "$numberDecimal": "683265300" },
  "c_timestamp": { "$date": "2023-05-17T00:36:12Z" }
}
```

### 基于分区键的并行读取

要在大型集合上加速扫描，可以设置分区键 `partition.split-key` 和目标分片大小 `partition.split-size`，
连接器会按分区键顺序读取文档，并将每个分片交给并行的读取任务。`fetch.size` 控制每次往返服务端返回的文档数，
需要和分区大小一起调优。

```hocon
source {
  MongoDB {
    uri = "mongodb://user:password@127.0.0.1:27017"
    database = "test_db"
    collection = "orders"
    partition.split-key = "_id"
    partition.split-size = 1024
    fetch.size = 2048
    max.time-min = 30
    schema = {
      fields {
        _id = string
        status = string
        amount = double
      }
    }
  }
}
```

### 从副本集或分片集群读取

连接器接受任意标准 MongoDB URI。副本集场景使用 `replicaSet=xxx`；如果凭据存储在非默认的 auth 数据库，
追加 `authSource=admin`。

```hocon
source {
  MongoDB {
    uri = "mongodb://user:password@mongo1:27017,mongo2:27017,mongo3:27017/test_db?replicaSet=rs0&authSource=admin&readPreference=secondary"
    database = "test_db"
    collection = "orders"
    schema = {
      fields {
        _id = string
        status = string
      }
    }
  }
}
```

## 修改日志

<ChangeLog />
