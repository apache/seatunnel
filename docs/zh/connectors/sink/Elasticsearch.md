import ChangeLog from '../changelog/connector-elasticsearch.md';

# Elasticsearch

## 描述

输出数据到 `Elasticsearch`

## 主要特性

- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [变更数据捕获](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [x] [定时刷新](../../introduction/concepts/connector-v2-features.md)

:::tip

引擎支持

* 支持  `ElasticSearch 版本 >= 2.x 并且 <= 9.x`

:::

## 选项

| 名称                     | 类型      | 是否必须 | 默认值                         | 描述 |
|------------------------|---------|------|------------------------------|------|
| hosts                  | array   | 是    | -                            | 集群 HTTP 地址列表，格式为 `host:port`，可配置多个地址，例如 `["host1:9200", "host2:9200"]`。 |
| index                  | string  | 是    | -                            | 目标索引名。可包含字段占位符，例如 `seatunnel_${age}`，引用的字段必须存在于上游数据行中。使用占位符索引时需设置 `schema_save_mode = "IGNORE"`。 |
| schema_save_mode       | string  | 否    | CREATE_SCHEMA_WHEN_NOT_EXIST | 写入前如何处理目标索引的 schema：`RECREATE_SCHEMA`、`CREATE_SCHEMA_WHEN_NOT_EXIST`、`ERROR_WHEN_SCHEMA_NOT_EXIST`、`IGNORE`。 |
| data_save_mode         | string  | 否    | APPEND_DATA                  | 写入前如何处理已有数据：`DROP_DATA`、`APPEND_DATA`、`ERROR_WHEN_DATA_EXISTS`。Elasticsearch Sink 对该选项做了 `singleChoice` 限制，并显式排除了 `CUSTOM_PROCESSING`。 |
| index_type             | string  | 否    | -                            | 已废弃。为仍需要 `_type` 的旧集群映射到 Elasticsearch `_type`，新版集群请勿设置。 |
| primary_keys           | list    | 否    | -                            | 用于生成文档 `_id` 的主键字段。产生更新/删除事件的 CDC 源必须配置该参数。 |
| key_delimiter          | string  | 否    | `_`                          | 组合键拼接为 `_id` 时使用的分隔符（默认 `_`）。当字段值可能与分隔符冲突时，可使用其他字符。 |
| key_encoding           | enum    | 否    | LEGACY                       | `LEGACY` 保持现有文档 ID 不变；`LENGTH_PREFIXED` 可避免组合键分隔符冲突。 |
| auth_type              | enum    | 否    | basic                        | 认证方式：`basic`（基于 `username`/`password` 的 HTTP Basic 认证）、`api_key`（Elasticsearch API Key）或 `api_key_encoded`（编码后的 Elasticsearch API Key）。 |
| username               | string  | 否    | -                            | `basic` 认证的用户名。 |
| password               | string  | 否    | -                            | `basic` 认证的密码。 |
| auth.api_key_id        | string  | 否    | -                            | `api_key` 认证的 API key ID。 |
| auth.api_key           | string  | 否    | -                            | `api_key` 认证的 API key 密钥。 |
| auth.api_key_encoded   | string  | 否    | -                            | Base64 编码的 `id:secret` API key，可替代 `auth.api_key_id` + `auth.api_key`。 |
| max_retry_count        | int     | 否    | 3                            | 单次 bulk 请求的最大重试次数。 |
| max_batch_size         | int     | 否    | 10                           | 单次 bulk 请求刷新前缓冲的最大文档数。 |
| tls_verify_certificate | boolean | 否    | true                         | 使用 HTTPS 时是否校验服务器证书。 |
| tls_verify_hostname    | boolean | 否    | true                         | 使用 HTTPS 时是否根据证书校验服务器主机名。 |
| tls_keystore_path      | string  | 否    | -                            | 客户端 mTLS 使用的 PEM 或 JKS keystore 路径。 |
| tls_keystore_password  | string  | 否    | -                            | keystore 密码。 |
| tls_truststore_path    | string  | 否    | -                            | PEM 或 JKS truststore 路径。 |
| tls_truststore_password | string  | 否    | -                            | truststore 密码。 |
| common-options         |         | 否    | -                            | Sink 连接器插件通用参数，详情请参见 [Sink Common Options](../common-options/sink-common-options.md)。 |
| vectorization_fields   | array   | 否    | -                            | 需要以稠密向量形式存储的字段名列表。 |
| vector_dimensions      | int     | 否    | 0                            | `vectorization_fields` 中存储的稠密向量的维度，需与 `vectorization_fields` 一起设置。 |
| multi_table_sink_replica | int   | 否    | 1                            | 写多表时每个 sink writer 的副本数。请保持为 1：Elasticsearch writer 尚未声明副本模式，取值大于 1 会被拒绝。详见 [Sink 常用选项](../common-options/sink-common-options.md)。 |


### hosts [array]

`Elasticsearch` 集群http地址，格式为 `host:port` ，允许指定多个主机。例如 `["host1:9200", "host2:9200"]`

### index [string]

`Elasticsearch` 的 `index` 名称。索引支持包含字段名变量，例如 `seatunnel_${age}`(需要配置schema_save_mode="IGNORE")，并且该字段必须出现在 seatunnel Row 中。如果没有，我们将把它视为普通索引

### index_type [string]

`Elasticsearch` 索引类型，elasticsearch 6及以上版本建议不要指定

### primary_keys [list]

主键字段用于生成文档 `_id` ，这是 CDC 必需的选项。

### key_delimiter [string]

设定复合键的分隔符（默认为 `_`），例如，如果使用 `$` 作为分隔符，那么文档的 `_id` 将呈现为 `KEY1$KEY2$KEY3` 的格式

### key_encoding [enum]

`LEGACY`（默认）保持现有文档 ID。当存在多个 `primary_keys` 时，如果主键值包含 `key_delimiter`，可能会生成相同的 ID。设为 `LENGTH_PREFIXED` 后，每个格式化后的值会编码为 `<长度>:<值>`；例如 `["1_1", "2"]` 会编码为 `3:1_11:2`，`["1", "1_2"]` 会编码为 `1:13:1_2`。该模式会忽略 `key_delimiter`，且单主键的 ID 保持不变。

对已有复合主键索引修改此选项会改变文档 ID，切换前需要重建索引或迁移已有文档，否则后续写入可能产生重复文档而不是更新旧 ID。

### multi_table_sink_replica [int]

多表写入时，每张表对应的 Sink Writer 副本数。请保持为 1：Elasticsearch writer 尚未声明副本模式，取值大于 1 会被拒绝。详见 [Sink 常用选项](../common-options/sink-common-options.md)。

## 认证

Elasticsearch 连接器支持多种认证方式连接到安全的 Elasticsearch 集群。您可以根据 Elasticsearch 的安全配置选择合适的认证方式。

### auth_type [enum]

指定使用的认证方式。支持的值：
- `basic`（默认）：使用用户名和密码的 HTTP 基本认证
- `api_key`：使用独立的 ID 和密钥的 Elasticsearch API Key 认证
- `api_key_encoded`：使用编码密钥的 Elasticsearch API Key 认证

如果未指定，默认使用 `basic` 以保持向后兼容。

### 基本认证

基本认证使用 HTTP 基本认证，通过用户名和密码凭据进行认证。

#### username [string]

基本认证用户名（x-pack 用户名）。

#### password [string]

基本认证密码（x-pack 密码）。

**示例：**
```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        auth_type = "basic"
        username = "elastic"
        password = "your_password"
        index = "my_index"
    }
}
```

### API Key 认证

API Key 认证提供了一种更安全的方式，使用 API 密钥对 Elasticsearch 进行认证。

#### auth.api_key_id [string]

Elasticsearch 生成的 API 密钥 ID。

#### auth.api_key [string]

Elasticsearch 生成的 API 密钥。

#### auth.api_key_encoded [string]

Base64 编码的 API 密钥，格式为 `base64(id:api_key)`。这是分别指定 `auth.api_key_id` 和 `auth.api_key` 的替代方式。

**注意：** 可以使用 `auth.api_key_id` + `auth.api_key` 或 `auth.api_key_encoded`，但不能同时使用两者。

**使用独立 ID 和密钥的示例：**
```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        auth_type = "api_key"
        auth.api_key_id = "your_api_key_id"
        auth.api_key = "your_api_key_secret"
        index = "my_index"
    }
}
```

**使用编码密钥的示例：**
```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        auth_type = "api_key_encoded"
        auth.api_key_encoded = "eW91cl9hcGlfa2V5X2lkOnlvdXJfYXBpX2tleV9zZWNyZXQ="
        index = "my_index"
    }
}
```

### max_retry_count [int]

批次批量请求最大尝试大小

Sink 保留 Bulk 响应的整体状态和每个失败操作的错误详情。写入过程不使用成功操作的明细，因此响应会省略这些字段。

### vectorization_fields [array]
需要向量转换的字段名，Elasticsearch 7.3及以后的版本支持

### vector_dimensions [int]
向量维度，Elasticsearch 7.3及以后的版本支持

### max_batch_size [int]

每个 Sink Writer 在发送一次 Bulk API 请求前缓冲的最大文档数，默认值为 `10`。该参数按文档数计量，不是字节数限制。

批量导入时，建议显式设置此参数，并使用有代表性的数据逐步增大批大小进行测试。比较结果时，保持并行度和索引设置一致。例如：

```hocon
sink {
  Elasticsearch {
    hosts = ["http://localhost:9200"]
    index = "batch-import"
    max_batch_size = 1000
  }
}
```

`1000` 是用于测试的起点，并非所有场景下的最优值。增大批次可以分摊每次请求的开销，也会增加缓冲内存及低流量输入等待凑满批次的时间。评估时需同时考虑文档大小和并发的表级 Writer；限制文档数不能限制 HTTP 请求的字节数。批大小选择方法见 Elasticsearch 官方的[写入性能指南](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed)。

批任务结束时会刷新剩余文档。Zeta 上的低流量流任务可参考[Zeta 定时刷新](#zeta-定时刷新)，通过 `sink.flush.interval` 配置独立于批大小阈值的刷新间隔。

### tls_verify_certificate [boolean]

为 HTTPS 端点启用证书验证

### tls_verify_hostname [boolean]

为 HTTPS 端点启用主机名验证

### tls_keystore_path [string]

指向 PEM 或 JKS 密钥存储的路径。运行 SeaTunnel 的操作系统用户必须能够读取此文件

### tls_keystore_password [string]

指定的密钥存储的密钥密码

### tls_truststore_path [string]

指向 PEM 或 JKS 信任存储的路径。运行 SeaTunnel 的操作系统用户必须能够读取此文件

### tls_truststore_password [string]

指定的信任存储的密钥密码

### common options

Sink插件常用参数，请参考 [Sink常用选项](../common-options/sink-common-options.md) 了解详情

### schema_save_mode

在启动同步任务之前，针对目标侧已有的表结构选择不同的处理方案<br/>
选项介绍：<br/>
`RECREATE_SCHEMA` ：当表不存在时会创建，当表已存在时会删除并重建<br/>
`CREATE_SCHEMA_WHEN_NOT_EXIST` ：当表不存在时会创建，当表已存在时则跳过创建<br/>
`ERROR_WHEN_SCHEMA_NOT_EXIST` ：当表不存在时将抛出错误<br/>
`IGNORE` ：忽略对表的处理<br/>

### data_save_mode

在启动同步任务之前，针对目标侧已存在的数据选择不同的处理方案<br/>
选项介绍：<br/>
`DROP_DATA`： 保留数据库结构，删除数据<br/>
`APPEND_DATA`：保留数据库结构，保留数据<br/>
`ERROR_WHEN_DATA_EXISTS`：当有数据时抛出错误<br/>

### Zeta 定时刷新

该引擎级能力仅由 Zeta 支持，Spark 和 Flink 不会注入 `FlushSignal`。在 Zeta 中，可以在 `env` 块配置 `sink.flush.interval`，使未达到 `max_batch_size` 的待处理 bulk 请求也能定时写出。

:::tip

Elasticsearch 定时刷新不提供基于 2PC 的精确一次语义。Elasticsearch Sink 当前提供至少一次语义；如果文档 ID 不是确定性的，失败重试可能产生重复写入。

:::

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 300000
  sink.flush.interval = 5000
}

sink {
  Elasticsearch {
    hosts = ["localhost:9200"]
    index = "seatunnel-index"
    max_batch_size = 10000
  }
}
```

## 示例

简单示例

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "seatunnel-${age}"
        schema_save_mode="IGNORE"
    }
}
```

多表写入

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "${table_name}"
        schema_save_mode="IGNORE"
        multi_table_sink_replica = 1
    }
}
```
向量转换(vector data)

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "${table_name}"
        schema_save_mode="IGNORE"
        vectorization_fields = ["review_embedding"]  
        vector_dimensions = 1024 
    }
}
```

变更数据捕获 (Change data capture) 事件

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "seatunnel-${age}"
        schema_save_mode="IGNORE"
        # CDC required options
        primary_keys = ["key1", "key2", ...]
    }
}
```

变更数据捕获 (Change data capture) 事件多表写入

```conf
sink {
    Elasticsearch {
        hosts = ["localhost:9200"]
        index = "${table_name}"
        schema_save_mode="IGNORE"
        primary_keys = ["${primary_key}"]
    }
}
```

SSL 禁用证书验证

```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        username = "elastic"
        password = "elasticsearch"
        
        tls_verify_certificate = false
    }
}
```

SSL 禁用主机名验证

```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        username = "elastic"
        password = "elasticsearch"
        
        tls_verify_hostname = false
    }
}
```

SSL 启用证书验证

通过设置 `tls_keystore_path` 与 `tls_keystore_password` 指定证书路径及密码

```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        username = "elastic"
        password = "elasticsearch"
        
        tls_keystore_path = "${your elasticsearch home}/config/certs/http.p12"
        tls_keystore_password = "${your password}"
    }
}
```

配置表生成策略

通过设置 `schema_save_mode` 配置为 `CREATE_SCHEMA_WHEN_NOT_EXIST` 来支持不存在表时创建表

```hocon
sink {
    Elasticsearch {
        hosts = ["https://localhost:9200"]
        username = "elastic"
        password = "elasticsearch"
        
        schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
        data_save_mode = "APPEND_DATA"
    }
}
```

## 模式演变

CDC采集支持有限数量的模式更改。目前支持的模式更改包括：

* 添加列。

示例：
```hocon
env {
  # You can set engine configuration here
  parallelism = 5
  job.mode = "STREAMING"
  checkpoint.interval = 5000
  read_limit.bytes_per_second=7000000
  read_limit.rows_per_second=400
}

source {
  MySQL-CDC {
    server-id = 5652-5657
    username = "st_user_source"
    password = "mysqlpw"
    table-names = ["shop.products"]
    url = "jdbc:mysql://mysql_cdc_e2e:3306/shop"
    schema-changes.enabled = true
  }
}

sink {
  Elasticsearch {
    hosts = ["https://elasticsearch:9200"]
    username = "elastic"
    password = "elasticsearch"
    tls_verify_certificate = false
    tls_verify_hostname = false
    index = "schema_change_index"
    index_type = "_doc"
    "schema_save_mode"="CREATE_SCHEMA_WHEN_NOT_EXIST"
    "data_save_mode"="APPEND_DATA"
  }
}
```

## 变更日志

<ChangeLog />
