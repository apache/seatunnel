import ChangeLog from '../changelog/connector-starrocks.md';

# StarRocks

> StarRocks 源连接器

## 描述

通过`StarRocks`读取外部数据源数据。
`StarRocks`源连接器的内部实现是从`FE`获取查询计划，
将查询计划作为参数传递给`BE`节点，然后从`BE`节点获取数据结果。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [x] [支持用户定义拆分](../../introduction/concepts/connector-v2-features.md)

## 配置选项

| 名称                      | 类型     | 是否必须 | 默认值               | 说明                                                            |
|-------------------------|--------|------|-------------------|---------------------------------------------------------------|
| nodeUrls                | list   | 是    | -                 | StarRocks FE HTTP 地址，格式为 `["fe_ip:fe_http_port", ...]`。 |
| username                | string | 是    | -                 | StarRocks 用户名。                                               |
| password                | string | 是    | -                 | StarRocks 密码。                                                 |
| database                | string | 是    | -                 | StarRocks 数据库名。                                             |
| table                   | string | 否    | -                 | StarRocks 表名。未配置 `table_list` 时必须配置。                    |
| table_list              | array  | 否    | -                 | 要读取的表列表。未配置 `table` 时必须配置，每个表项可单独配置 `schema` 和过滤条件。 |
| schema                  | config | 否    | -                 | 输出数据结构。读取单表时配置在顶层，读取多表时配置在每个 `table_list` 表项中。     |
| scan_filter             | string | 否    | ""                | 下推到 StarRocks 源端执行的过滤表达式。                              |
| request_tablet_size     | int    | 否    | Integer.MAX_VALUE | 一个 SeaTunnel 分片最多包含的 tablet 数量，值越小通常分片越多。              |
| scan_connect_timeout_ms | int    | 否    | 1000              | 连接 StarRocks BE 进行扫描时的超时时间，单位毫秒。                       |
| scan_query_timeout_sec  | int    | 否    | 3600              | 查询超时时间，单位秒，`-1` 表示不限制。                                  |
| scan_keep_alive_min     | int    | 否    | 10                | 查询任务保持连接时长，单位分钟。                                         |
| scan_batch_rows         | int    | 否    | 1024              | 每次从 BE 节点读取的最大行数。                                         |
| scan_mem_limit          | long   | 否    | 1073741824        | 单个 BE 查询允许使用的最大内存，单位字节。                                 |
| max_retries             | int    | 否    | 3                 | 发送到 StarRocks 的重试请求次数。                                      |
| scan.params.*           | string | 否    | -                 | 额外 BE 扫描参数，发送到 StarRocks 前会去掉 `scan.params.` 前缀。           |
| be_host_port_mapping    | array  | 否    | -                 | StarRocks BE 的 `host:be_port` 与计算集群可访问的 `ip:be_port` 之间的映射，例如 StarRocks 部署在 Kubernetes 中的场景。 |

### nodeUrls [list]

`StarRocks` 集群地址配置格式 `["fe_ip:fe_http_port", ...]`。

### username [string]

`StarRocks` 用户名称。

### password [string]

`StarRocks` 用户密码。

### database [string]

`StarRocks` 数据库名。

### table [string]

`StarRocks` 表名。`table` 和 `table_list` 二选一配置。

使用 `table` 时，`schema` 配置在同一层；使用 `table_list` 时，`schema` 配置在每个表项内部。

### scan_filter [string]

过滤查询的表达式，该表达式透明地传输到`StarRocks` 。`StarRocks` 使用此表达式完成源端数据过滤。

例如

```
"tinyint_1 = 100"
```

### schema [config]

#### fields [Config]

SeaTunnel 输出的 StarRocks 数据结构。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。

当 StarRocks 返回布尔值，而源 schema 将该字段声明为 `TINYINT` 时，SeaTunnel 会将 `false` 转为字节值 `0`，
将 `true` 转为字节值 `1`，并保留 `null`。声明为 `BOOLEAN` 时保持布尔值。

示例

```
schema {
    fields {
        name = string
        age = int
    }
  }
```

### table_list [array]

`StarRocks` 表名列表。当一个作业需要同时读取多张 StarRocks 表时，使用此配置代替 `table`。
每个表项支持配置 `table`、`schema` 和 `scan_filter`。

### request_tablet_size [int]

与分区对应的`StarRocks tablet`的数量。此值设置得越小，生成的分区就越多。这将增加引擎的平行度，但同时也会给`StarRocks`造成更大的压力。

以下示例，用于解释如何使用`request_tablet_size`来控制分区的生成。

```
StarRocks 集群中表的 tablet 分布作为 follower

be_node_1 tablet[1, 2, 3, 4, 5]
be_node_2 tablet[6, 7, 8, 9, 10]
be_node_3 tablet[11, 12, 13, 14, 15]

1.如果没有设置 request_tablet_size，则单个分区中的 tablet 数量将没有限制。分区将按以下方式生成：

partition[0] 从 be_node_1 读取 tablet 数据：tablet[1, 2, 3, 4, 5]
partition[1] 从 be_node_2 读取 tablet 数据：tablet[6, 7, 8, 9, 10]
partition[2] 从 be_node_3 读取 tablet 数据：tablet[11, 12, 13, 14, 15]

2.如果设置了 request_tablet_size=3，则每个分区中最多包含 3 个 tablet。分区将按以下方式生成

partition[0] 从 be_node_1 读取 tablet 数据：tablet[1, 2, 3]
partition[1] 从 be_node_1 读取 tablet 数据：tablet[4, 5]
partition[2] 从 be_node_2 读取 tablet 数据：tablet[6, 7, 8]
partition[3] 从 be_node_2 读取 tablet 数据：tablet[9, 10]
partition[4] 从 be_node_3 读取 tablet 数据：tablet[11, 12, 13]
partition[5] 从 be_node_3 读取 tablet 数据：tablet[14,15]
```

### scan_connect_timeout_ms [int]

连接 StarRocks BE 进行扫描时的超时时间，单位毫秒。默认值以参数表为准。

### scan_query_timeout_sec [int]

在 `StarRocks` 中，查询超时时间的默认值为 1 小时，-1 表示没有超时限制。

### scan_keep_alive_min [int]

查询任务的保持连接时长，单位是分钟，默认值为 10 分钟。我们建议将此参数设置为大于或等于 5 的值。
### scan_batch_rows [int]

一次从 `BE` 节点读取的最大数据行数。增加此值可以减少引擎与 `StarRocks` 之间建立的连接数量，从而减轻由网络延迟引起的开销。
### scan_mem_limit [long]

单个查询在 BE 节点上允许的最大内存空间，单位为字节。默认值以参数表为准。

### max_retries [int]

发送到 `StarRocks` 的重试请求次数。

### scan.params. [string]

从 `BE` 节点扫描数据相关的参数。

### be_host_port_mapping  [array]

`StarRocks`集群`BE`的host:be_port与能够访问的ip:be_port映射关系。
该配置可选的，主要是解决计算集群不能够直接访问`BE`的`host`以及`be_port`的场景，如`StarRocks`部署在k8s中，但是flink不能直接访问`BE`的`host`以及`be_port`，利用此配置，`flink`可以能够访问`BE`以及`be_port`。

例如:

```
be_host_port_mapping = [
  {
    host_port = "be_host_1:9060"
    ip_port = "xx.xx.xx.xx:31088"
  }
]
```

## 示例 1

### 开箱即用作业示例

下面的作业配置完整、可直接运行：读取一张 StarRocks 表，并将每行数据打印到 SeaTunnel 日志。

1. 在 `${SEATUNNEL_HOME}/config/plugin_config` 中加入连接器并安装：

```plugin_config
--seatunnel-connectors--
connector-starrocks
connector-console
--end--
```

```bash
sh bin/install-plugin.sh
```

2. 将下面的作业保存为 `${SEATUNNEL_HOME}/config/starrocks-to-console.conf`，并把地址和凭据替换为你的实际值：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  StarRocks {
    nodeUrls = ["localhost:8030"]
    username = "root"
    password = "your_password"
    database = "test"
    table = "my_table"
    schema {
      fields {
        id = bigint
        name = string
        score = double
        created_at = timestamp
      }
    }
  }
}

sink {
  Console {}
}
```

3. 运行作业：

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/starrocks-to-console.conf -m local
```

作业结束后，日志中的 `Job Statistic Information` 会显示读写的行数。

### 单表读取

```
source {
  StarRocks {
    nodeUrls = ["starrocks_e2e:8030"]
    username = "root"
    password = "secret"
    database = "test"
    table = "e2e_table_source"
    scan_batch_rows = 10
    max_retries = 3
    schema {
        fields {
           BIGINT_COL = BIGINT
           LARGEINT_COL = STRING
           SMALLINT_COL = SMALLINT
           TINYINT_COL = TINYINT
           BOOLEAN_COL = BOOLEAN
           DECIMAL_COL = "DECIMAL(20, 1)"
           DOUBLE_COL = DOUBLE
           FLOAT_COL = FLOAT
           INT_COL = INT
           CHAR_COL = STRING
           VARCHAR_11_COL = STRING
           STRING_COL = STRING
           DATETIME_COL = TIMESTAMP
           DATE_COL = DATE
        }
    }
    scan.params.scanner_thread_pool_thread_num = "3"
    
  }
}
```

## 示例 2: 读取多表

```
source {
  StarRocks {
    nodeUrls = ["starrocks_e2e:8030"]
    username = "root"
    password = "secret"
    database = "test"
    table_list = [
    {
        table = "e2e_table_source"
        schema = {
            fields {
               BIGINT_COL = BIGINT
               LARGEINT_COL = STRING
               SMALLINT_COL = SMALLINT
               TINYINT_COL = TINYINT
               BOOLEAN_COL = BOOLEAN
               DECIMAL_COL = "DECIMAL(20, 1)"
               DOUBLE_COL = DOUBLE
               FLOAT_COL = FLOAT
               INT_COL = INT
               CHAR_COL = STRING
               VARCHAR_11_COL = STRING
               STRING_COL = STRING
               DATETIME_COL = TIMESTAMP
               DATE_COL = DATE
            }
        }
    },
    {
        table = "e2e_table_source_2"
        schema = {
            fields {
               BIGINT_COL_2 = BIGINT
               LARGEINT_COL_2 = STRING
               SMALLINT_COL_2 = SMALLINT
               TINYINT_COL_2 = TINYINT
               BOOLEAN_COL_2 = BOOLEAN
               DECIMAL_COL_2 = "DECIMAL(20, 1)"
               DOUBLE_COL_2 = DOUBLE
               FLOAT_COL_2 = FLOAT
               INT_COL_2 = INT
               CHAR_COL_2 = STRING
               VARCHAR_11_COL_2 = STRING
               STRING_COL_2 = STRING
               DATETIME_COL_2 = TIMESTAMP
               DATE_COL_2 = DATE
            }
        }
    }]
    scan_batch_rows = 10
    max_retries = 3
    scan.params.scanner_thread_pool_thread_num = "3"
    
  }
}
```

## 示例 3: 利用be_host_port_mapping获取数据

```
source {
  StarRocks {
    nodeUrls = ["starrocks_e2e:8030"]
    username = root
    password = ""
    database = "test"
    table = "e2e_table_source"
    scan_batch_rows = 10
    max_retries = 3
    schema {
        fields {
           BIGINT_COL = BIGINT
           LARGEINT_COL = STRING
           SMALLINT_COL = SMALLINT
           TINYINT_COL = TINYINT
           BOOLEAN_COL = BOOLEAN
           DECIMAL_COL = "DECIMAL(20, 1)"
           DOUBLE_COL = DOUBLE
           FLOAT_COL = FLOAT
           INT_COL = INT
           CHAR_COL = STRING
           VARCHAR_11_COL = STRING
           STRING_COL = STRING
           DATETIME_COL = TIMESTAMP
           DATE_COL = DATE
        }
    }
    scan.params.scanner_thread_pool_thread_num = "3"
    be_host_port_mapping = [
      {
        host_port = "be_host_1:9060"
        ip_port = "xx.xx.xx.xx:31088"
      }
    ]
  }
}
```

## 变更日志

<ChangeLog />
