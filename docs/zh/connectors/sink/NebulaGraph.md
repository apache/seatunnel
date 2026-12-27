import ChangeLog from '../changelog/connector-nebulagraph.md';

# NebulaGraph

> NebulaGraph 数据写入连接器

## 引擎支持

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

NebulaGraph Sink 将 SeaTunnel 数据行写入一个已存在的顶点 Tag 或边类型。连接器使用 NebulaGraph 3.5 及以上版本支持的参数化 DML。

作业启动前必须创建目标 Space 和相应的 Tag 或边类型。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [CDC](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持多表写入](../../introduction/concepts/connector-v2-features.md)

## 选项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|--------|------|
| hosts | list | 是 | - | `host:port` 格式的 graphd 地址列表，也支持带方括号的 IPv6 地址。 |
| username | string | 是 | - | NebulaGraph 用户名。 |
| password | string | 是 | - | NebulaGraph 密码。 |
| space | string | 是 | - | 已存在的 Space。 |
| tag | string | 写入顶点时必填 | - | 已存在的顶点 Tag。与 `edge_type` 二选一。 |
| vid_field | string | 写入顶点时必填 | - | 用作顶点 ID 的输入字段。 |
| edge_type | string | 写入边时必填 | - | 已存在的边类型。作业必须使用 `BATCH` 模式。 |
| src_vid_field | string | 写入边时必填 | - | 用作起点 ID 的输入字段。 |
| dst_vid_field | string | 写入边时必填 | - | 用作终点 ID 的输入字段。 |
| rank_field | string | 否 | - | 写入边时用作 rank 的输入字段。省略时 rank 为 `0`。 |
| write_fields | list | 否 | 除已配置的 ID 和 rank 外的全部字段 | 写入 Tag 或边属性的输入字段。 |
| write_mode | enum | 否 | `INSERT` | 顶点支持 `INSERT` 和 `UPDATE`，边支持 `INSERT`。 |
| batch_size | int | 否 | 500 | 每个 nGQL 请求包含的数据行数。 |
| timeout_millis | int | 否 | 30000 | 连接、socket 和 session 等待超时时间，单位为毫秒。 |
| max_retries | int | 否 | 0 | 首次写入失败后的重试次数。 |
| retry_interval_millis | int | 否 | 1000 | 重试间隔，单位为毫秒。 |
| common-options | | 否 | - | Sink 通用选项。 |

### write_mode [enum]

- 写入顶点时，`INSERT` 只接收 `INSERT` 行，并执行 `INSERT VERTEX IF NOT EXISTS`。重放数据不会覆盖已存在的顶点。
- 写入边时，`INSERT` 只接收 `INSERT` 行，并执行 `INSERT EDGE`。再次写入相同起点 ID、终点 ID、边类型和 rank 时会替换该边的属性。交换起点和终点或使用不同的 rank 会写入另一条边。
- `UPDATE` 接收 `INSERT` 和 `UPDATE_AFTER` 行，忽略 `UPDATE_BEFORE`，并执行 `UPDATE VERTEX`。目标顶点必须已经存在。

两种模式都会拒绝 `DELETE` 行。

### 通用选项

Sink 插件通用参数请参考 [Sink 通用选项](../common-options/sink-common-options.md)。

## 支持的数据类型

顶点 ID 和边的起点、终点 ID 支持 `STRING`、`TINYINT`、`SMALLINT`、`INT` 和 `BIGINT`，并且必须与 Space 的顶点 ID 类型匹配。rank 支持 `TINYINT`、`SMALLINT`、`INT` 和 `BIGINT`。配置的 ID 和 rank 字段均不能为空。NebulaGraph 的 rank 解析器会拒绝 `BIGINT` 的最小值 `-9223372036854775808`。

| SeaTunnel 属性类型 | NebulaGraph 参数值 |
|--------------------|--------------------|
| STRING | 字符串 |
| BOOLEAN | 布尔值 |
| BYTES | 二进制 |
| TINYINT / SMALLINT / INT / BIGINT | 整数 |
| FLOAT / DOUBLE | 浮点数 |
| DATE | date |
| TIME | time |
| TIMESTAMP | datetime |

其他属性类型会在 Sink 初始化时被拒绝。

## 写入语义和限制

- Sink 提供 at-least-once 语义，在达到 `batch_size`、准备 checkpoint 和关闭 writer 时刷新数据。
- `max_retries` 默认为 `0`，因为网络结果不明确时重试可能会重复写入。只有在当前写入模式对作业安全时才应启用重试。
- 每个 Sink 配置块只写入一个 Tag 或边类型。写入多个目标时请使用不同的 Sink 配置块。
- Space、Tag、边类型和属性名称只能包含字母、数字或下划线，并且不能以数字开头。
- 当前版本使用 NebulaGraph 默认的 Thrift socket，不提供 TLS 和 HTTP/2 配置。

## 任务示例

运行作业前先创建 Space 和 Tag，例如：

```ngql
CREATE SPACE IF NOT EXISTS examples(vid_type = FIXED_STRING(64));
USE examples;
CREATE TAG IF NOT EXISTS person(name string, age int);
```

Schema 在 graphd 上生效后，可以运行以下作业：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 2
    schema = {
      fields {
        id = string
        name = string
        age = int
      }
    }
  }
}

sink {
  NebulaGraph {
    hosts = ["localhost:9669"]
    username = "root"
    password = "nebula"
    space = "examples"
    tag = "person"
    vid_field = "id"
    write_fields = ["name", "age"]
    write_mode = "INSERT"
  }
}
```

在同一个 Space 写入边时，执行 `USE examples;` 后运行 `CREATE EDGE IF NOT EXISTS follows(strength int);`。作业继续使用 `BATCH` 模式，输入应包含 `source_id`、`destination_id`、`edge_rank` 和 `strength` 字段。

```hocon
sink {
  NebulaGraph {
    hosts = ["localhost:9669"]
    username = "root"
    password = "nebula"
    space = "examples"
    edge_type = "follows"
    src_vid_field = "source_id"
    dst_vid_field = "destination_id"
    rank_field = "edge_rank"
    write_fields = ["strength"]
  }
}
```

## 变更日志

<ChangeLog />
