import ChangeLog from '../changelog/connector-cassandra.md';

# Cassandra

> Cassandra 接收器连接器

## 引擎支持

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

以批处理方式将数据写入 Apache Cassandra。

sink 会把数据写入已经存在的 Cassandra 表。如果不配置 `fields`，连接器会使用目标 Cassandra 表里的全部字段。
如果配置了 `fields`，则只写这些字段，并且每个字段都必须存在于目标表中。

连接器不会自动创建 keyspace、表或缺失字段。启动任务前请先准备好目标 Cassandra 表结构。

## 支持的数据源信息

| 数据源      | 支持版本 | 依赖 |
|-----------|--------|------|
| Cassandra | 通用    | [下载](https://mvnrepository.com/artifact/org.apache.seatunnel/connector-cassandra) |

## 关键特性

- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)

## Sink 选项

| 名称              | 类型    | 是否必填 | 默认值      | 描述 |
|-------------------|---------|----------|-------------|------|
| host              | String  | 是       | -           | Cassandra 集群地址，格式是 `host:port`，多个地址用逗号分隔。 |
| keyspace          | String  | 是       | -           | Cassandra 会话使用的 keyspace。 |
| table             | String  | 是       | -           | 目标 Cassandra 表名。 |
| username          | String  | 否       | -           | Cassandra 用户名，需要和 `password` 一起配置。 |
| password          | String  | 否       | -           | Cassandra 密码，需要和 `username` 一起配置。 |
| datacenter        | String  | 否       | datacenter1 | Cassandra Java Driver 使用的本地数据中心名称。 |
| consistency_level | String  | 否       | LOCAL_ONE   | 该选项会被解析和校验，但当前 Sink 不会把它应用到写入语句；写入一致性由 Driver 默认值决定。 |
| fields            | Array   | 否       | -           | 要写入的目标字段。不配置时写入目标表的全部字段。 |
| batch_size        | int     | 否       | 5000        | 每次 flush 前最多缓存的行数。 |
| batch_type        | String  | 否       | UNLOGGED    | Cassandra batch 类型，常用值包括 `LOGGED`、`UNLOGGED`、`COUNTER`。 |
| async_write       | boolean | 否       | true        | 是否异步执行写入。 |
| common-options    |         | 否       | -           | Sink 插件通用参数，例如 `plugin_input`。 |

### host [string]

所有配置的主机都会作为初始连接地址传递给驱动。当某个主机不可用时，驱动可以尝试其他配置的主机。这不会改变一致性级别，也不保证在没有可达节点时连接成功。

`Cassandra` 的集群地址，格式为 `host:port` , 允许指定多个 `hosts` . 例如
`"cassandra1:9042,cassandra2:9042"`.

### keyspace [string]

`Cassandra` 键空间.

### table [String]

`Cassandra` 的表名.

### username [string]

`Cassandra` 用户的用户名.

### password [string]

`Cassandra` 用户的密码.

### datacenter [String]

`Cassandra` 的数据中心, 默认为 `datacenter1`.

### consistency_level [String]

该选项会被解析和校验（默认 `LOCAL_ONE`），但当前 Sink 写入器不会把它应用到写入语句；写入一致性
使用 Driver 默认级别。

### fields [array]

需要写入到 `Cassandra` 的字段。如果不配置，连接器会读取目标表结构，并写入目标表中的全部字段。

如果配置了该选项，字段名必须存在于目标 Cassandra 表中，也必须存在于上游 SeaTunnel 数据中。
连接器会在写入器初始化时一次性解析所有配置字段，因此上游行类型中缺少某个配置字段时，作业会在启动
阶段、读取第一行数据之前就失败。预编译语句按配置的字段顺序绑定参数，即使上游行类型中的字段顺序不同，
也以配置的字段顺序为准。

当上游数据中有不需要写入 Cassandra 的额外字段时，可以使用该选项只选择目标字段。

### batch_size [int]

通过 [Cassandra-Java-Driver](https://github.com/datastax/java-driver) 每次写入的行数,
默认值 `5000`. 当 `async_write = false` 时，缓冲的行达到这个数量后，Sink 会把它们作为一个批次发送。当 `async_write = true` 时，
每发送这么多行，Sink 会等待正在进行的异步写入完成，因此同时进行的写入不会超过这个数量。

### batch_type [String]

`Cassandra` 批处理模式, 默认值 `UNLOGGED`.

### async_write [boolean]

`cassandra` 是否以异步模式写入, 默认值 `true`. 两种模式下，被 Cassandra 拒绝的行都会导致作业失败，并且
在 checkpoint 完成前，该 checkpoint 之前收到的每一行都会写入。

### common-options

Sink 插件通用参数，详情请参考 [Sink 常用选项](../common-options/sink-common-options.md)。

## 注意事项

- 任务启动前，目标 keyspace 和表必须已经存在。
- `list`、`set` 和 `map` 列中的值与标量列使用相同的转换规则。例如，`ARRAY<STRING>` 字段可以写入 `list<uuid>`、`set<inet>` 或 `list<varint>` 列。如果 `map` 中的两个键在转换后相等，任务会失败。
- `fields` 适合上游数据有额外字段、只想写入其中一部分字段的场景；它不是建表配置。
- `async_write = true`（默认）下每行都会作为独立的异步语句发送，每发送 `batch_size` 行，Sink 会等待正在进行的写入完成；`async_write = false` 时，行才会按 `batch_type` 聚合成一个批次，每次 flush 最多包含 `batch_size` 条。
  每次 checkpoint 时，Sink 会写入缓冲的行并等待正在进行的写入完成，因此 Sink 提供至少一次（at-least-once）语义：恢复后的作业可能会再次写入部分行。
- 只有引擎中止 writer 时，Sink 才会丢弃仍在缓冲中的行而不发送：Spark 在写入或准备 checkpoint 失败后中止，
  Zeta 在准备 checkpoint 失败后中止。其他情况下，失败的任务会正常关闭 Sink，关闭时会先写入缓冲的行，
  因此失败前收到的行可能已经写入表中。无论哪种情况，引擎在重试任务或恢复作业时都会再次写入最后一个
  checkpoint 之后的行，即上文所述的至少一次语义。
- 启动时，Sink 会从 Driver 的 schema 元数据中读取目标表的主键；如果元数据中没有该表，会再从服务端读取一次 schema。
  这样，主键为 NULL 的行会在发送任何数据之前使作业失败，并给出表名和列名。如果仍然无法读取主键，作业会以错误 `CASSANDRA-06` 失败。
- 连接器底层使用 Cassandra Java Driver；认证相关参数与 Driver 保持一致。注意：`consistency_level` 当前
  仅被接受、不会应用到写入语句；如需调整写入一致性级别，请调整集群/客户端的 Driver 默认配置。
- `batch_type = "UNLOGGED"` 是常见默认值；当正确性优先于吞吐时使用 `LOGGED`，counter 表使用 `COUNTER`。

## 任务示例

### 写入 Cassandra

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Cassandra {
    host = "localhost:9042"
    username = "cassandra"
    password = "cassandra"
    datacenter = "datacenter1"
    keyspace = "test"
    cql = "select * from source_table"
    plugin_output = "source_table"
  }
}

sink {
  Cassandra {
    host = "localhost:9042"
    username = "cassandra"
    password = "cassandra"
    datacenter = "datacenter1"
    keyspace = "test"
    table = "sink_table"
    async_write = true
  }
}
```

### 写入指定字段

```hocon
sink {
  Cassandra {
    host = "localhost:9042"
    username = "cassandra"
    password = "cassandra"
    datacenter = "datacenter1"
    keyspace = "test"
    table = "sink_table"
    fields = ["id", "c_int", "c_text"]
    batch_size = 1000
    batch_type = "UNLOGGED"
    async_write = true
  }
}
```

### 将 MySQL CDC 事件流式写入 Cassandra

把 MySQL CDC 事件通过 Cassandra sink 写入下游，需要把 CDC 的行类型映射成表字段。Cassandra
按行执行 `INSERT`，CDC 的 `DELETE` 可以通过写入 `is_deleted` 字段并在下游过滤掉来实现：

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}

source {
  MySQL-CDC {
    base-url = "jdbc:mysql://mysql:3306/test"
    username = "root"
    password = "mysqlpw"
    table-names = ["test.orders"]
  }
}

sink {
  Cassandra {
    host = "cassandra1:9042,cassandra2:9042"
    keyspace = "test"
    table = "orders"
    fields = ["id", "order_id", "customer", "amount", "is_deleted"]
    batch_size = 2000
    batch_type = "UNLOGGED"
    async_write = true
  }
}
```

> **注意**：上面示例中的 `is_deleted` 字段不会由 MySQL-CDC 自动产出，也不会被 Cassandra
> sink 根据 `RowKind` 推导。你需要自行提供——既可以让上游 MySQL 表本身带有 `is_deleted`
> 列，也可以在 source 和 sink 之间增加一个 Transform-V2（例如 `sql`、`replace`）从 CDC 的
> `RowKind` 合成该字段。否则 `DELETE` 事件会被当作普通 upsert 写回 Cassandra。

## 变更日志

<ChangeLog />
