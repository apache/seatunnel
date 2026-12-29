import ChangeLog from '../changelog/connector-lance.md';

# Lance

> Lance sink 连接器

## 支持的引擎

> Spark 3.4 及以上版本<br/>
> Flink 暂不支持<br/>
> SeaTunnel Zeta<br/>

## 主要特性

- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表写入](../../introduction/concepts/connector-v2-features.md)
- [ ] [定时刷新](../../introduction/concepts/connector-v2-features.md)

## 描述

Lance sink 用于把 SeaTunnel 数据写入 Lance 数据集。它可以根据上游 SeaTunnel 表结构创建 Lance 表，并按配置的 Lance 写入模式创建或追加数据。

当前连接器支持基于目录的 Lance namespace。
它仅提供 sink，没有 Lance source 连接器。

## 依赖

```xml
<dependency>
    <groupId>com.lancedb</groupId>
    <artifactId>lance-core</artifactId>
    <version>0.33.0</version>
</dependency>

<dependency>
    <groupId>com.lancedb</groupId>
    <artifactId>lance-namespace-core</artifactId>
    <version>0.0.14</version>
</dependency>
```

## Sink 配置项

| 名称                               | 类型      | 是否必填 | 默认值         | 说明                                                 |
|------------------------------------|-----------|----------|----------------|------------------------------------------------------|
| dataset_path                       | string    | 否       | /test.lance    | Lance 数据集路径。目录 namespace 下通常是本地数据路径。 |
| namespace_type                     | string    | 否       | dir            | Lance namespace 类型。当前仅支持 `dir`。             |
| namespace_id                       | string    | 否       | ""             | Lance namespace ID。                                 |
| namespace_ids                      | list      | 否       | []             | 解析目标表 namespace 时使用的 namespace 路径片段。    |
| root_namespace_path                | string    | 否       | /tmp           | Lance namespace 的根路径。                           |
| table                              | string    | 否       | test           | 目标 Lance 表名。设置后会覆盖上游表名。               |
| lance.write.batch-size             | int       | 否       | 10000          | Writer 内存攒批行数，满批后落成一个 fragment。       |
| lance.write.max-rows-per-file      | int       | 否       | 10             | 单个 Lance 文件最多写入的行数。                      |
| lance.write.max-rows-per-group     | int       | 否       | 20             | 单个 Lance row group 最多写入的行数。                |
| lance.write.max-bytes-per-file     | long      | 否       | 20480          | 单个 Lance 文件最多写入的字节数。                    |
| lance.write.mode                   | string    | 否       | CREATE         | Lance 写入模式，会传给 Lance `WriteParams.WriteMode`。 |
| lance.write.enable.stable.row.ids  | boolean   | 否       | true           | 写入 Lance 时是否启用稳定 row ID。                   |
| lance.write.storage.options        | map       | 否       | {}             | 传给 Lance 的额外存储参数。                          |
| multi_table_sink_replica           | int       | 否       | 1              | 多表写入时的 sink 并行副本数。请保持为 1：Lance writer 尚未声明副本模式，取值大于 1 会被拒绝。详见 [Sink 常用选项](../common-options/sink-common-options.md)。 |

### dataset_path

Lance 数据的目录或数据集路径。使用本地目录模式时，请确保 SeaTunnel 运行环境有权限创建并写入该路径。

显式配置时，该值不能为空字符串或仅包含空白字符。省略时仍使用默认值 `/test.lance`。

### namespace_type

Lance namespace 类型。当前连接器支持 `dir`。

显式配置时，该值不能为空字符串或仅包含空白字符。省略时仍使用默认值 `dir`。

### namespace_id

目录 namespace 实现使用的 namespace 名称。本地目录模式下可以填写类似 `root` 的简单名称。

### namespace_ids

解析目标表 namespace 时使用的额外路径片段。如果直接写入根 namespace，可以保持为空。

### root_namespace_path

Lance namespace 的根目录。SeaTunnel 运行用户需要有权限在该目录下创建和写入文件。

### table

目标 Lance 表名。不设置时，如果上游存在表名，连接器会使用上游表名；该配置本身的默认值是 `test`。

### lance.write.batch-size

Writer 在内存中攒多少行后再转换成 **一个** Lance fragment 并 append。默认值是 `10000`（此前 Writer 固定攒 `1000` 行），取值必须不小于 `1`。

Lance 是列存格式，`10000` 行一个 fragment 可能仍然偏小。每个 fragment 行数过少，会产生大量小列存文件，增加后续的读写放大。调大后 fragment 更少、更大，但每个 Writer flush 前在内存里攒的行也更多。资源充足时可以调大这个值，资源紧张时（例如宽表或向量列）应调小。

即使未凑满该行数，checkpoint（`prepareCommit`）和 sink close 时也会 flush。

### lance.write.mode

控制 Lance 的写入方式。默认值是 `CREATE`。该值需要是 Lance `WriteParams.WriteMode` 支持的值：`CREATE`、`APPEND` 或 `OVERWRITE`。

### lance.write.enable.stable.row.ids

写入 Lance 时是否启用稳定的 row ID。连接器会把这个选项读入 `LanceSinkConfig.enableStableRowIds`，并通过 `getEnableStableRowIds()` 暴露，但**当前实现中该值仅被解析，还未真正传入底层的 Lance `WriteParams`**（`LanceSinkWriter.initializeDataset()` 构造的 `WriteParams` 不包含这个开关），目前切换它对写入路径没有可见效果。这是一项已知的缺口，需要后续连接器提交来补齐。

### lance.write.storage.options

以键值对形式传递额外的 Lance 存储参数。连接器执行的每一个数据集操作（打开、创建、写入 fragment）都会应用这些参数，因此对象存储上的数据集路径（如 `s3://`）会使用配置的凭据完成认证，而不会退回读取环境中的 `AWS_*` 环境变量。Lance catalog 连接目录 namespace 和读取数据集 schema 时同样消费该选项。

示例：

```hocon
lance.write.storage.options = {
  key1 = "value1"
  key2 = "value2"
}
```

### multi_table_sink_replica

多表写入时的 sink 并行副本数。请保持为 1：Lance writer 尚未声明副本模式，取值大于 1 会被拒绝。详见 [Sink 常用选项](../common-options/sink-common-options.md)。

## 数据类型映射

Lance 使用 Apache Arrow 类型系统。sink 会根据上游 SeaTunnel 表结构创建 Lance schema。`TINYINT`、`SMALLINT` 和 `INT` 写为 Arrow `int32`，`BIGINT` 写为 Arrow `int64`。如果数据集已经存在，sink 会按已有列的类型写入，因此早期版本创建为 `int32` 的 `BIGINT` 列，仍会截断超出有符号 32 位范围的值。

| SeaTunnel 数据类型 | Lance / Arrow 数据类型 |
|--------------------|------------------------|
| BOOLEAN            | bool                   |
| TINYINT            | int32                  |
| SMALLINT           | int32                  |
| INT                | int32                  |
| BIGINT             | int64                  |
| FLOAT              | float64（值会被提升为 double）      |
| DOUBLE             | float64                |
| DECIMAL            | decimal128             |
| NULL               | null                   |
| BYTES              | binary                 |
| DATE               | date32                 |
| TIME               | time32（毫秒精度）     |
| TIMESTAMP          | timestamp（微秒精度，Asia/Shanghai 时区） |
| STRING             | utf8                   |
| ARRAY              | list                   |

暂不支持 Map 列。Lance 原生格式会拒绝 Arrow Map 值，因此 sink 在构建 schema 时会直接报错。请在写入 Lance 之前将 Map 序列化为字符串，或展开成多个列。

:::tip

Sink 不会按 `UPDATE` / `DELETE` 行类型执行 CDC 语义 —— 每条上游记录都会按 `lance.write.mode` 追加到 Lance 数据集中。在流式模式下，Writer 会在达到 `lance.write.batch-size` 以及每个 checkpoint 时把内存中的行缓冲写入 Lance。

:::

## 任务示例

### 写入 FakeSource 数据到 Lance

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 100
    schema = {
      fields {
        c_string = string
        c_boolean = boolean
        c_tinyint = tinyint
        c_smallint = smallint
        c_int = int
        c_bigint = bigint
        c_float = float
        c_double = double
        c_decimal = "decimal(30, 8)"
        c_bytes = bytes
        c_date = date
        c_timestamp = timestamp
      }
    }
    plugin_output = "fake"
  }
}

sink {
  Lance {
    dataset_path = "/tmp/seatunnel_mnt/lanceTest/lance_sink_table"
    namespace_type = "dir"
    namespace_id = "root"
    table = "lance_sink_table"
  }
}
```

### 使用 APPEND 模式并调大文件分片

`APPEND` 模式会保留已有数据集并写入新行。追加大批量数据、并且可以接受更大内存缓冲时，调大 `lance.write.batch-size` 可以减少产生的 Lance fragment 数量。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 1000000
    schema = {
      fields {
        c_string = string
        c_int = int
      }
    }
    plugin_output = "fake"
  }
}

sink {
  Lance {
    dataset_path = "/tmp/seatunnel_mnt/lanceTest/lance_sink_table"
    namespace_type = "dir"
    namespace_id = "root"
    table = "lance_sink_table"
    lance.write.mode = "APPEND"
    lance.write.batch-size = 100000
    lance.write.max-rows-per-file = 100000
    lance.write.max-rows-per-group = 5000
    lance.write.max-bytes-per-file = 134217728
  }
}
```

### 流式追加并按 Checkpoint 刷新

```hocon
env {
  parallelism = 2
  job.mode = "STREAMING"
  checkpoint.interval = 30000
}

source {
  FakeSource {
    row.num = 1000
    schema = {
      fields {
        c_string = string
        c_int = int
      }
    }
    plugin_output = "fake_stream"
  }
}

sink {
  Lance {
    plugin_input = "fake_stream"
    dataset_path = "/tmp/seatunnel_mnt/lanceTest/lance_sink_table"
    namespace_type = "dir"
    namespace_id = "root"
    table = "lance_sink_table"
    lance.write.mode = "APPEND"
  }
}
```

## 更新日志

<ChangeLog />
