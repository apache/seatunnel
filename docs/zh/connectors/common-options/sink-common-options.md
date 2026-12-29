---
sidebar_position: 4
---

# Sink 常用选项

> Sink 连接器常用参数

关于 Sink 写入模式、自动生成 SQL、`schema_save_mode`、`data_save_mode`、`custom_sql`、
`enable_upsert` 的选择，请先阅读 [Sink 写入模式与 Save Mode](sink-write-modes.md)。

:::caution 警告

旧的配置名称 `source_table_name` 已经过时，请尽快迁移到新名称 `plugin_input`。

:::

| 名称           | 类型     | 是否需要 | 默认值 | 说明 |
|--------------|--------|------|-----|------|
| plugin_input | list | Zeta 复杂作业必填 | - | 上游数据集名称或名称列表。 |
| multi_table_sink_replica | Int | 否    | 1   | 多表 sink writer 的副本数：当 sink 写多张表时，每个 sink 子任务为每张子表创建该数量的 writer。必须大于等于 1。大于 1 时需要 writer 声明副本模式，见下文。 |
| table_options | Map | 否    | -   | SaveMode 自动建表时传递给目标表的 sink 专属表选项。支持的键及其语义由各 sink 连接器（及其数据库方言）定义和校验，具体请参考对应连接器文档。 |
| metadata_datasource_id | string | 否    | -   | 用于从元数据中心获取连接配置的数据源 ID。指定后会从外部元数据服务获取连接信息（如 URL、用户名、密码），而不是使用直接配置。详见 [元数据 SPI](../../introduction/concepts/metadata-spi.md)。 |

### metadata_datasource_id [string]

用于从元数据中心获取连接配置的数据源 ID。当指定此参数时，连接器将从外部元数据服务获取连接详细信息（如 URL、用户名、密码），而不是使用直接配置。详见 [元数据 SPI](../../introduction/concepts/metadata-spi.md)。

### plugin_input [list]

将 `plugin_input` 设为上游 source 或 transform 通过 `plugin_output` 声明的数据集名称。可填写单个名称（字符串）或名称数组。选择多个数据集时，Zeta 会合并兼容的输入。

### multi_table_sink_replica [int]

多表 Sink 在一个子任务中为每张表运行的 writer 数量，因此每张表在全作业范围内的 writer 总数还会随 sink 并行度增加。
默认值为 1，小于 1 会在校验时报错。取值越大，单表写入并行度越高，资源占用也越大。取值大于 1 时，一张表的记录会被分配到
它的多个 writer 上，因此 writer 必须通过 `SupportMultiTableSinkWriter.replicaMode()` 声明如何安全地分配：

- `KEYED`：按 `primaryKey()` 给出的键路由，同一键的所有变更按顺序到达同一个 writer。声明该模式但没有键的
  writer 会被拒绝。Jdbc 声明该模式（`is_exactly_once` 除外），因此 Jdbc 表需要在表结构中有主键，
  或有 `primary_keys`（配置的，或从唯一键继承的）。`BYTES` 类型的键（例如 `BINARY` 或 `VARBINARY`）按数组对象的标识而不是内容哈希，同一个二进制键的
  变更可能到达不同的 writer：此类表请将该选项保持为 1。
- `RANDOM`：记录可以分配到任意 writer，只适用于写入结果与写入顺序无关的 writer。
- `UNSUPPORTED`（默认）：创建或恢复 writer 时作业失败，错误信息会给出表、连接器和 writer 类。此类
  Sink 请将该选项设置为 1。

每个 writer 有自己的 checkpoint 状态，不会迁移到其他 writer。如果恢复 checkpoint 会让部分状态没有对应的
writer，恢复会失败。修改该值（无论增大还是减小，增大时编号大于 0 的子任务也会对应到其他 writer）或改变 Sink
并行度之后都会出现这种情况。该检查对任何取值都会执行，包括默认值 1；保持 checkpoint 时的取值和并行度即可通过。
请在不恢复此类 checkpoint 的作业中修改该值。

### table_options [map]

SaveMode 自动建表（DDL 阶段，例如 `schema_save_mode = CREATE_SCHEMA_WHEN_NOT_EXIST`）时传递给目标表的 sink 专属表选项。这些选项不影响运行时的 INSERT/UPSERT 语句，也不会对已存在的表执行 `ALTER TABLE`。支持哪些键、如何生效由各 sink 连接器及其数据库方言决定，不支持的键会在作业提交阶段通过 option rule 校验提前报错。具体支持的选项请参考连接器文档（例如 JDBC sink 的 `table_options` 章节）。

## 重要说明

对于只有一个 source、一个 sink 且最多一个 transform 的 Zeta 作业，省略 `plugin_output` 或 `plugin_input` 时使用默认数据集标识 `DEFAULT_ID`。若 sink 的输入名称均未匹配到数据集，Zeta 会回退到最后生成的数据集。

如果 Zeta 作业包含多个 source、多个 transform 或多个 sink，每个 source 和 transform 都必须设置 `plugin_output`，每个 transform 和 sink 都必须设置 `plugin_input`。多个 sink 可以将各自的 `plugin_input` 设为同一个输出名称，消费同一数据集。

## Examples

```bash
source {
    FakeSource {
      parallelism = 2
      plugin_output = "fake"
      schema = {
        fields {
          name = "string"
          age = "int"
        }
      }
    }
}

transform {
    Filter {
      plugin_input = "fake"
      fields = [name]
      plugin_output = "fake_name"
    }
    Filter {
      plugin_input = "fake"
      fields = [age]
      plugin_output = "fake_age"
    }
}

sink {
    Console {
      plugin_input = "fake_name"
    }
    Console {
      plugin_input = "fake_age"
    }
}
```
