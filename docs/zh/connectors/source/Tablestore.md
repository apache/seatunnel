import ChangeLog from '../changelog/connector-tablestore.md';

# Tablestore

> Tablestore 源连接器

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 描述

通过 Tablestore Tunnel 从阿里云 Tablestore 读取全量和增量数据。

## 主要特性

- [x] [批](../../introduction/concepts/connector-v2-features.md)
- [x] [流](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [cdc](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [x] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户自定义切片](../../introduction/concepts/connector-v2-features.md)

## 选项

| 参数名            | 类型   | 是否必填 | 默认值 | 描述 |
|-------------------|--------|----------|--------|------|
| end_point         | string | 是       | -      | Tablestore 访问地址，例如 `https://<instance>.<region>.ots.aliyuncs.com`。 |
| instance_name     | string | 是       | -      | Tablestore 实例名称。 |
| access_key_id     | string | 是       | -      | 访问 Tablestore 使用的 AccessKey ID。 |
| access_key_secret | string | 是       | -      | 访问 Tablestore 使用的 AccessKey Secret。 |
| table             | string | 是       | -      | Tablestore 表名。读取多张表时，用英文逗号分隔。 |
| primary_keys      | array  | 是       | -      | 主键名。读取多张表时，需要按 `table` 的顺序为每张表配置一个主键名。 |
| schema            | config | 是       | -      | 输出数据结构。更多详情请参考 [Schema 特性](../../introduction/concepts/schema-feature.md)。 |

## 使用说明

- `job.mode = "BATCH"` 使用 `BaseData` 通道。每个读取器通过 `DescribeTunnel` 确认分配给它的所有表都已完成全量读取后才会结束。未分配到表的读取器在分片分配完成后即可结束。
- 新启动的 `job.mode = "STREAMING"` 作业使用 `BaseAndStream` 通道，在全量读取完成后继续消费增量记录。
- 分片分配失败时，数据源会向引擎报告错误，并保留分配失败和尚未分配的分片，供恢复时重新分配。
- `end_point`、`instance_name`、`access_key_id`、`access_key_secret` 和 `table` 不能为空白，`primary_keys` 至少需要包含一个元素。缺失、为空或仅包含空白字符的值会在配置校验阶段被拒绝，不会建立任何连接。
- 当 `table` 配置多张表时，`primary_keys` 的数量必须和表数量一致。例如 `table = "orders,users"` 且两张表都使用 `id` 作为主键字段时，可以配置 `primary_keys = ["id", "id"]`。
- 多表读取共用一个 `schema` 配置，因此这些表的输出字段需要保持兼容。
- 源连接器会根据 Tablestore 的变更记录输出 `INSERT`、`UPDATE_AFTER` 和 `DELETE` 类型的数据。
- 不建议把 `access_key_id` 和 `access_key_secret` 直接写入会提交到代码仓库的任务文件中，建议使用运行时变量替换或部署环境支持的密钥管理方式。

### 故障恢复

在 SeaTunnel 上一次成功保存检查点后，Tablestore 的消费位点可能继续前移。仅凭通道 ID 重连可能跳过下游已回滚的记录。读取器会新建通道重放数据。重放可能产生重复记录，建议使用支持幂等写入的目标端或在下游去重。

- `BATCH` 使用 `BaseData` 重新扫描每张未读完的表。扫描只能读取表中的当前数据，无法还原已修改或删除的行的旧值。
- `STREAMING` 在检查点中为每张表保存毫秒级重放时间戳。读取器采用消费进度最慢的分区（Channel）的消费时间，尚无进度时使用原通道的创建时间。如果检查点已记录全量读取完成，恢复时使用 `Stream`，否则使用 `BaseAndStream` 重新全量读取。两种通道均从保存的时间戳开始重放增量记录。

如果早期检查点仅保存了通道 ID，请保留原通道。读取器会校验通道 ID，并以原通道的创建时间作为增量重放起点。

恢复时，重放时间戳距当前时间的间隔最多为该表的 Stream 日志保留时长减去 5 分钟。如果 Tablestore 拒绝该时间戳，恢复将失败。日志保留时长还需覆盖重新全量读取和追赶增量进度所需的时间，以免增量记录在读取前过期。

## 示例

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
}

source {
  Tablestore {
    end_point = "https://<instance>.<region>.ots.aliyuncs.com"
    instance_name = "<instance-name>"
    access_key_id = "${ACCESS_KEY_ID}"
    access_key_secret = "${ACCESS_KEY_SECRET}"
    table = "orders"
    primary_keys = ["order_id"]
    schema = {
      fields {
        order_id = string
        user_id = string
        amount = double
        updated_at = string
      }
    }
  }
}

sink {
  Console {}
}
```

### 多表示例

```hocon
env {
  parallelism = 2
  job.mode = "STREAMING"
}

source {
  Tablestore {
    end_point = "https://<instance>.<region>.ots.aliyuncs.com"
    instance_name = "<instance-name>"
    access_key_id = "${ACCESS_KEY_ID}"
    access_key_secret = "${ACCESS_KEY_SECRET}"
    table = "orders,users"
    primary_keys = ["id", "id"]
    schema = {
      fields {
        id = string
        value = string
        updated_at = string
      }
    }
  }
}

sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
