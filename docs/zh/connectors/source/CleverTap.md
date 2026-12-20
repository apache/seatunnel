import ChangeLog from '../changelog/connector-http-clevertap.md';

# CleverTap

> CleverTap 源连接器

## 描述

通过 [Get Events API](https://developer.clevertap.com/docs/get-events-api) 读取 CleverTap 中单个事件的原始记录。连接器先为指定事件和日期范围请求游标,然后按游标逐页读取,直到响应中不再返回 `next_cursor`。该连接器可作为有界批处理源运行;在流模式下会持续轮询,并跳过已经发送过的记录。

如需持续的批量导出,或读取该 API 不返回的通知类事件,请使用 CleverTap 的 S3 / GCS / 数据仓库导出,并配合对应的 SeaTunnel 源连接器。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [ ] [并行度](../../introduction/concepts/connector-v2-features.md)
- [ ] [支持用户定义分片](../../introduction/concepts/connector-v2-features.md)

## 源选项

| 名称 | 类型 | 必填 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| account_id | String | 是 | - | CleverTap 账号 ID,通过 `X-CleverTap-Account-Id` 发送。 |
| passcode | String | 是 | - | CleverTap 账号 Passcode,通过 `X-CleverTap-Passcode` 发送。 |
| event_name | String | 是 | - | 要导出的单个事件名称,例如 `App Launched`。 |
| from_date | int | 是 | - | 起始日期(含),格式 `YYYYMMDD`。 |
| to_date | int | 批处理必填 | - | 结束日期(含),格式 `YYYYMMDD`,不得早于 `from_date`。批处理模式必填;流模式下默认为 `timezone` 时区的今天。 |
| schema | Config | 是 | - | 输出 schema,按字段名从每条记录中读取。 |
| region | String | 否 | - | 数据中心区域标识,如 `in1`、`sg1`、`us1`、`aps3`、`mec1`。未设置时使用默认地址 `https://api.clevertap.com`。 |
| base_url | String | 否 | - | 完整的 API 基础地址,优先于 `region`,例如用于代理。 |
| batch_size | int | 否 | 500 | 每页记录数,范围 1 到 5000。 |
| poll_interval_millis | int | 否 | 60000 | 流模式:两次轮询的间隔(毫秒)。 |
| timezone | String | 否 | UTC | 流模式:未设置 `to_date` 时用于计算“今天”的时区,请使用 CleverTap 账号的时区。 |
| lookback_seconds | int | 否 | 0 | 流模式:同时读取比已读最新记录早最多该秒数的记录,用于获取延迟到达的事件。 |
| headers | Map | 否 | - | 额外的 HTTP 请求头。连接器会设置 CleverTap 认证头和 JSON 头。 |
| retry | int | 否 | 0 | I/O 失败后 HTTP 请求的最大重试次数。 |
| retry_backoff_multiplier_ms | int | 否 | 100 | 重试退避倍数(毫秒)。 |
| retry_backoff_max_ms | int | 否 | 10000 | 最大重试退避时间(毫秒)。 |
| connect_timeout_ms | int | 否 | 12000 | HTTP 连接超时(毫秒)。 |
| socket_timeout_ms | int | 否 | 60000 | HTTP Socket 超时(毫秒)。 |
| common-options | Config | 否 | - | 源插件通用参数,详见 [源端通用选项](../common-options/source-common-options.md)。 |

## 记录字段

每条 CleverTap 记录会以 JSON 形式交给 schema,因此 schema 可以引用其中任意字段,例如 `ts`(账号时区下的 14 位 `yyyyMMddHHmmss` 数字)、`profile`(包含 `objectId`、`email`、`platform`、`profileData` 等)、`event_props` 和 `session_props`。

## 流模式

设置 `job.mode = "STREAMING"` 即可持续读取。Get Events API 只接受整天的日期范围,因此每次轮询会读取从已输出的最新记录所在日期到今天的所有天,连接器会跳过已经发送过的记录。

- **如何区分记录。** CleverTap 的记录没有事件 ID。连接器通过记录的时间(`ts`)、用户(`profile.objectId`)、`event_props` 和 `session_props` 来识别一条记录。用户资料的其他字段以及按时间窗口计算的事件汇总会被忽略(同一事件在两次读取之间可能变化),JSON 对象成员的顺序也无关紧要。因此同一秒内完全相同的两个事件会被视为一条。
- **投递保证。** 进度(最新的 `ts` 以及近期窗口内各记录的标识)保存在 checkpoint 中。故障后作业从最近一次完成的 checkpoint 恢复,该 checkpoint 之后已输出的记录可能被再次发送。这种重放的“至少一次”只针对不同的记录,即 `ts`、用户、`event_props` 和 `session_props` 的不同组合:取值完全相同的两个独立事件会被视为一条,晚于 `lookback_seconds` 才到达的记录则永远不会被读取,因此该数据源不保证上游每一次事件发生都至少投递一次,也不适合必须统计每个事件的场景。如果重复会造成影响,请使用幂等的 sink,例如按用户、`ts` 和事件数据做 upsert。
- **成本。** 每次轮询仍会下载该事件当天的全部数据,耗时会随一天中时间推移而增加。对非常大的一天首次扫描时,每条记录会占用一个很小的内存条目(并进入下一次 checkpoint),直到该次轮询结束;之后只保留 `lookback_seconds` 窗口内的条目。请根据事件量选择合适的 `poll_interval_millis`;CleverTap 对每个账号最多允许 3 个并发的 Get Events 请求。
- **延迟事件。** 设置 `lookback_seconds` 可读取比最新记录稍早的记录;超出该窗口才到达的记录不会被读取。
- **时间。** 每条记录都需要 `ts` 字段(API 会返回)。`ts` 为账号时区时间,请将 `timezone` 设置为一致。
- **日期。** API 会拒绝未来的日期。流模式下,晚于今天的 `to_date` 会被限制为今天;在到达 `from_date` 之前不会发起请求。

## 使用说明

- 一个作业只导出一个事件,多个事件请配置多个源。
- 游标在创建 4 小时后或闲置 1 小时后失效,作业失败后会重新获取游标。
- 批处理模式不做 checkpoint:作业重启后会从头重新读取整个日期范围。批处理模式下,晚于今天的 `to_date` 会被限制为今天,晚于今天的 `from_date` 会导致作业失败。
- 游标会按 CleverTap 返回的原样(包括其中的百分号转义)传给 CleverTap。
- CleverTap 对每个账号最多允许 3 个并发的 Get Events 请求。
- 当 CleverTap 仍在准备数据时会返回“请求仍在处理中”,连接器会等待 2 秒并最多重试 30 次。
- 通知类事件(Notification Sent、Bounce、Control Group、Rendered、System Control Group)无法通过该 API 获取。
- 请通过 SeaTunnel 变量替换或部署平台的密钥机制保管 `account_id` 和 `passcode`,不要写入共享配置文件。

## 任务示例(批处理)

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  CleverTap {
    region = "in1"
    account_id = "${CLEVERTAP_ACCOUNT_ID}"
    passcode = "${CLEVERTAP_PASSCODE}"
    event_name = "App Launched"
    from_date = 20240101
    to_date = 20240131
    batch_size = 1000
    schema = {
      fields {
        ts = bigint
        profile = {
          objectId = string
          email = string
          platform = string
        }
        event_props = string
      }
    }
  }
}

sink {
  Console {
  }
}
```

## 任务示例(流处理)

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}

source {
  CleverTap {
    region = "in1"
    account_id = "${CLEVERTAP_ACCOUNT_ID}"
    passcode = "${CLEVERTAP_PASSCODE}"
    event_name = "App Launched"
    from_date = 20240101
    timezone = "Asia/Kolkata"
    poll_interval_millis = 300000
    lookback_seconds = 600
    schema = {
      fields {
        ts = bigint
        profile = {
          objectId = string
          email = string
        }
        event_props = string
      }
    }
  }
}

sink {
  Console {
  }
}
```

<ChangeLog />
