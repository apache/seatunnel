import ChangeLog from '../changelog/connector-http-clevertap.md';

# CleverTap

> CleverTap 源连接器

## 描述

通过 [Get Events API](https://developer.clevertap.com/docs/get-events-api) 读取 CleverTap 中单个事件的原始记录。连接器先为指定事件和日期范围请求游标,然后按游标逐页读取,直到响应中不再返回 `next_cursor`。该连接器为有界批处理源。

如需持续的批量导出,或读取该 API 不返回的通知类事件,请使用 CleverTap 的 S3 / GCS / 数据仓库导出,并配合对应的 SeaTunnel 源连接器。

## 主要特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [流处理](../../introduction/concepts/connector-v2-features.md)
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
| to_date | int | 是 | - | 结束日期(含),格式 `YYYYMMDD`,不得早于 `from_date`。 |
| schema | Config | 是 | - | 输出 schema,按字段名从每条记录中读取。 |
| region | String | 否 | - | 数据中心区域标识,如 `in1`、`sg1`、`us1`、`aps3`、`mec1`。未设置时使用默认地址 `https://api.clevertap.com`。 |
| base_url | String | 否 | - | 完整的 API 基础地址,优先于 `region`,例如用于代理。 |
| batch_size | int | 否 | 500 | 每页记录数,范围 1 到 5000。 |
| headers | Map | 否 | - | 额外的 HTTP 请求头。连接器会设置 CleverTap 认证头和 JSON 头。 |
| retry | int | 否 | 0 | I/O 失败后 HTTP 请求的最大重试次数。 |
| retry_backoff_multiplier_ms | int | 否 | 100 | 重试退避倍数(毫秒)。 |
| retry_backoff_max_ms | int | 否 | 10000 | 最大重试退避时间(毫秒)。 |
| connect_timeout_ms | int | 否 | 12000 | HTTP 连接超时(毫秒)。 |
| socket_timeout_ms | int | 否 | 60000 | HTTP Socket 超时(毫秒)。 |
| common-options | Config | 否 | - | 源插件通用参数,详见 [源端通用选项](../common-options/source-common-options.md)。 |

## 记录字段

每条 CleverTap 记录会以 JSON 形式交给 schema,因此 schema 可以引用其中任意字段,例如 `ts`(账号时区下的 14 位 `yyyyMMddHHmmss` 数字)、`profile`(包含 `objectId`、`email`、`platform`、`profileData` 等)、`event_props` 和 `session_props`。

## 使用说明

- 一个作业只导出一个事件,多个事件请配置多个源。
- 游标在创建 4 小时后或闲置 1 小时后失效,作业失败后会重新获取游标。
- CleverTap 对每个账号最多允许 3 个并发的 Get Events 请求。
- 当 CleverTap 仍在准备数据时会返回“请求仍在处理中”,连接器会等待 2 秒并最多重试 30 次。
- 通知类事件(Notification Sent、Bounce、Control Group、Rendered、System Control Group)无法通过该 API 获取。
- 请通过 SeaTunnel 变量替换或部署平台的密钥机制保管 `account_id` 和 `passcode`,不要写入共享配置文件。

## 任务示例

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

<ChangeLog />
