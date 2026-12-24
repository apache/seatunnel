import ChangeLog from '../changelog/connector-http-gong.md';

# Http-Gong

> Gong 源连接器

## 描述

从 Gong API（`GET /v2/calls`）读取指定时间窗口内的通话元数据。基于
`connector-http-base` 构建。仅支持批处理模式。

## 主要特性

- [x] 批处理
- [ ] 流处理
- [ ] 精确一次
- [ ] 列投影
- [ ] 并行度

## 选项

| 名称 | 类型 | 是否必填 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| access_key | String | 是 | - | Gong access key。 |
| access_key_secret | String | 是 | - | Gong access key secret。 |
| from_date_time | String | 是 | - | 通话时间窗口开始，ISO 8601，例如 `2026-12-01T00:00:00Z`。 |
| to_date_time | String | 是 | - | 通话时间窗口结束，ISO 8601，必须晚于 `from_date_time`。 |
| workspace_id | String | 否 | - | 可选的 Gong workspace id 过滤。 |
| base_url | String | 否 | `https://api.gong.io` | Gong API 基础 URL。 |
| retry | Int | 否 | `3` | HTTP 429 和 5xx 错误的最大重试次数。 |
| retry_backoff_multiplier_ms | Int | 否 | `100` | 退避乘数（毫秒）。 |
| retry_backoff_max_ms | Int | 否 | `10000` | 最大退避时间（毫秒）。 |

### access_key / access_key_secret
Gong access key 和 secret，通过 HTTP Basic 认证发送。本连接器不会记录 secret。

### from_date_time / to_date_time
显式有界时间窗口。Gong 返回在该范围内开始的通话。

### retry
HTTP 429 和 5xx（以及基础客户端中的 IOExceptions）的最大重试次数。退避时间从
`retry_backoff_multiplier_ms` 开始翻倍，最高可达 `retry_backoff_max_ms`。不遵循
`Retry-After`。

## 输出列

每行一条通话：`id`、`url`、`title`、`scheduled`（timestamp with time zone）、`started`
（timestamp with time zone）、`duration`（long，秒）、`primary_user_id`、`direction`、`system`、
`scope`、`media`、`language`、`workspace_id`、`sdr_disposition`、
`client_unique_id`、`custom_data`、`purpose`、`meeting_url`、`is_private`
（boolean）。其他列为 STRING，Gong 未返回时可以为 null。

## 示例

```hocon
env {
  parallelism = 1
  job.mode = BATCH
}

source {
  Gong {
    access_key = "your-access-key"
    access_key_secret = "your-access-key-secret"
    from_date_time = "2026-12-01T00:00:00Z"
    to_date_time = "2026-12-08T00:00:00Z"
    plugin_output = "gong_calls"
  }
}

sink {
  Console {
    plugin_input = "gong_calls"
  }
}
```

## 注意事项

每次运行从第一页开始读取时间窗口，沿 `records.cursor` 翻页，直到 Gong 不再返回
cursor。发生故障后，重启的任务会从头重新读取，并可能发出已经发送过的行。每行
包含通话 `id`，可以协助幂等的下游 Sink 去重或更新，但连接器不提供送达保证。

<ChangeLog />
