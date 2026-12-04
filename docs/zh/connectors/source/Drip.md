<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

import ChangeLog from '../changelog/connector-http-drip.md';

# Drip

`Drip` Source 在 SeaTunnel 有界作业中使用 Drip v2 API 读取可访问的账户和账户资源。源并行度设为 1。通过 `token` 提供个人 API 令牌，连接器经 HTTPS 使用 Basic 鉴权，用户名是令牌，密码为空。 [Drip 鉴权](https://developer.drip.com/#authentication)

## 资源

| 资源 | `/v2` 后的原生 GET 路径 | 原生分页 |
| --- | --- | --- |
| `accounts` | `/accounts` | 无 |
| `broadcasts` | `/{account_id}/broadcasts` | `page`、`per_page`，最多 100 |
| `campaigns` | `/{account_id}/campaigns` | `page` |
| `users` | `/user` | 无 |
| `workflows` | `/{account_id}/workflows` | `page` |
| `subscribers` | `/{account_id}/subscribers` | `page`、`per_page`，最多 1000 |
| `custom_fields` | `/{account_id}/custom_field_identifiers` | 无 |
| `conversions` | `/{account_id}/goals` | 无 |
| `events` | `/{account_id}/event_actions` | `page`、`per_page`，最多 1000 |
| `tags` | `/{account_id}/tags` | 无 |
| `webhooks` | `/{account_id}/webhooks` | 无 |

只要选择了账户级资源，连接器就会先发现可访问的账户 ID，即使不输出账户行。选择 `accounts` 时会先输出账户。其他资源按配置顺序读取，每个账户级资源遍历全部已发现账户。只选择 `users` 时无需账户请求。订阅者和广播使用服务端默认筛选，即读取活跃订阅者，且省略已删除的广播。 [Drip API 资源及分页](https://developer.drip.com/#pagination)

连接器核对 `meta.page`、`meta.count`、`meta.total_pages` 和 `meta.total_count`。遇到未满且非空的页面时，仍按分页信息继续读取。总数变化、相邻页重复或分页无进展会明确失败。供应商是实时列表，数据变化可能使记录在不同页之间移动。

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | 字符串 | 是 | | Drip 个人 API 令牌。 |
| `resources` | 字符串列表 | 否 | 表中全部 11 项，按表中顺序 | 资源的有序非空子集。 |
| `endpoint` | 字符串 | 否 | `https://api.getdrip.com` | HTTPS 地址，不带路径、查询参数、片段或凭证。 |
| `trust_certificate` | 字符串 | 自定义地址必填 | | 内联 X.509 PEM 证书链。标准地址使用 JVM 信任库。 |
| `page_size` | 整数 | 否 | `100` | 支持 `per_page` 的接口请求条数，范围 1 至 1000。广播最多 100。 |
| `max_requests` | 整数 | 否 | `10000` | 一次扫描的逻辑响应上限，包含账户发现，范围 1 至 100000。HTTP 重试不额外占逻辑响应。 |
| `max_attempts` | 整数 | 否 | `4` | 单次读取的尝试次数，包含初次请求，范围 1 至 6。 |
| `min_request_interval_ms` | 整数 | 否 | `1000` | 同一个读取任务内两次尝试的最小间隔，范围 0 至 240000 毫秒。 |
| `request_timeout_ms` | 整数 | 否 | `30000` | 一次读取的处理时限，包括等待、重试、解码，范围 100 至 600000 毫秒，并须大于请求间隔。 |
| `max_response_bytes` | 整数 | 否 | `16777216` | 单个响应解码后的字节数上限，范围 1024 至 33554432。 |

连接器验证 TLS 主机名，凭证仅发送到配置的地址。有效的 `Retry-After` 支持秒数或 HTTP 日期，并受当前读取时限约束。HTTP 429 未提供重试时间时，供应商建议等待一小时。由于超过读取时限，作业会明确失败。账户发现最多支持 10,000 个账户，其他无分页响应最多 50,000 条。 [Drip 限流](https://developer.drip.com/#rate-limiting)

## 输出与恢复

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `resource` | 字符串 | 资源名称。 |
| `account_id` | 字符串 | 原生账户 ID。认证用户资源为空。 |
| `record_id` | 字符串 | 原生账户或实体 ID、用户邮箱，或者自定义字段、事件动作或标签的原生名称。 |
| `payload` | 字符串 | 完整的供应商对象，或 JSON 编码的字符串项。 |

检查点保存已发现的账户 ID、下一次请求的位置及部分输出的响应指纹和行数。恢复账户级资源时沿用已保存的账户列表。部分输出后恢复，先验证完整响应，再续发剩余数据。终态恢复不会发出 HTTP 请求。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Drip {
    token = ${DRIP_TOKEN}
    resources = ["accounts", "subscribers", "tags", "events"]
    plugin_output = "drip_records"
  }
}
sink {
  Console {
    plugin_input = "drip_records"
  }
}
```

<ChangeLog />
