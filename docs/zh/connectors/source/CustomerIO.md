<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

import ChangeLog from '../changelog/connector-http-customerio.md';

# CustomerIO Source

使用有界 SeaTunnel 作业读取 Customer.io 工作区资源。每个源选择一个 `resource`，并提供具备该资源读取权限的 App API Bearer 密钥。

## 配置项

| 参数 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| resource | 是 | | 下表中的资源名称。 |
| token | 是 | | Customer.io App API Bearer 密钥。 |
| region | 否 | US | `US` 使用 `api.customer.io`，`EU` 使用 `api-eu.customer.io`。 |
| start_date | 否 | 1970-01-01T00:00:00Z | 有时间字段资源的起始秒，包含边界。 |
| end_date | 否 | 作业启动时间 | 包含结束秒。设置到整秒的 ISO-8601 时间，有效值不会超过作业启动时间。 |
| previous_watermark | 否 | 0 | 上次作业的秒级水位。本次起始时间取 `start_date` 与“水位减去回看时长”的较大者。 |
| messages_lookback_days | 否 | 30 | 消息指标回看天数，范围 1 至 180。 |
| activities_lookback_days | 否 | 7 | 迟到活动回看天数，范围 1 至 30。 |
| esp_suppression_domains | 否 | [] | 最多 64 个不同的小写发信域。空列表使用 API 无域过滤的查询。 |
| page_size | 否 | 由资源决定 | 接口支持 `limit` 时的每页最大行数。其他资源省略此项。 |
| max_pages | 否 | 10000 | 分页、父清单、分组和时间窗合计的不同读取请求上限，范围 1 至 1,000,000。 |
| connect_timeout_ms | 否 | 10000 | TCP 连接超时，范围 1 至 120,000 毫秒。 |
| read_timeout_ms | 否 | 30000 | Socket 读取超时，范围 1 至 120,000 毫秒。 |
| request_deadline_ms | 否 | 120000 | 包含重试的单请求总时限，范围 1 至 600,000 毫秒。 |
| max_attempts | 否 | 4 | App API 请求次数，含首次请求，范围 1 至 10。 |
| max_response_bytes | 否 | 8388608 | 传输和解压后的响应分别限长，范围 1,024 至 33,554,432 字节。 |
| tls_trust_certificate | 否 | JVM 信任库 | Worker 上 PEM 或 DER 信任锚的绝对路径。两种信任方式均校验主机名。 |

| 资源 | 时间字段 | 分页或父资源 |
| --- | --- | --- |
| campaigns | updated | 全量清单 |
| campaigns_actions | updated | 遍历 campaign，每页最多 10 条 action |
| newsletters | updated | 游标分页，每页默认和最大 100 条 |
| broadcasts | updated | 全量清单 |
| broadcast_actions | updated | 遍历 broadcast，接口提供游标时继续分页 |
| newsletter_variants | | 分页遍历 newsletter，然后读取每项的内容清单 |
| transactional_messages | updated_at | 全量清单 |
| sender_identities | | 游标分页，含隐藏发信人，每页默认和最大 100 条 |
| segments | updated_at | 全量清单 |
| segment_usage | | 遍历 segment，每项对应一个使用情况对象 |
| subscription_topics | | 全量清单 |
| object_types | | 全量清单 |
| workspaces | | 全量清单 |
| reporting_webhooks | | 全量清单 |
| snippets | updated_at | 全量清单 |
| collections | | 全量清单 |
| messages | created | 按相邻的 30 天窗口查询，每页默认和最大 1,000 条 |
| activities | timestamp | 游标分页，每页默认和最大 100 条 |
| people | | 每页查询最多 1,000 个标识，再按每组最多 100 个查询属性 |
| segment_memberships | | 遍历 segment 并按游标查询成员，每页默认和最大 30,000 条 |
| esp_suppressions | | 遍历四种抑制类型与配置的发信域，偏移量分页，每页默认和最大 1,000 条 |

其他带时间字段的资源使用一小时回看。只有提供了时间值的记录才会按边界过滤。调度下次作业时传入新的 `previous_watermark`。消息和活动的可查询历史受供应商保留期限限制。消息指标可能稍后更新，重复覆盖回看范围时会再次输出部分记录。父清单始终完整遍历，父对象的时间早于子查询范围也会继续查询。

## 输出与恢复

输出四列。`entity_id` 为接口提供的标识。`parent_id` 为直接父对象标识，或抑制类型与可选发信域。`timestamp` 为时间字段对应的 Unix 秒。`data` 保留 JSON 记录，移除报告 Webhook 端点 URL 的用户信息、查询参数及片段。其余嵌套字段和空值保持原始 JSON 类型。相同的活动、消息或成员数据仍按原始条数输出。

每个资源由单 reader 顺序读取。Checkpoint 固定截止时间并保存原始位置、游标以及正在处理的父清单页和数据页摘要。恢复部分发布的页面时重新读取，对照摘要后输出剩余记录。位置变化、游标过期或超过查询预算都会使作业失败。遍历时供应商仍可能更新其他页，读取范围不会冻结整个工作区快照。

恢复时必须使用原来的 App API 密钥。Checkpoint 保存密钥和读取配置的联合摘要。更换密钥后，即使在同一工作区内轮换密钥，恢复也会在首次请求前失败。轮换密钥后，或从未绑定密钥的早期草稿版本升级时，请启动新作业。根据该工作区的进度选择安全的起始时间或水位，并处理可能重复读取的记录。

```hocon
source {
  CustomerIO {
    token = "${customer_app_key}"
    region = "US"
    resource = "messages"
    start_date = "2024-11-01T00:00:00Z"
    end_date = "2024-11-30T23:59:59Z"
    page_size = 500
  }
}
```

[Customer.io App API](https://docs.customer.io/integrations/api/app/)

## 变更日志

<ChangeLog />
