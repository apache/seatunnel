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

import ChangeLog from '../changelog/connector-http-cursor.md';

# Cursor

`Cursor` Source 通过 `https://api.cursor.com` 的 Team Admin API，以并行度 1 运行有界批任务。使用具有 `admin:*` 权限的 Team Admin 密钥，作为 Basic 认证用户名，密码为空。[Cursor Admin API](https://cursor.com/docs/account/teams/admin-api.md)

| 资源 | 输出 |
| --- | --- |
| `members` | 团队成员信息，保留 API 返回的移除标志。 |
| `daily_usage` | 请求期间拥有成员身份的所有用户的每日记录，包括不活跃用户。 |
| `spend` | 当前订阅周期每位成员的消费。 |
| `usage_events` | 所有返回的使用事件，包括时间戳相同的事件。 |

## 参数

| 参数 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `token` | string | - | 必填。Team Admin API 密钥。 |
| `resource` | string | - | 必填。从上表选择一种资源。 |
| `start_date` | string | - | 两个按日期读取的资源必填。格式为 YYYY-MM-DD，按 UTC 计算。 |
| `end_date` | string | - | 可选，格式为 YYYY-MM-DD，包含这一天。实际截止时间不晚于作业初始化时间。 |
| `previous_watermark_ms` | long | - | 可选，同一带日期报表上次运行保存的毫秒水位。 |
| `page_size` | int | 100 | 请求每页包含的用户或事件数量，范围 1 至 1000。 |
| `max_pages` | int | 10000 | 整个读取过程允许接纳的页数，包括空页。范围 1 至 100000。 |
| `connect_timeout_ms` | int | 10000 | TCP 连接超时，范围 1 至 120000 毫秒。 |
| `read_timeout_ms` | int | 30000 | Socket 读取超时，范围 1 至 300000 毫秒。 |
| `request_deadline_ms` | int | 120000 | 单次请求及重试总预算，范围 1 至 300000 毫秒。 |
| `max_attempts` | int | 4 | 读取尝试总次数，包括首次。范围 1 至 10。 |
| `max_response_bytes` | int | 8388608 | 压缩及解压后响应的独立字节上限，范围 1024 至 33554432。 |
| `tls_trust_certificate` | string | - | Worker 上 PEM 或 DER 信任证书的绝对路径。默认使用 JVM 信任库。 |

## 输出与恢复

`entity_id` 对 members 和 spend 为原始编码用户 ID，对 daily_usage 为数值 ID 的精确十进制字符串，对 usage_events 为 null。各接口的身份值保留原始形式。`user_email` 为 API 提供的邮箱。`timestamp_ms` 为事件或每日记录的 Unix 毫秒时间。`subscription_cycle_start_ms` 仅对 spend 填充。`data` 保存完整 JSON 记录，包括具有小数精度的消费分值。

每日用量和使用事件按最多 30 天的连续 UTC 时间段读取，两端包含，单位毫秒。作业开始时冻结上界。消费始终读取当前账期。成员和消费忽略日期选项。每日用量以用户为单位分页，同一用户在一页内可能有多条日记录。用量接口数据按小时聚合。

开始新的增量作业时，可传入调用方保存的水位。每日用量从水位所属 UTC 日期回看两天，使用事件回看 24 小时。窗口不早于 `start_date`。回看可能重复读取记录。SeaTunnel 检查点保存单次作业的进度，跨独立作业的水位由调用方保存。

恢复时校验活动页的顺序及续页状态，再跳过已发布行。消费恢复后仍校验之前记录的账期，账期变化会使任务明确失败。已完成的分片恢复时不发送请求。两次请求之间的服务端数据可能变化。

只读请求使用固定端点并限制重试次数。遇到限流时遵守 Retry-After。[Cursor API 限流](https://cursor.com/docs/api.md#rate-limits)

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Cursor {
    token = ${CURSOR_ADMIN_KEY}
    resource = "usage_events"
    start_date = "2026-01-01"
    end_date = "2026-01-31"
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
