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

import ChangeLog from '../changelog/connector-http-closecom.md';

# Close.com

`CloseCom` Source 从 `https://api.close.com/api/v1/` 读取 CRM 记录和元数据。每个有界批作业选择一个资源，并行度为 1。API 密钥需具备所选资源的读取权限。Send As 采用服务端默认的授权者筛选，仅读取认证用户有权查看的关联。

## 资源

| resource 值 | 分页方式及默认 / 最大页大小 |
| --- | --- |
| `users`, `lead_custom_fields`, `contact_custom_fields`, `opportunity_custom_fields`, `activity_custom_fields` | 偏移分页，1,000 / 1,000 |
| `contacts` | 偏移分页，100 / 1,000 |
| `lead_statuses`, `opportunity_statuses`, `integration_links`, `pipelines`, `send_as`, `custom_activities`, `roles` | 不分页 |
| `email_templates` | 偏移分页，100 / 5,000 |
| `email_sequences` | 偏移分页，1,000 / 1,000 |
| `dialer` | 偏移分页，100 / 100 |
| `email_bulk_actions`, `sequence_subscription_bulk_actions`, `delete_bulk_actions`, `edit_bulk_actions` | 偏移分页，100 / 1,000 |
| `smart_views` | 潜客智能视图，偏移分页，100 / 600 |
| `leads` | 偏移分页，200 / 200，对 `date_updated` 本地过滤 |
| `opportunities` | 偏移分页，250 / 250，按 `date_updated` 过滤 |
| `events` | 游标分页，50 / 50，按 `date_updated` 过滤 |
| `created_activities`, `note_activities`, `email_thread_activities`, `email_activities`, `sms_activities`, `call_activities`, `meeting_activities`, `lead_status_change_activities`, `opportunity_status_change_activities`, `task_completed_activities` | 偏移分页，100 / 100，按 `date_created` 过滤 |
| `lead_tasks`, `incoming_email_tasks`, `email_followup_tasks`, `missed_call_tasks`, `answered_detached_call_tasks`, `voicemail_tasks`, `opportunity_due_tasks`, `incoming_sms_tasks` | 偏移分页，1,000 / 1,000，按 `date_created` 过滤 |
| `google_connected_accounts`, `custom_email_connected_accounts`, `zoom_connected_accounts` | 不分页，在本地按连接账户类型筛选 |

Event Log 最多保留 30 天，并可能合并近期更新。事件详情的可见性受权限和事件时长限制。联系人、潜客智能视图、邮件模板和批操作、序列的偏移上限分别为 15,000、600、10,000、100,000。潜客、商机和活动的常规上限为 250,000，部分组织的上限为 35,000。如果继续读取需要超过服务端可用的偏移上限，作业会明确失败。接口支持时间筛选时，可缩小单批次的时间范围。 [Close.com 分页](https://developer.close.com/api/overview/pagination)

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `api_key` | string | 是 | - | 用作 HTTP Basic 用户名的 Close.com API 密钥。 |
| `resource` | string | 是 | - | 上表中的单个资源。 |
| `start_date` | string | 否 | - | 初始 UTC 日期或带时区偏移的 ISO 8601 时间戳。设置后启用时间过滤。 |
| `end_date` | string | 否 | 首次读取时间 | 时间过滤批次的包含上界，格式与 `start_date` 相同。 |
| `incremental_start` | string | 否 | - | 上次读取保存的游标时间戳。需要配置 `start_date`。 |
| `lookback_seconds` | int | 否 | 1 | 从 `incremental_start` 向前重读的秒数，范围 0 至 86,400。 |
| `page_size` | int | 否 | 按资源 | 覆盖资源默认页大小，范围 1 至该资源的最大值。不分页资源忽略 1 至 5,000 内的合法值。 |
| `max_pages` | int | 否 | 10000 | 每个批次最多接受的页数，范围 1 至 100,000。超出限制会使作业失败。 |
| `connect_timeout_ms` | int | 否 | 10000 | TCP 连接超时（毫秒），范围 1 至 120,000。 |
| `read_timeout_ms` | int | 否 | 30000 | 套接字读取超时（毫秒），范围 1 至 300,000。 |
| `request_deadline_ms` | int | 否 | 60000 | 一次 GET 请求及其重试共享的总时限（毫秒），范围 1 至 300,000。 |
| `max_attempts` | int | 否 | 4 | 单次可重试 GET 的最大尝试次数，范围 1 至 10。 |
| `max_response_bytes` | int | 否 | 8388608 | 压缩和解压分别适用的响应体上限，范围 1,024 至 33,554,432 字节。 |
| `tls_trust_certificate` | string | 否 | JVM 信任库 | 引擎工作节点上 PEM 或 DER 信任证书的绝对路径。始终验证主机名。 |

## 输出结构

输出列为 `entity_id`、`cursor_timestamp`、`data`，类型均为字符串。支持时间筛选的资源把游标时间标准化为 UTC，其他资源的游标为 SQL null。`data` 保存接口返回的完整记录对象，保留 JSON null、精确数值和嵌套字段。下游访问控制应考虑 API 密钥有权读取的个人及 CRM 数据。

## 时间范围与恢复

省略所有日期参数时，读取当前可用集合。设置 `start_date` 后，下界取它与 `incremental_start` 减去 `lookback_seconds` 后的较晚值。读取器启动时冻结包含上界。潜客对未加筛选的偏移页做本地过滤，包含下界。商机、事件、活动和任务的下界为不包含。事件按游标翻页时，接口要求省略日期查询参数，连接器仍用冻结范围过滤每一页。可通过重叠的事件读取范围容纳延后可见和合并的事件。 [Close.com 事件列表](https://developer.close.com/api/resources/events/list)

检查点记录分页进度和部分已发布页的摘要。恢复时会重取该页，验证摘要后跳过已保存的原始行位置。已保存页面或读取范围变化时，恢复失败。数据持续变化时，偏移分页仍可能使后续记录跨页移动。后续批次使用显式的 `incremental_start`，因此重叠范围内的记录可能再次输出。

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  CloseCom {
    api_key = ${CLOSE_API_KEY}
    resource = "opportunities"
    start_date = "2026-01-01"
    end_date = "2026-01-31T23:59:59Z"
    page_size = 100
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
