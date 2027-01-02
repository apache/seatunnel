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

import ChangeLog from '../changelog/connector-http-dust.md';

# Dust

## 描述

使用 [Dust 分析导出 API](https://docs.dust.tt/api-reference/analytics/export-workspace-analytics) 批量读取工作区分析数据。请为待读取工作区创建具有管理员权限的 API 密钥，并将作业并行度设为 1。

## 资源与输出

每个数据源实例选择一种资源。每行有三个 STRING 字段。`entity_id` 为下表中的上游标识，`event_date` 为对应 UTC 日期或 SQL null，`data` 为完整 JSON 对象。连接器保留可选字段、显式 JSON null、重复行和数值精度。

| 资源 | `entity_id` | `event_date` | 请求区间 |
| --- | --- | --- | --- |
| `usage_metrics` | `date` | `date` | 每日一次导出 |
| `active_users` | `date` | `date` | 每日一次导出 |
| `source` | `source` | `date` | 每日一次导出 |
| `tool_usage` | `toolName` | `date` | 每日一次导出 |
| `skill_usage` | `skillName` | `date` | 每日一次导出 |
| `users` | `userId` | 请求日期 | 每日一次导出 |
| `messages` | `messageId` | `createdAt` 对应的 UTC 日期 | 每日一次导出 |
| `agents` | `agentId` | SQL null | 整个区间一次导出 |

`source`、`tool_usage`、`skill_usage` 和 `users` 的每日记录可通过 `entity_id` 与 `event_date` 共同标识。连接器为用户对象补充 `snapshot_date`，上游已提供该字段时校验其与请求日期一致。`messages` 的纯日期及无时区偏移时间按 UTC 解释，带偏移的时间换算为 UTC 日期后写入 `event_date`，原始时间保留在 `data`。分析数据可能含用户标识和邮箱地址，目标端需遵守工作区的访问与保留规则。

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `workspace_id` | string | 是 | | 工作区标识。允许 1–128 位 ASCII 字母、数字、下划线或连字符。 |
| `token` | string | 是 | | 具有工作区管理员权限的 Dust API 密钥，通过密钥配置注入。 |
| `resource` | string | 是 | | 上述八种资源之一。 |
| `region` | string | 否 | `us` | `us` 请求 `dust.tt`，`eu` 请求 `eu.dust.tt`。 |
| `start_date` | string | 是 | | UTC 起始日期，格式为 `YYYY-MM-DD`，包含当天。 |
| `end_date` | string | 否 | UTC 昨日 | UTC 截止日期，格式为 `YYYY-MM-DD`，包含当天。初始分片创建时固定实际截止日期，默认截止日早于起始日时零请求结束。 |
| `max_days` | int | 否 | `3660` | 单作业最大日历天数，包含首尾，范围 1–36600。 |
| `max_rows_per_export` | int | 否 | `50000` | 单次导出数组行数上限，范围 1–100000。 |
| `max_response_bytes` | int | 否 | `8388608` | 传输和解压后分别应用的字节上限，范围 1024–33554432。 |
| `max_attempts` | int | 否 | `4` | 单次导出的最大尝试次数，包含首次请求，范围 1–10。 |
| `connect_timeout_ms` | int | 否 | `10000` | TCP 连接超时，范围 1–120000 毫秒。 |
| `read_timeout_ms` | int | 否 | `30000` | Socket 读取超时，范围 1–300000 毫秒。 |
| `request_deadline_ms` | int | 否 | `120000` | 单次导出 HTTPS 请求及重试等待的总时限，范围 1–300000 毫秒。 |
| `tls_trust_certificate` | string | 否 | | 工作节点可读的 PEM 或 DER 信任证书绝对路径。默认使用 JVM 信任库，始终验证主机名。 |

连接器使用指定区域，通过 HTTPS 请求 JSON。Dust 文档规定每个工作区每分钟最多 60 次请求。单个读取器在收到响应后至少等待 1.05 秒才发出下一次尝试。独立作业共享工作区配额。可重试响应的 `Retry-After` 在单次导出时限允许时生效。响应超限或格式错误时，连接器在发出该次导出的任何行之前报错。每日资源按顺序读取区间内每一天。`agents` 聚合过大时，可在业务允许分段聚合的情况下缩短读取区间。

## 检查点恢复

检查点记录实际截止日、当前日期及在该导出中已发送的行偏移。某一天或一次 `agents` 聚合只发送了部分行时，恢复会重新请求相同区间，并验证有序内容摘要后才从保存的偏移继续。上游的内容或返回顺序发生变化时，恢复在继续发送该次导出的行之前报错。已完成的分片恢复时零请求。

Dust 分析数据可能在一天结束后刷新。作业读取每次请求时上游提供的数据，新作业需配置所需日期窗口。需要纳入延迟刷新的数据时，可重新导出近期日期。

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
  checkpoint.interval = 10000
}
source {
  Dust {
    workspace_id = "ws_example"
    token = "${DUST_ADMIN_TOKEN}"
    region = "us"
    resource = "usage_metrics"
    start_date = "2026-10-01"
    end_date = "2026-10-07"
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
