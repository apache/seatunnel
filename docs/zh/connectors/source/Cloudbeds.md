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

import ChangeLog from '../changelog/connector-http-cloudbeds.md';

# Cloudbeds

Cloudbeds Source 以有界批模式读取酒店数据，Source 并行度设为 1。此 Source 通过 `https://api.cloudbeds.com` 访问所选 API。常规酒店数据使用 Cloudbeds API v1.2 Bearer 凭据，已入账交易使用单独的 OAuth Bearer 令牌，需有 `read:payment` 权限。

## 资源

| 资源 | 操作 | 原生输出 |
| --- | --- | --- |
| `guests` | `GET /api/v1.2/getGuestList` | 以住客 ID 为键的字典中，每项输出一个住客对象。 |
| `hotels` | `GET /api/v1.2/getHotels` | 每个结果输出一个酒店物业对象。 |
| `rooms` | `GET /api/v1.2/getRoomBlocks` | 每页输出一个物业的客房封锁对象，包含嵌套的封锁和客房信息。 |
| `reservations` | `GET /api/v1.2/getReservations` | 每个预订保留原始状态、住客、客房和时间字段。 |
| `packages` | `GET /api/v1.2/getItems` | 每项酒店库存商品，含返回的价格、税费等字段。 |
| `transactions` | `POST /accounting/v1.0/transactions` | 每条已入账事件，使用原生交易 ID。此 POST 是只读搜索。 |

供应商公告 `getTransactions` 于 2026 年 12 月 1 日停止返回数据。此 Source 使用 Accounting Service 的已入账交易接口，保留分配、调整和冲销所产生的每条事件及原始金额、币种、小数位数和物业当地时间。待入账交易由供应商单独的 API 提供。

配置 `property_ids` 后，Source 逐一读取各个物业，通过 `X-Property-ID` 和对应 v1.2 查询参数传递物业 ID。不配置时，v1.2 凭据决定默认物业或授权关联范围。Accounting 必须显式指定物业。

## 配置

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `resources` | list of strings | 是 | | 上表中一个或多个不重复的资源名。 |
| `access_key` | string | v1.2 资源必填 | | 用于常规酒店接口的 Bearer API 凭据。 |
| `token` | string | `transactions` 必填 | | 具备 `read:payment` 权限的 OAuth Bearer 令牌。请使用扫描期间持续有效的令牌。 |
| `property_ids` | list of strings | `transactions` 必填 | | 最多 100 个不同的正数物业 ID。 |
| `guest_use_cursor` | boolean | 否 | `false` | 在供应商为物业启用该功能时使用原生住客分页令牌。 |
| `room_block_start_date` | string | `rooms` 必填 | | `yyyy-MM-dd` 格式的首个物业当地日期，包含该日。 |
| `room_block_end_date` | string | `rooms` 必填 | | 包含末日，最多选择 35 个日历日期。 |
| `transaction_start` | string | `transactions` 必填 | | 含时区偏移的 RFC 3339 起始时间，包含该边界。 |
| `transaction_end` | string | `transactions` 必填 | | 含时区偏移的 RFC 3339 结束时间，排除该边界。 |
| `page_size` | integer | 否 | `20` | v1.2 分页资源每页请求行数，范围 1–100。 |
| `transaction_limit` | integer | 否 | `100` | 每页已入账交易请求数，范围 1–1100。 |
| `max_requests` | integer | 否 | `10000` | 一次扫描提交的响应数上限，范围 1–20000。 |
| `max_attempts` | integer | 否 | `4` | 每页请求尝试次数，含首次请求，范围 1–6。 |
| `min_request_interval_ms` | integer | 否 | `100` | 本 Worker 上一次请求完成到下次开始的最短间隔，范围 0–240000。 |
| `request_timeout_ms` | integer | 否 | `30000` | 含间隔、重试、传输和解码的总时限，范围 100–300000，需大于请求间隔。 |
| `max_response_bytes` | integer | 否 | `8388608` | 解码后的响应字节上限，范围 1024–33554432。 |
| `trust_certificate` | string | 否 | | 固定主机的 Worker 本地 X.509 PEM 信任文件，仍校验主机名。 |

页码分页按供应商的单页数量与总数读取。若总数在扫描期间变化，则失败。游标分页遵循供应商返回的继续令牌，短页也继续。已入账交易按固定 UTC 窗口查询，按交易时间及 ID 排序并核验返回时间。Cloudbeds v1.2 文档给出每秒 10 次请求的限额。配置间隔只约束当前 Worker，其他应用可能共享配额。

## 输出和恢复

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `resource` | string | 所选资源名。 |
| `record_id` | string | 服务端标识或住客字典中的键。客房封锁记录使用物业 ID。 |
| `property_id` | nullable string | 配置或响应中的物业 ID。若旧接口两者都没有，则为 null。 |
| `page` | integer | 资源和物业内的响应序号，从 1 开始。 |
| `payload` | string | 完整原生 JSON，保留嵌套对象、精确数值、null 及原始当地时间字段。 |

检查点保留已提交的资源、物业、页号和游标。恢复部分输出的响应时，先校验指纹再继续。供应商数据可能在分页期间变化，读取结果可能反映扫描期间发生的活动。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Cloudbeds {
    resources = ["reservations", "transactions"]
    property_ids = ["200934"]
    access_key = ${CLOUDBEDS_ACCESS_KEY}
    token = ${CLOUDBEDS_ACCOUNTING_TOKEN}
    transaction_start = "2026-11-01T00:00:00Z"
    transaction_end = "2026-11-02T00:00:00Z"
    plugin_output = "hotel_records"
  }
}
sink {
  Console {
    plugin_input = "hotel_records"
  }
}
```

[Cloudbeds API 规范](https://developers.cloudbeds.com/v1.2/reference/tech-specs)、[已入账交易搜索](https://developers.cloudbeds.com/reference/listtransactions-1)、[旧交易接口停用公告](https://developers.cloudbeds.com/v1.2/changelog/october-2026-important-action-required-gettransactions-endpoint-will-become-inactive-on-december-1st-2026)。

## 变更日志

<ChangeLog />
