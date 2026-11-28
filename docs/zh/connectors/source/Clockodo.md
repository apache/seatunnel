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

import ChangeLog from "../changelog/connector-http-clockodo.md";

# Clockodo

Clockodo Source 以有界批模式读取项目、客户、服务、计时条目和人员记录。连接器只向 `my.clockodo.com` 的 HTTPS API 发送请求。使用 Clockodo 登录邮箱和 API 密钥，并提供应用名和技术联系人，用于构造 `X-Clockodo-External-Application` 请求头。返回的数据取决于密钥的访问权限。

## 参数

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| token | String | 是 | - | Clockodo API 密钥。 |
| access_key | String | 是 | - | Clockodo 登录邮箱。 |
| application_name | String | 是 | - | 应用标识，最多 128 个可打印 ASCII 字符，不含分号。 |
| application_contact | String | 是 | - | 随应用标识请求头发送的技术联系邮箱。 |
| resources | 字符串列表 | 否 | [] | 选择下列资源。空列表读取当前 API 文档中的 16 个资源。 |
| start_date | String | 否 | 当前 UTC 日期减 7 天 | UTC 起始日期 `YYYY-MM-DD` 或精确到秒的 UTC 时间 `YYYY-MM-DDTHH:mm:ssZ`。指定时间时，条目读取使用该时间，工时读取使用它所属的 UTC 日期。 |
| end_date | String | 否 | 当前 UTC 日期 | 条目和工时读取包含的最后一天，格式 `YYYY-MM-DD`。不得早于起始日期或晚于当前日期。 |
| years | 整数列表 | 否 | [] | 非工作日和用户报告的年份，按升序读取。空列表使用当前 UTC 年份。非工作日支持 2000 至 2037 年，用户报告从 1910 年起，截止年取下一年与当前 API 规范上限 2027 年中的较小值。 |
| page_size | Integer | 否 | 1000 | 取值 1 至 5000。条目、用户和团队的接口上限为 1000。 |
| max_pages_per_collection | Integer | 否 | 10000 | 单个分页集合可读取的最大页数，取值 1 至 100000。 |
| max_pages_per_scan | Integer | 否 | 100000 | 一次扫描允许确认的最大响应数量，含全部集合、年份和用户分片，取值 1 至 1000000。 |
| max_unpaginated_items | Integer | 否 | 10000 | 单个不分页响应允许的最大记录数，取值 1 至 100000。 |
| connect_timeout_ms | Integer | 否 | 10000 | TCP 连接超时，取值 100 至 300000 毫秒。 |
| request_timeout_ms | Integer | 否 | 30000 | 单次 HTTPS 尝试的时间上限，取值 100 至 300000 毫秒。 |
| operation_timeout_ms | Integer | 否 | 120000 | 单次读取包含重试与等待的总时间上限，至少为 `request_timeout_ms`，至多为 600000。 |
| request_interval_ms | Integer | 否 | 0 | 请求尝试之间的最短间隔，取值 0 至 60000 毫秒。 |
| max_retries | Integer | 否 | 3 | 可重试读取的额外尝试次数，取值 0 至 8。 |
| max_retry_delay_ms | Integer | 否 | 60000 | 接受的最大重试等待时间，含重试退避和 `Retry-After`，取值 250 至 600000 毫秒。 |
| max_response_bytes | Integer | 否 | 8388608 | 响应解压前后的最大字节数，取值 256 至 16777216。 |
| tls_trust_certificate | String | 否 | - | 可选 PEM 或 base64 DER 格式的 X.509 信任锚，仅本连接器使用，并继续验证 HTTPS 主机名。 |

## 资源

| 资源 | 相对于 `/api` 的 GET 路径 | 范围 |
| --- | --- | --- |
| projects | `/v4/projects` | 分页 |
| absences | `/v4/absences` | 可见集合 |
| customers | `/v3/customers` | 分页 |
| entries | `/v2/entries` | 按原生 UTC 时间段分页 |
| holidays_carry | `/v3/holidaysCarry` | 可见集合 |
| holidays_quota | `/v2/holidaysQuota` | 可见集合 |
| lumpsum_services | `/v4/lumpSumServices` | 分页 |
| non_business_days | `/v2/nonbusinessDays` | 按年份 |
| overtime_carry | `/v3/overtimeCarry` | 可见集合 |
| services | `/v4/services` | 分页 |
| surcharges | `/v2/surchargeModels` | 仅显式启用的历史接口 |
| target_hours | `/targethours` | 可见集合 |
| teams | `/v3/teams` | 分页 |
| user_reports | `/userreports` | 按年份，原生年度汇总 |
| users | `/v3/users` | 分页 |
| customers_projects | `/v2/users/{id}/access/customers-projects` | 每个可见用户一个权限对象 |
| work_times | `/v2/workTimes` | 每个可见用户，按最多 31 天的 UTC 日期分片读取，包含两端日期 |

当前 [Clockodo API 规范](https://docs.clockodo.com/openapi.yaml) 未列出 `surcharges` 使用的历史加班费模型接口。请在账户支持该接口时显式启用。接口不可用时任务会报告 HTTP 状态并失败。

条目读取向接口传入 `time_since` 和 `time_until`。历史截止日使用下一天的 UTC 零点，当前日期使用任务开始时间向下取整到秒。接口返回的 `time_last_change` 原样保留在 JSON 中。此资源按接口指定的时间段进行批量读取，新任务使用该任务自己的日期重新扫描。

两个用户级资源都依赖可见用户列表，即使输出没有选择 `users`。工时分片请求发送 `users_id`、`date_since`、`date_until`。文档未定义该接口的页码参数，单个分片的响应如声明仍有续页，连接器会报告该情况并使任务失败。

## 输出与恢复

结果为含五个 STRING 字段的表。 `resource` 为所选资源名，`id` 为原生数字 ID 的十进制字符串，`user_id` 为适用的用户 ID，`year` 为适用的请求年份或原生年份，`record` 为保留原有字段的 JSON。用户报告、权限对象和逐日工时的 `id` 为空。JSON 保留原始单位、数字精度、嵌套字段和空值。

批任务使用一个活动 Reader。检查点保留冻结的日期和当前资源、年份、页码、用户、行号。恢复时先校验原页与所属用户页，再从保存的行继续。重读内容变化时任务会显式失败。接口读取的是实时数据，跨请求可能观测到数据变动。

## 示例

```hocon
env {
  job.mode = "BATCH"
}
source {
  Clockodo {
    token = ${CLOCKODO_API_KEY}
    access_key = ${CLOCKODO_EMAIL}
    application_name = "SeaTunnel"
    application_contact = "support@example.com"
    resources = ["projects", "entries", "work_times"]
    start_date = "2026-01-01"
    end_date = "2026-01-31"
    result_table_name = "clockodo"
  }
}
sink {
  Console {
    source_table_name = "clockodo"
  }
}
```

<ChangeLog />
