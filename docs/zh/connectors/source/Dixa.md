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

import ChangeLog from '../changelog/connector-http-dixa.md';

# Dixa

在 SeaTunnel Zeta 批作业中使用 `Dixa` 从固定的 Dixa Exports API 读取会话导出数据。通过 SeaTunnel 插件安装脚本安装 `connector-http-dixa`。通过部署环境的密钥机制提供有导出权限的 API 令牌。

## 输出

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `id` | BIGINT | 原生会话 ID。 |
| `updated_at` | BIGINT | 以 Unix 毫秒表示的原生更新时间。 |
| `record` | STRING | 以 JSON 编码的完整原生会话对象。 |

JSON 保留嵌套数据、未建模字段、空值和数值精度。Dixa 将 `updated_at` 定义为可选字段。如果返回记录没有精确的更新时间毫秒值，连接器无法确定所属窗口，会明确报告该窗口失败。

## Source 选项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | String | 是 | — | 有导出权限的 Dixa API 令牌。 |
| `start_date` | String | 是 | — | 包含的起点。支持 UTC 日期或精确到毫秒的 ISO 时间。 |
| `end_date` | String | 否 | 当前 UTC 午夜 | 排除的终点。支持 UTC 日期或 ISO 时间。默认值为扫描开始时固定的 UTC 午夜。 |
| `batch_size` | Integer | 否 | 31 | 单次请求窗口的标称天数，范围 1 至 31。 |
| `max_response_bytes` | Integer | 否 | 16777216 | 传输和解压后分别执行的响应限制，范围 1024 至 67108864 字节。 |
| `max_records_per_window` | Integer | 否 | 100000 | 单个响应中原生数组记录数上限，范围 1 至 1000000。 |
| `max_windows` | Integer | 否 | 10000 | 单次扫描最多处理的成功或超限窗口请求数，范围 1 至 1000000。 |
| `min_request_interval_ms` | Integer | 否 | 6000 | 本作业内相邻请求开始时间的最小间隔，范围 0 至 60000 毫秒。 |
| `connect_timeout_ms` | Integer | 否 | 10000 | TCP 连接超时，范围 100 至 300000 毫秒。 |
| `request_timeout_ms` | Integer | 否 | 30000 | 单次请求时限，范围 100 至 300000 毫秒。 |
| `operation_timeout_ms` | Integer | 否 | 120000 | 单窗口读取时限，包含请求间隔和重试，最小为 `request_timeout_ms`，最大为 600000 毫秒。 |
| `max_retries` | Integer | 否 | 3 | 可重试读取失败后的额外尝试数，范围 0 至 8。 |
| `max_retry_delay_ms` | Integer | 否 | 60000 | 可接受的最大重试延迟，范围 250 至 600000 毫秒。 |
| `tls_trust_certificate` | String | 否 | — | 可选的源端专用 PEM 或 Base64 DER X.509 信任锚。连接器仍校验证书主机名。 |

## 时间窗口和检查点

读取范围包含起点并排除终点。纯日期按 UTC 午夜解释，ISO 时间必须带时区偏移。起止相同会得到空扫描。每次请求的 `updated_after` 向前扩展一毫秒，读取器根据原生 `updated_at` 为每条记录确定唯一逻辑窗口，请求的实际跨度最多为 Dixa 规定的 31 天。

读取器验证完整的有界响应后才输出数据。收到 HTTP 413 或响应超限时，可以缩小未开始输出的窗口并保留待访问的右半区间。如果单毫秒窗口仍超限，连接器明确失败。默认每六秒开始一个请求，对应 Dixa 公布的每个令牌每分钟十次会话导出请求。节奏设置只作用于本作业，有效 `Retry-After` 仍受重试预算约束。

检查点保存初始终点、待处理窗口和准确行位置。恢复页内检查点时会重读当前窗口，并核对包含被过滤边界记录在内的完整指纹。终态恢复无需发请求。恢复时应使用相同令牌、配置日期范围和批次大小。轮换令牌后需启动新扫描，每个独立作业都需提供后续读取范围。Dixa 数据可能在请求之间变化，后续窗口可能再次出现已更新的会话。

## 示例

```hocon
env { job.mode = "BATCH" }

source = [
  Dixa {
    token = ${DIXA_TOKEN}
    start_date = "2026-01-01"
    end_date = "2026-02-01"
    batch_size = 7
    result_table_name = "dixa_conversations"
  }
]

sink = [ Console { source_table_name = "dixa_conversations" } ]
```

[Dixa 导出 API 指南](https://docs.dixa.io/docs/exports-api-guide) · [会话导出接口](https://docs.dixa.io/openapi/exports-api/get-v1-conversation-export)

<ChangeLog />
