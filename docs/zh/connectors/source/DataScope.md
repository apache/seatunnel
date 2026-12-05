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

import ChangeLog from '../changelog/connector-http-datascope.md';

# DataScope

DataScope Source 以有界任务读取地点、表单答案、列表元素和通知，Source 并行度为 1。API 密钥通过 HTTPS 的 `Authorization` 请求头发送。读取表单答案时，密钥对应的 DataScope 用户需要导出权限。 [DataScope API 参考](https://dscope.github.io/docs/)

## 资源

| 资源 | 相对于 `/api/external` 的原生请求 | 读取行为 |
| --- | --- | --- |
| `locations` | `GET /locations` | 读取可见地点的原生数组。 |
| `answers` | `GET /v2/answers` | 按创建时间分窗口并使用偏移量分页，保留 v2 响应中的动态表单问题。 |
| `lists` | `GET /metadata_objects` | 读取原生列表元素数组，可用 `metadata_type` 指定列表。 |
| `notifications` | `GET /notifications` | 每个创建时间窗口读取一个原生数组，通知 URL 作为字段保留。 |

答案使用 `limit` 和 `offset` 分页，以日期筛选前的实际条数推进偏移量，空页结束该窗口。地点、列表元素和通知按供应商文档读取数组。遇到无效记录、响应内重复 ID 或相邻答案页的 ID 重叠，任务会明确失败。 [答案](https://dscope.github.io/docs/#get-all-answers) · [地点](https://dscope.github.io/docs/#get-all-locations) · [列表](https://dscope.github.io/docs/#get-all-list-elements) · [通知](https://dscope.github.io/docs/#list-last-notifications)

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | string | 是 | | DataScope API 密钥。 |
| `resources` | list of strings | 否 | `["locations", "answers", "lists", "notifications"]` | 要读取的资源及顺序，至少选择一种。 |
| `start_date` | string | 条件必填 | | 含边界的起点，读取答案或通知时必填。支持账户日期 `YYYY-MM-DD`、带偏移量的 ISO 8601 时间戳及本地时间 `dd/MM/yyyy HH:mm`。 |
| `end_date` | string | 否 | 扫描启动时间 | 不含边界的账户日期 `YYYY-MM-DD`。默认使用枚举启动时刻，恢复时沿用该时刻。用于答案和通知。 |
| `account_timezone` | string | 否 | `UTC` | 账户时区，使用 IANA 时区或固定偏移量。应与 DataScope 日期筛选使用的账户时区一致。 |
| `window_days` | integer | 否 | `7` | 每个答案或通知窗口包含的账户日历天数，范围 1–30。 |
| `metadata_type` | string | 否 | | `lists` 使用的原生列表代码。省略时使用 API 本身的列表范围。 |
| `page_size` | integer | 否 | `200` | 答案每页请求大小，范围 1–200。 |
| `max_requests` | integer | 否 | `10000` | 一次扫描的逻辑响应预算，范围 1–100000。 |
| `max_attempts` | integer | 否 | `4` | 单次读取的尝试次数上限，包含首次，范围 1–6。 |
| `min_request_interval_ms` | integer | 否 | `1000` | 每次 HTTP 尝试结束后，Worker 本地的最短等待时间，范围 0–240000 毫秒。 |
| `request_timeout_ms` | integer | 否 | `30000` | 包含等待、重试和解码的单次读取时限，范围 100–300000 毫秒，且须大于 `min_request_interval_ms`。 |
| `max_response_bytes` | integer | 否 | `8388608` | 单个解码后响应的字节上限，范围 1024–33554432。 |
| `endpoint` | string | 否 | `https://www.mydatascope.com` | HTTPS 源地址，无路径、用户信息或查询参数。 |
| `trust_certificate` | string | 条件必填 | | 使用自定义端点时必填，值为 Worker 本地的 X.509 PEM 文件路径。默认端点使用 JVM 信任库。 |

## 日期窗口与恢复

答案和通知以 `created_at` 为筛选依据。相邻请求的日期范围可以重叠，输出按精确的左闭右开区间裁剪。发给答案 API 的日期使用 ISO 格式，通知 API 使用 `dd/MM/yyyy`。带偏移量的供应商时间戳在输出中保留原始文本。夏令时切换造成的歧义时间或不存在的本地时间会导致读取失败。 [答案日期参数](https://help.mydatascope.com/es/articles/3833022-puedo-conectar-datascope-a-powerbi) · [通知日期参数](https://dscope.github.io/docs/#list-last-notifications)

检查点保存已固定的扫描结束时刻、资源、窗口、页偏移和已输出行数。从部分输出的响应恢复时，先校验重读响应的指纹，再输出剩余记录。供应商偏移量读取实时数据，并发变更可能改变分页边界。执行定期导出时，后续任务可显式传入新的起点日期或时间戳。

对于可重试的 GET 失败，连接器在原始时限内尝试恢复。若返回 `Retry-After`，会遵守等待时间。若 429 未提供该响应头，仍会退避。DataScope 以来源 IP 计算请求数量，同一出口的并行任务可能共享限流额度。 [DataScope 限流](https://dscope.github.io/docs/#rate-limiting)

## 输出

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `resource` | string | 已选资源之一。 |
| `record_id` | string | 原生 ID。整数 ID 以十进制字符串保留精度。 |
| `created_at` | nullable string | 供应商提供的原始时间戳文本。 |
| `payload` | string | 完整 JSON 记录，保留原生字段与数值精度。 |

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DataScope {
    token = ${DATASCOPE_TOKEN}
    resources = ["locations", "answers", "lists", "notifications"]
    start_date = "2026-10-01"
    end_date = "2026-11-01"
    account_timezone = "America/Santiago"
    plugin_output = "datascope_records"
  }
}
sink {
  Console {
    plugin_input = "datascope_records"
  }
}
```

## 变更日志

<ChangeLog />
