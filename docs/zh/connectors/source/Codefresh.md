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

import ChangeLog from '../changelog/connector-http-codefresh.md';

# Codefresh

Codefresh Source 以有界批模式读取 13 种资源，Source 并行度为 1。
连接器通过 HTTPS GET 读取数据，将 `token` 中的 API 密钥原样放入 `Authorization` 请求头。
请为密钥配置所选资源及账号所需的读取权限。

## 资源

| 资源 | GET 路径 | 输出记录 |
| --- | --- | --- |
| `accounts` | `/api/accounts/{accountId}/users` | 指定账号下的用户，标识为 `_id`。 |
| `account_settings` | `/api/account-settings` | API 密钥所属账号的一条设置记录。 |
| `agents` | `/api/agents` | Agent 记录，使用 `id`，缺失时使用 `name`。 |
| `builds` | `/api/workflow` | `workflows.docs` 中的构建记录，标识为 `id`。 |
| `audit` | `/api/audit` | `data` 中的审计记录，保留整数或字符串标识。 |
| `analytics_metadata` | `/api/analytics/metadata` | `reports` 字典中的报表描述，标识为 `reportName`。 |
| `analytics_reports` | `/api/analytics/reports/{reportName}` | `data` 数组中的报表记录，或接口返回的单个多维数据对象。 |
| `execution_contexts` | `/api/execution-contexts` | 执行上下文，标识为 `_id`。 |
| `contexts` | `/api/contexts` | 上下文记录，标识为 `metadata.name`。保留服务端返回的脱敏或加密内容。 |
| `projects` | `/api/projects` | 项目记录，标识为 `id`。 |
| `pipelines` | `/api/pipelines` | `docs` 中的流水线，标识为 `metadata.name`。 |
| `step_types` | `/api/step-types` | `docs` 数组或字典中的步骤类型，标识为 `metadata.name`，原始对象保留版本。 |
| `helm_repos` | `/api/helm/repos` | Helm 仓库记录，使用接口提供的 `Name` 字段。 |

每条记录含五个 STRING 字段。`resource` 表示资源名称，`payload` 为完整的 JSON 记录，保留嵌套对象、数值及空值。对于设置、报表数据和未命名的 Helm 仓库，`record_id` 可以为空。`parent_id` 在账号用户资源中表示所属账号，在报表数据中表示报表名称。`record_time` 保留接口提供的原始时间字符串。

报表提供预聚合 OLAP 数据。连接器读取报表元数据以发现可用报表，并按 `report_names` 筛选。不同报表支持的粒度和日期区间不同，请选用所有选定报表都支持的参数。 [Codefresh 报表 API 指南](https://codefresh.io/docs/docs/kb/articles/retrieve-usage-data-api/)

## 配置项

| 名称 | 类型 | 默认值 | 描述 |
| --- | --- | --- | --- |
| `token` | String | 必填 | Codefresh API 密钥。 |
| `resources` | List<String> | 必填 | 上表中一个或多个不同的资源名称。 |
| `account_id` | String | | `accounts` 必填，指定要读取用户的账号。其他资源由 API 密钥决定账号范围。 |
| `start_date` | String | | 选择 `builds` 或 `audit` 时必填。RFC 3339 时间下界，支持毫秒或更粗粒度。 |
| `end_date` | String | 扫描开始时间 | 晚于 `start_date` 的 RFC 3339 时间上界，支持毫秒或更粗粒度。通过检查点恢复时沿用原上界。 |
| `report_date_range` | List<String> | | `analytics_reports` 必填，按顺序提供两个 `yyyy-MM-dd` 日期，发送为两个 `dateRange` 值。 |
| `report_names` | List<String> | 所有发现的报表 | 最多选择 512 个已发现的报表名称。 |
| `report_granularity` | String | 服务端聚合 | 可选 `day` 或 `month`。可用值取决于报表。 |
| `endpoint` | String | `https://g.codefresh.io` | Codefresh 服务的 HTTPS 源地址。连接器拼接 `/api` 路径。 |
| `trust_certificate` | String | JVM 信任库 | 可选的本地 PEM 文件路径，供当前客户端验证证书。主机名校验保持开启。 |
| `page_size` | Integer | `100` | 请求页大小，范围 1–1,000。 |
| `max_requests` | Integer | `10000` | 单次扫描最多提交的响应数，范围 1–20,000，包含报表发现和空页。 |
| `max_attempts` | Integer | `4` | 无状态读取最多尝试次数，范围 1–6。每次构建游标请求尝试一次。 |
| `min_request_interval_ms` | Integer | `100` | 上一次 HTTP 请求完成后到下一次请求的最短间隔，范围 0–240,000 毫秒。 |
| `request_timeout_ms` | Integer | `30000` | 单个响应的完成期限，包含等待、传输、重试及解码，范围 100–300,000 毫秒，须大于请求间隔。 |
| `max_response_bytes` | Integer | `8388608` | 单个响应解码后的最大字节数，范围 1,024–33,554,432。 |

## 分页与恢复

构建从第 1 页开始，在独立服务端会话中依次读取。若 `nextPage` 为真，即使当前页为空也继续。游标请求失败时结束本次扫描，因为服务端可能已推进游标。恢复时创建新会话，重放并验证此前最多 4,096 页的响应指纹，已提交的记录只用于验证。若已提交页内容发生变化，恢复会失败。超出历史页数限制时，请缩小日期范围。 [Codefresh 构建分页文档](https://codefresh.io/docs/docs/kb/articles/paging-issues-builds-images/)

审计从第 0 页开始，时间参数使用 Unix 毫秒。项目、流水线和步骤类型按实际返回条数推进偏移。这些分页在空页结束，相邻页出现重复标识时报告错误。服务端在扫描期间仍可能修改数据。报表的检查点保存已发现的报表名称及当前读取进度。若检查点落在响应中间，需先验证已读取的响应指纹和行偏移，再发送余下的行。已完成的 Source 恢复时无需再请求服务端。

无状态请求按接口返回的重试时机重试。所有请求使用配置的 HTTPS 地址，并受 JSON 格式和解码大小约束。请为账号用户信息、审计内容和上下文等原始数据配置适当的存储访问权限。 [Codefresh API 参考](https://g.codefresh.io/api/)

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Codefresh {
    token = "${CODEFRESH_API_KEY}"
    resources = ["accounts", "builds", "audit", "analytics_reports"]
    account_id = "your-account-id"
    start_date = "2026-09-01T00:00:00Z"
    end_date = "2026-10-01T00:00:00Z"
    report_names = ["creditConsumption"]
    report_date_range = ["2026-09-01", "2026-10-01"]
    report_granularity = "month"
  }
}
sink {
  Console {}
}
```

<ChangeLog />
