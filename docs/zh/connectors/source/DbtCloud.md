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

import ChangeLog from '../changelog/connector-http-dbt-cloud.md';

# DbtCloud

`DbtCloud` 以有界任务读取 dbt 管理 API 中的账户级记录，Source 并行度为 1。请使用具备所选资源读取权限的个人访问令牌或服务账户令牌。连接器只通过 HTTPS `Authorization: Bearer` 请求头发送令牌。 [管理 API](https://docs.getdbt.com/docs/dbt-apis/admin-api)

## 资源

| 资源 | 原生 GET 路径 |
| --- | --- |
| `runs` | `/api/v2/accounts/{account_id}/runs/` |
| `projects` | `/api/v3/accounts/{account_id}/projects/` |
| `repositories` | `/api/v2/accounts/{account_id}/repositories/` |
| `users` | `/api/v3/accounts/{account_id}/users/` |
| `environments` | `/api/v2/accounts/{account_id}/environments/` |

v2 环境列表覆盖整个账户，v3 环境列表按项目划分。连接器保留所用原生操作与 API 版本实际返回的完整记录。账户资料、任务产物和本地 dbt 项目文件超出这五类列表资源的范围。 [OpenAPI v2](https://github.com/dbt-labs/dbt-cloud-openapi-spec/blob/master/openapi-v2.yaml) · [OpenAPI v3](https://github.com/dbt-labs/dbt-cloud-openapi-spec/blob/master/openapi-v3.yaml)

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | string | 是 | | dbt 个人或服务账户访问令牌。 |
| `endpoint` | string | 是 | | 账户专用管理 API HTTPS 源地址，无 API 路径，例如 `https://ab123.us1.dbt.com`。 |
| `account_id` | string | 是 | | 十进制正整数账户 ID，上限为有符号 64 位整数最大值。 |
| `resources` | list of strings | 否 | `["runs", "projects", "repositories", "users", "environments"]` | 五类资源的有序非空子集。 |
| `page_size` | integer | 否 | `100` | 每页请求记录数，范围 1–100。 |
| `max_requests` | integer | 否 | `10000` | 一次扫描的逻辑响应预算，范围 1–100000。 |
| `max_attempts` | integer | 否 | `4` | 单次读取尝试数，包含首次请求，范围 1–6。 |
| `min_request_interval_ms` | integer | 否 | `100` | 每次 HTTP 请求结束后 Worker 本地最短等待时间，范围 0–240000 毫秒。 |
| `request_timeout_ms` | integer | 否 | `30000` | 包含等待、重试和解码的响应时限，范围 100–600000 毫秒，须大于 `min_request_interval_ms`。 |
| `max_response_bytes` | integer | 否 | `8388608` | 解码后响应字节上限，范围 1024–33554432。 |
| `trust_certificate` | string | 条件必填 | | Worker 本地 X.509 PEM 信任文件。非 dbt.com 或 getdbt.com 子域名的 443 端点须显式指定。 |

账户设置中可查看管理 API 的访问 URL。供应商计划于 2027 年 2 月 3 日停止支持多租户账户的旧区域 URL。单租户账户以分配通知为准。请直接提供账户专用地址。连接器校验 HTTPS 主机名并禁用重定向。 [访问 URL 迁移](https://docs.getdbt.com/docs/platform/about-platform/account-url-migration)

## 分页和恢复

连接器按原生 ID 升序使用 `limit` 与 `offset`。它校验业务成功状态，以实际返回条数推进偏移量，读取到首次报告的总数后结束。如果总数变化、页计数无效、提前遇到空页或记录 ID 乱序，连接器会明确失败。记录带原生账户 ID 时须与请求账户相同。供应商的 offset 分页读取实时数据。即使报告总数保持一致，成员变化仍可能移动页边界。

检查点保存账户范围、资源、偏移量、总数和已输出行数。页内恢复会先校验重读响应的指纹，再输出剩余记录。终态恢复无需重新发起请求。HTTP 重试和恢复时重读部分输出页不重复计入逻辑请求预算。

dbt 管理 API 返回 429 后实施五分钟冷却。连接器重试前至少等待五分钟，并遵守更长的 `Retry-After`。等待时间超出响应时限时，连接器立即返回错误。 [管理 API 限流](https://docs.getdbt.com/docs/dbt-apis/rate-limits)

## 输出

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `resource` | string | 记录所属资源。 |
| `record_id` | string | 以十进制字符串表示的原生整数 ID。 |
| `account_id` | string | 请求使用的 dbt 账户 ID。 |
| `payload` | string | 完整原生 JSON，保留嵌套字段和数值精度。 |

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DbtCloud {
    endpoint = "https://ab123.us1.dbt.com"
    token = ${DBT_CLOUD_TOKEN}
    account_id = "123456"
    resources = ["runs", "projects", "repositories", "users", "environments"]
    plugin_output = "dbt_records"
  }
}
sink {
  Console {
    plugin_input = "dbt_records"
  }
}
```

<ChangeLog />
