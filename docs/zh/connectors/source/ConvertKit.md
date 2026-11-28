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

import ChangeLog from "../changelog/connector-http-convertkit.md";

# ConvertKit

此有界 BATCH 源通过 `api.kit.com` 上的 Kit V4 API 读取创作者数据。支持 `forms`、`sequences`、`tags`、`subscribers`、`broadcasts`、`form_subscribers`、`sequence_subscribers`、`tag_subscribers`、`current_account`、`custom_fields`、`purchases`、`segments` 和 `email_templates`。 [Kit API V4](https://developers.kit.com/api-reference/overview)

## 参数

| 名称 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `auth_type` | 字符串 | api_key | 设置为 `api_key` 使用 Kit V4 密钥，或设置为 `oauth` 使用 Bearer 访问令牌。 |
| `token` | 字符串 | - | 由 `auth_type` 决定是 V4 API 密钥还是 OAuth 访问令牌。`token` 与 `token_file` 必须恰好填写一项。 |
| `token_file` | 字符串 | - | 指向外部轮换 OAuth 访问令牌的只读文件绝对路径。需要 `oauth` 模式和 `account_id`。 |
| `account_id` | 字符串 | - | 预期 Kit 账号 ID，填写正十进制整数字符串。使用 `token_file` 时必填。 |
| `resources` | 字符串列表 | [] | 选择资源。留空选择全部 13 个资源，包含仅支持 OAuth 的 `purchases`。 |
| `start_date` | 字符串 | - | 可选的订阅者相关资源下界，格式 `yyyy-MM-dd`。 |
| `end_date` | 字符串 | - | 可选的订阅者相关资源上界，格式 `yyyy-MM-dd`。 |
| `page_size` | 整数 | 500 | 列表页大小，范围 1–1000。 |
| `max_pages_per_collection` | 整数 | 10000 | 每条游标链可确认的页数上限，范围 1–100000。 |
| `max_pages_per_scan` | 整数 | 100000 | 一次扫描的确认数据页数上限，包括上级资源发现，范围 1–1000000。 |
| `connect_timeout_ms` | 整数 | 10000 | TCP 连接时限，单位毫秒，范围 100–300000。 |
| `request_timeout_ms` | 整数 | 30000 | 单次 HTTPS 尝试时限，单位毫秒，范围 100–300000。 |
| `operation_timeout_ms` | 整数 | 180000 | 一次读取、账号校验及重试的总时限，范围 `request_timeout_ms` 至 600000 毫秒。 |
| `request_interval_ms` | 整数 | 550 | 每次请求尝试的最小间隔，单位毫秒，范围 0–60000。 |
| `max_retries` | 整数 | 3 | 瞬时读取故障的额外尝试次数，范围 0–8。 |
| `max_retry_delay_ms` | 整数 | 120000 | 可接受的服务端限流或退避延迟，单位毫秒，范围 250–600000。 |
| `max_response_bytes` | 整数 | 8388608 | 解压前和解压后各自的字节上限，范围 256–16777216。 |
| `tls_trust_certificate` | 字符串 | - | 可选的源专用 X.509 信任证书，支持 PEM 或 Base64 DER，仍验证 HTTPS 主机名。 |

## 认证

个人 Kit V4 API 密钥使用 `X-Kit-Api-Key`。使用密钥时请选择不含 `purchases` 的资源子集。OAuth 使用 `Authorization: Bearer`，可读取全部 13 个资源。 [Kit API 认证](https://developers.kit.com/api-reference/authentication)

可在 `token` 填写当前 OAuth 访问令牌。需要自动轮换时，把外部维护的访问令牌文件挂载到所有可执行此作业的 worker 的同一绝对路径，并配置 `token_file` 和 `account_id`。凭据管理程序保管 OAuth 刷新凭据，并原子替换 worker 可读的文件，文件中只放一枚访问令牌，可带末尾换行。源在每次逻辑请求前读取文件，发现令牌变化时验证账号。收到 401 后，只有读到同账号的不同访问令牌才重试一次。源仅调用只读 API，Kit 一次性刷新凭据的获取、刷新和保存由外部凭据管理程序完成。 [Kit OAuth 刷新流程](https://developers.kit.com/api-reference/oauth-refresh-token-flow)

源限制同一扫描内两次 HTTPS 尝试的间隔。没有延迟响应头的限流请求至少等待 60 秒，并受操作总时限约束。 [Kit 限流规则](https://developers.kit.com/api-reference/rate-limits)

## 输出与恢复

输出列为 `resource`（字符串）、`id`（字符串）、`parent_id`（可空字符串）以及 `record`（原生 JSON 字符串）。关联行使用原生订阅者 ID，其 `parent_id` 保存表单、序列或标签 ID。当前账号行保留原生账号与用户对象。

源对订阅者传递 `updated_after` 和 `updated_before`，对表单和序列订阅者传递 `added_after` 和 `added_before`，对标签订阅者传递 `tagged_after` 和 `tagged_before`。日期语义由 Kit 服务端决定。独立运行的作业可复用日期过滤条件或指定重叠区间。

每个列表沿供应商的游标读取到完成。一个读取子任务遍历选定资源。检查点绑定资源、日期范围、页大小及凭据作用域。关联资源恢复时，须先验证保存的上级资源页。部分输出的页会重新读取，核验记录与续页指纹后继续输出。扫描期间 Kit 数据可能变化。

## 示例

```hocon
env {
  job.mode = "BATCH"
}

source {
  ConvertKit {
    auth_type = "api_key"
    token = "${kit_key}"
    resources = ["forms", "form_subscribers", "subscribers"]
    start_date = "2026-01-01"
  }
}

sink {
  Console {}
}
```

<ChangeLog />
