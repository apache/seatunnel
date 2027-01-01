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

import ChangeLog from '../changelog/connector-http-drift.md';

# Drift

## 描述

读取 Drift 的账户、近期会话、组织用户、指定邮箱的联系人，以及会话列表中各会话下的消息。可选择需要的资源，每种资源使用原生分页方式。选择消息时，连接器独立扫描会话父级，即使同时选择了会话资源。

| 资源 | 所需权限 | 标识 |
|------|----------|------|
| accounts | `account_read` | 原生 `accountId` 字符串。 |
| conversations | `conversation_read` | 原生会话 ID。 |
| users | `user_read` | 原生用户 ID。 |
| contacts | `contact_read` | 原生联系人 ID。一个邮箱可对应多条联系人记录。 |
| messages | `conversation_read` | 原生消息 ID，同时单独输出所属会话 ID。 |

配置具备所需权限的 Drift 应用令牌或 OAuth 访问令牌。令牌授权和续期由应用管理。账户、用户、联系人和消息使用 `driftapi.com`，会话列表使用 `api.drift.com`。参见 [Drift 鉴权文档](https://devdocs.drift.com/docs/authentication-and-scopes)和[会话导出说明](https://devdocs.drift.com/docs/how-to-export-conversations-from-drift)。

## 输出

| 字段 | 类型 | 说明 |
|------|------|------|
| resource | STRING | 所选资源名称。 |
| id | STRING | 原生账户标识，或原生 64 位整数 ID 的精确十进制字符串。 |
| conversation_id | BIGINT | 消息所属会话 ID。其余资源为空。 |
| record | STRING | 保留完整记录的 JSON 字符串，序列化格式可能与服务端响应不同。 |

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|--------|------|
| token | string | 是 | - | 使用 Bearer 鉴权发送的 Drift 应用令牌或 OAuth 访问令牌。 |
| contact_email | string | 读取联系人时 | - | 选择 `contacts` 时查询的邮箱。 |
| resources | list | 否 | `[accounts, conversations, users, contacts, messages]` | 非空且不重复的有序资源列表。使用默认资源需要提供 `contact_email`。 |
| account_page_size | int | 否 | 10 | 账户分页大小，范围为 1 到 65。 |
| conversation_page_size | int | 否 | 25 | 会话及消息父级的分页大小，范围为 1 到 100。 |
| max_pages_per_resource | int | 否 | 10000 | 每个资源列表、会话父级列表或单个会话的消息页数上限，范围为 1 到 10,000。 |
| max_message_conversations | int | 否 | 100000 | 读取消息时的会话数量上限，范围为 1 到 1,000,000。 |
| max_rows_per_response | int | 否 | 20000 | 单次响应的连接器行数上限，范围为 1 到 100,000。原生页大小限制也适用。 |
| min_request_interval_ms | int | 否 | 100 | 当前读取器的请求尝试间隔下限，覆盖两个 Drift API 主机，范围为 0 到 60,000 毫秒。 |
| max_response_bytes | int | 否 | 16777216 | 单个响应的传输字节和解压字节上限，范围为 1,024 到 67,108,864。 |
| connect_timeout_ms | int | 否 | 10000 | TCP 连接超时，范围为 100 到 300,000 毫秒。 |
| request_timeout_ms | int | 否 | 30000 | 单次 HTTPS 请求截止时长，范围为 100 到 300,000 毫秒。 |
| operation_timeout_ms | int | 否 | 120000 | 读取含等待和重试的总时长，下限为请求超时，上限为 600,000 毫秒。 |
| max_retries | int | 否 | 3 | 可重试读取的额外尝试次数，范围为 0 到 8。 |
| max_retry_delay_ms | int | 否 | 60000 | 允许的重试等待上限，范围为 250 到 600,000 毫秒。 |
| tls_trust_certificate | string | 否 | JVM 信任库 | 可选的内联 PEM 或 Base64 DER 格式 X.509 信任证书。主机名校验始终启用。 |
| common-options |  | 否 |  | [Source 通用参数](../common-options/source-common-options.md)。 |

连接器使用一个有界 Source split。checkpoint 保存原生续页位置及消息所属会话。恢复需要相同的令牌、资源顺序、邮箱条件和页大小。页内恢复时重新读取并验证整页，恢复消息时还会验证父级会话页。重读发现页内容变化时，恢复失败。扫描期间服务端列表可能变化。每次任务从服务当前列表开始，受 Drift 近期会话和邮箱查询的可见范围限制。附件元数据保留在原始记录中。

## 示例

```hocon
env {
  job.mode = "BATCH"
  shade.options = ["contact_email"]
}
source {
  Drift {
    token = ${DRIFT_TOKEN}
    resources = ["accounts", "conversations", "users", "contacts", "messages"]
    contact_email = "customer@example.com"
  }
}
sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
