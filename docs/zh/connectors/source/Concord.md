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

import ChangeLog from '../changelog/connector-http-concord.md';

# Concord

Concord Source 使用 HTTPS GET 读取合约和组织数据，以有界批模式运行，Source 并行度为 1。`env` 选 `api` 使用生产环境，选 `uat` 使用沙箱。连接器将 `token` 作为所选环境的 `X-API-KEY` 请求头。生产和沙箱使用分别签发的 API 密钥。 [Concord API 参考](https://api.doc.concordnow.com/)

## 资源

以下路径均以 `/api/rest/1` 为前缀。组织级接口使用 API 密钥可见的数字组织 ID。

| 资源 | GET 路径 | 输出 |
| --- | --- | --- |
| `user_organizations` | `/user/me/organizations` | `organizations` 数组中的可见组织。 |
| `agreements` | `/user/me/organizations/{organizationId}/agreements` | 合约清单记录，使用服务端的 `uuid`。 |
| `organization` | `/organizations/{organizationId}` | 组织详情对象。 |
| `folders` | `/organizations/{organizationId}/folders` | 包含根节点的完整目录树。 |
| `reports` | `/organizations/{organizationId}/reports` | `reports` 数组中的报表对象。 |
| `tags` | `/tags?organizationId={organizationId}` | 指定组织的标签对象。 |
| `organization_members` | `/organizations/{organizationId}/members` | 指定组织的成员对象。 |

每条记录包含五个 STRING 字段。`resource` 为资源名称，`record_id` 为服务端记录标识，`organization_id` 为请求中的组织 ID，`environment` 为 `api` 或 `uat`，`payload` 为接口返回的完整 JSON 对象。共享合约的归属组织可能不同，原始归属保留在 `payload.organizationId` 中。成员存在 `userOrganizationId` 时使用该值。缺少该值时回退为 `user:<id>`，邀请记录使用 `invitation:<id>`。

合约读取默认包括已归档项目。`agreement_statuses` 未设置或为空时沿用供应商默认阶段，默认排除 `TRASHED` 与 `NEGO_INVITE`。可用阶段见供应商文档。合约清单记录若有附件引用，会在 JSON 原文中保留。 [Concord API 参考](https://api.doc.concordnow.com/)

## 配置项

| 名称 | 类型 | 默认值 | 描述 |
| --- | --- | --- | --- |
| `token` | String | 必填 | 所选环境签发的 API 密钥。 |
| `env` | String | 必填 | `api` 访问 `https://api.concordnow.com`，`uat` 访问 `https://uat.concordnow.com`。 |
| `resources` | List<String> | 全部七种 | 上表资源名列表。读取组织级资源时自动发现其组织范围。 |
| `organization_ids` | List<String> | 所有可见组织 | 可选十进制正 Int64 组织 ID。 |
| `agreement_statuses` | List<String> | 服务端默认 | 可选的合约阶段列表，各阶段应互不重复。 |
| `include_archived_agreements` | Boolean | `true` | 包含已归档合约。设为 false 只读取收件箱记录。 |
| `include_inactive_members` | Boolean | `false` | 包含非活跃成员。 |
| `include_member_invitations` | Boolean | `false` | 包含待处理的成员邀请。 |
| `page_size` | Integer | `25` | 请求页大小，1–1,000。 |
| `max_requests` | Integer | `10000` | 单次扫描最多提交的响应数，1–20,000。 |
| `max_attempts` | Integer | `4` | 每次读取的最大尝试次数，1–6。 |
| `min_request_interval_ms` | Integer | `100` | 一次请求完成后到下次请求的最短间隔，0–240,000 毫秒。 |
| `request_timeout_ms` | Integer | `30000` | 单个响应的期限，包含重试和解码，100–300,000 毫秒，且须大于请求间隔。 |
| `max_response_bytes` | Integer | `8388608` | 解码响应大小上限，1,024–33,554,432 字节。 |
| `trust_certificate` | String | JVM 信任库 | 可选 Worker 本地 PEM 文件，仅当前 HTTPS 客户端使用，保持主机名校验。 |

## 分页与恢复

合约和报表使用从 0 开始的页号。成员使用从 0 开始的偏移量，按实际返回的记录数推进。连接器校验返回的总数和适用的回显页号或偏移量。若页号分页在预期结束前缺行、分页总数矛盾或相邻页重复，将报错。不同组织的同一个记录标识可分别输出。

检查点保存确定顺序的组织列表、分页位置、未完整输出的页指纹和行偏移。恢复组织级资源时先核对当前可见组织，所选范围增加或减少时停止恢复。恢复部分输出的页面时先匹配指纹，再发出其余行。该机制验证检查点所指向的页，服务端数据仍可能在扫描过程中发生变化。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Concord {
    token = "${CONCORD_API_KEY}"
    env = "uat"
    resources = ["user_organizations", "agreements", "reports"]
    organization_ids = ["69"]
    page_size = 25
  }
}
sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
