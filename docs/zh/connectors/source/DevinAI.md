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

import ChangeLog from '../changelog/connector-http-devinai.md';

# DevinAI

DevinAI Source 从 Devin v3 组织 API 批量读取一个资源。安装 `connector-http-devinai`，并将 Source 并行度设为 1。

| 资源 | `/v3/organizations/{org_id}` 下的接口 | 记录标识 |
| --- | --- | --- |
| `sessions` | `/sessions` | `session_id` |
| `sessions_insights` | `/sessions/insights` | `session_id` |
| `session_messages` | `/sessions/{devin_id}/messages` | `event_id` |
| `playbooks` | `/playbooks` | `playbook_id` |
| `secrets` | `/secrets` | `secret_id` |
| `knowledge_notes` | `/knowledge/notes` | `note_id` |

读取 `session_messages` 时，Source 先列举符合条件的会话，再按 API 返回的时间顺序逐页读取消息。
请求路径中的会话标识按需补上 `devin-` 前缀。`start_date` 按会话创建时间筛选会话，入选会话中的所有消息都会读取。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `entity_id` | STRING | 当前资源的原生记录标识 |
| `parent_id` | STRING | 消息所属的原始 `session_id`，其他资源为 null |
| `created_at` | BIGINT | API 返回的 Unix 秒级创建时间 |
| `data` | STRING | 保留原生记录的紧凑 JSON |

`secrets` 的 `data` 仅保留供应商公布的标量元数据字段 `secret_id`、`key`、`note`、`is_sensitive`、
`created_by`、`created_at`、`secret_type`、`access_type`、`updated_at` 和 `updated_by`。
会话消息、知识笔记及元数据的读权限由所用凭据决定。请按组织的数据管理策略处理导出内容。

## 配置项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | string | 是 | | 有权访问指定组织的 Devin v3 `cog_` 服务用户密钥或个人访问令牌 |
| `org_id` | string | 是 | | 以 `org-` 开头的 Devin 组织标识 |
| `resource` | string | 是 | | 上表中的一个资源 |
| `start_date` | string | 否 | | 三个会话资源的 ISO-8601 起点，包含边界。省略时读取可用历史 |
| `page_size` | int | 否 | 100 | 原生 `first` 参数，范围 1 到 200 |
| `max_pages` | int | 否 | 10000 | 父资源和输出资源的合计页数上限，范围 1 到 100000 |
| `connect_timeout_ms` | int | 否 | 10000 | 每次尝试的 TCP 连接超时 |
| `read_timeout_ms` | int | 否 | 30000 | 每次尝试的套接字读超时 |
| `request_deadline_ms` | int | 否 | 120000 | 单页请求含重试和等待的总时间上限 |
| `max_attempts` | int | 否 | 4 | GET 总尝试次数，范围 1 到 10 |
| `max_response_bytes` | int | 否 | 8388608 | 传输和解压后的响应独立字节上限 |
| `tls_trust_certificate` | string | 否 | | 可选的 Worker PEM 或 DER 信任锚文件绝对路径，仅作用于本连接器 |

Source 通过 Bearer 请求头将凭据发往 `https://api.devin.ai`，校验服务端主机名并拒绝重定向。
请给凭据授予作业所用组织和资源的读取权限。会话授权见
[Devin 身份验证指南](https://docs.devin.ai/api-reference/authentication)及
[会话消息 API](https://docs.devin.ai/api-reference/v3/sessions/get-organizations-session-messages)。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DevinAI {
    org_id = "org-example"
    token = "${DEVIN_API_TOKEN}"
    resource = "session_messages"
    start_date = "2024-01-01T00:00:00Z"
  }
}
sink {
  Console {}
}
```

## 检查点

检查点保存选定资源的游标和偏移。恢复发布前会重新校验尚未读完的输出页以及当前父页。
页面内容发生变化或游标过期时，恢复会失败。新建作业可能重读旧记录，可使用原生标识在下游去重。
API 返回实时数据，不同页之间可能发生变化。恢复时保持组织、资源、创建起点、页大小和页数上限一致。
如需轮换凭据，请维持等价的读取权限。

## 变更日志

<ChangeLog />
