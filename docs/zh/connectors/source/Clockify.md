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

import ChangeLog from '../changelog/connector-http-clockify.md';

# Clockify

Clockify Source 使用常规 HTTPS API v1 读取一个工作区。请选择有权访问该工作区和所选资源的 API 密钥。若供应商对工作区子域名要求单独的密钥，请使用对应密钥。本 Source 使用有界批模式，Source 并行度为 1。

## 资源

以下路径均以 `/api/v1/workspaces/{workspace_id}` 开头。Source 将服务端的每条记录保留为完整 JSON 对象。

| 资源 | GET 路径后缀 | 读取范围 |
| --- | --- | --- |
| `users` | `/users` | 所有工作区成员状态、供应商默认的账户状态和单独的 LIMITED 账户列表。 |
| `projects` | `/projects` | 当前调用者可见的活跃及已归档项目。 |
| `clients` | `/clients` | 未归档及已归档客户。 |
| `tags` | `/tags` | 未归档及已归档标签。 |
| `user_groups` | `/user-groups` | 工作区用户组。 |
| `time_entries` | `/user/{user_id}/time-entries` | 可见成员的时间记录，包括服务端返回的计时中条目。 |
| `tasks` | `/projects/{project_id}/tasks` | 可见项目中的活跃及已完成任务，包括归档项目。 |

仅选择子资源时，Source 会读取父资源页以发现用户或项目。也选择父资源时，会同时输出父资源记录。工作区可见性和 API 权限决定可读取的用户、项目和条目。LIMITED 账户状态不在服务端默认账户集合内，因此使用单独的查询。

Source 使用 `page` 和 `page-size`。当 `Last-Page: false` 时，空页和短页也会继续。缺少该响应头时，在请求预算内读取至首个空页。同一页或相邻两页出现重复记录 ID 时，读取失败，避免把可能发生变化的分页当作完整数据。

## 配置

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `access_key` | string | 是 | | 通过 `X-Api-Key` 请求头发送的工作区 API 密钥。 |
| `workspace_id` | string | 是 | | Clockify 工作区 ID。 |
| `resources` | list of strings | 是 | | 上表中一个或多个不重复的资源名。 |
| `region` | string | 否 | `global` | 固定 API 区域。也支持 `euc1`、`use2`、`euw2` 和 `apse2`。 |
| `include_limited_users` | boolean | 否 | `true` | 读取单独的 LIMITED 账户列表。 |
| `page_size` | integer | 否 | `50` | 每页请求行数，范围 1–5000。 |
| `max_requests` | integer | 否 | `10000` | 一次扫描提交的父页和子页上限，范围 1–20000。 |
| `max_attempts` | integer | 否 | `4` | 每页 GET 尝试次数，含首次请求，范围 1–6。 |
| `min_request_interval_ms` | integer | 否 | `50` | 本 Worker 一次请求完成到下一次请求开始的最短间隔，范围 0–240000。 |
| `request_timeout_ms` | integer | 否 | `30000` | 单页获取总时限，范围 100–300000。此值需大于请求间隔，时间涵盖间隔、重试、传输和解码。 |
| `max_response_bytes` | integer | 否 | `8388608` | 单页解码后的字节上限，范围 1024–33554432。 |
| `trust_certificate` | string | 否 | | 固定区域主机可选的 Worker 本地 X.509 PEM 信任文件，仍校验主机名。 |

Clockify 的文档说明，Free 工作区每小时 30 次 API 请求，Trial、Basic、Standard 和 Pro 每秒 20 次，Enterprise 每秒 50 次。Free 可设置 `min_request_interval_ms = 120000` 和 `request_timeout_ms = 150000`。该间隔只约束当前 Worker，其他应用可能共享工作区配额。HTTP 429 的重试在页总时限内遵守有效的 `Retry-After`。

## 输出和恢复

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `resource` | string | 所选资源名。 |
| `record_id` | string | 服务端记录 ID。 |
| `workspace_id` | string | 任务配置的工作区 ID。 |
| `parent_id` | nullable string | 时间记录所属的用户 ID，或任务所属的项目 ID。 |
| `payload` | string | 完整 JSON 记录，保留精确数字、时长字符串、嵌套字段和 null。 |

Source 保留原始时间区间，包括计时中条目的空结束时间或空时长，以及其他返回条目缺失或为空的时间区间。检查点保留当前页、待处理的子资源归属和已输出行偏移。恢复未读完的响应时，先验证指纹，再输出剩余记录。此 Source 有界读取服务端可见数据，扫描期间的供应商变更可影响结果。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  Clockify {
    access_key = ${CLOCKIFY_ACCESS_KEY}
    workspace_id = "64a687e29ae1f428e7ebe303"
    resources = ["users", "time_entries", "projects", "tasks"]
    region = "global"
    plugin_output = "clockify_records"
  }
}

sink {
  Console {
    plugin_input = "clockify_records"
  }
}
```

[Clockify API 文档](https://docs.clockify.me/)、[Clockify 分页指南](https://clockify.me/help/troubleshooting/how-to-retrieve-more-than-50-results-via-api)。

## 变更日志

<ChangeLog />
