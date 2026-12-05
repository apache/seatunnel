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

import ChangeLog from '../changelog/connector-http-clickup.md';

# ClickUp

ClickUp Source 通过 ClickUp v2 API 读取指定资源。每个作业读取一种资源，Source 并行度为 1。

| 资源 | 读取范围 |
| --- | --- |
| `user` | 当前认证用户，单条记录。 |
| `team` | 已授权的工作区。v2 API 仍使用 `team`。 |
| `space` | 各工作区的空间。 |
| `folder` | 各空间的平铺文件夹列表，子文件夹的 `parent_folder` 保留在 JSON 中。 |
| `list` | 直接归属空间的列表，以及各文件夹内的列表。 |
| `task` | 各列表的任务，沿用服务端的归属列表和顶层任务筛选规则。 |
| `time_tracking_tags` | 各工作区的计时标签。 |
| `time_tracking` | 旧版接口按用户分组返回的任务计时，保留原计时间隔和毫秒值。 |
| `list_custom_fields` | 各列表可访问的自定义字段。 |
| `team_custom_fields` | 各工作区可访问的自定义字段。 |
| `space_tags` | 各空间的标签。 |
| `team_goals` | 工作区目标接口的顶层 `goals` 数组。 |
| `list_comments` | 各列表的评论，通过时间戳和评论 ID 继续读取旧评论。 |

输出列为 `id`、`workspace_id`、`space_id`、`folder_id`、`list_id`、`task_id` 和 `data`，均为字符串。父级列来自实际请求范围。直接归属空间的列表没有文件夹 ID。标签采用服务端名称作为记录 ID，计时按组使用用户 ID，字段缺失时输出 null。 `data` 保存完整 JSON，保留数值精度、链接、嵌套对象和明确的 null。连接器仅执行读取请求，返回内容中的链接不会被继续访问。

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `api_token` | 必填 | 以 `pk_` 开头的 ClickUp 个人 API 令牌，以原值发送 Authorization 请求头。 |
| `resource` | 必填 | 选择一种上表资源。 |
| `include_closed_tasks` | `false` | 读取 `task` 时是否包含关闭的任务。`time_tracking` 始终发现已关闭的父任务，以保留其计时历史。 |
| `max_pages` | `10000` | 每个作业可接受的响应上限，包含父级发现。 |
| `connect_timeout_ms` | `10000` | TCP 连接超时，单位毫秒。 |
| `read_timeout_ms` | `30000` | 套接字读取空闲超时，单位毫秒。 |
| `request_deadline_ms` | `60000` | 单次请求包含等待和重试的总时间上限。 |
| `max_attempts` | `4` | 可重试 HTTP 响应的总请求次数，含首次尝试。 |
| `max_response_bytes` | `8388608` | 单次响应体的网络字节数和解压后字节数上限。 |
| `tls_trust_certificate` | JVM 信任库 | 可选的 worker 本地 PEM 或 DER 信任证书绝对路径，仍严格校验服务主机名。 |

连接器先读取空间直属列表，再读取文件夹中的列表。同一空间两个接口均返回相同列表 ID 时，只读取一次。每个空间最多记录 65536 个已访问列表 ID。多个列表共享自定义字段时保留各自的关系。任务页从 0 开始，每页最多 100 条。返回 `last_page` 时以该字段为准，否则满页后继续请求。评论分页同时使用末条评论的毫秒时间和 ID，同毫秒的不同评论会分别保留。

HTTP 429 会在总请求时限内按 `Retry-After` 和有效的 `X-RateLimit-Reset` 等待。权限失败或资源缺失会使读取失败。checkpoint 恢复时先验证当前父页和结果页，再使用保存的位置或评论游标。若页面内容与保存的摘要不符，作业会失败，避免跳过未知记录。远端在分页期间可能变化，遍历不会得到跨页一致快照。

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  ClickUp {
    api_token = "<pk_personal_api_token>"
    resource = "task"
    include_closed_tasks = true
  }
}
sink {
  Console {}
}
```

## 更新日志

<ChangeLog />
