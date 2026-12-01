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

import ChangeLog from '../changelog/connector-http-discord.md';

# Discord

Discord Source 通过 Discord v10 REST API 批量读取服务器资源。安装 `connector-http-discord`，并将 Source 并行度设为 1。

| 资源 | 输出 |
| --- | --- |
| `guilds` | 机器人可以访问的服务器 |
| `channels` | 可见的服务器频道 |
| `messages` | 文本频道、公告频道及支持的线程消息历史 |
| `members` | 服务器成员 |
| `roles` | 服务器角色 |
| `threads` | 活动线程 |
| `scheduled_events` | 服务器计划活动 |

消息范围包括文本和公告频道、活动线程、文本和公告频道的公开归档线程，以及文本频道的私有归档线程。
机器人的权限决定 API 可见范围。Source 遇到已删除或不可访问的消息路径和线程分支时记录告警并继续。
服务器、频道、成员、角色、计划活动列表发生错误时，作业失败。

读取 `members` 需启用 `GUILD_MEMBERS` 特权意图。读取消息历史需具备
`VIEW_CHANNEL` 和 `READ_MESSAGE_HISTORY` 权限，读取私有归档线程还需 `MANAGE_THREADS`。
Discord 会根据机器人获得的 `MESSAGE_CONTENT` 访问权限返回空内容字段。Source 保留 API 实际返回值。
参见 [Discord API 参考](https://docs.discord.com/developers/reference)及
[特权意图说明](https://support-dev.discord.com/hc/en-us/articles/6207308062871-What-are-Privileged-Intents)。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `entity_id` | STRING | 原生资源标识，成员为 `user.id` |
| `guild_id` | STRING | 所属服务器标识，服务器行本身为 null |
| `channel_id` | STRING | 消息所属的频道或线程标识，或线程的父频道标识。其他资源为 null |
| `data` | STRING | 保留原生记录及数字精度的紧凑 JSON |

## 配置项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | string | 是 | | Discord 机器人的原始令牌 |
| `resource` | string | 是 | | 上表中的一个资源 |
| `guild_shards` | list(int) | 否 | [] | 大型机器人可配置最多 256 个不重复的非负 REST 服务器分片编号。普通机器人省略该项 |
| `page_size` | int | 否 | 取接口默认 | 服务器、成员和消息的请求页大小，分别受 200、1000 和 100 条上限约束 |
| `max_pages` | int | 否 | 10000 | 父资源和输出资源合计接受的页数上限，范围 1 到 100000 |
| `connect_timeout_ms` | int | 否 | 10000 | 每次尝试的 TCP 连接超时 |
| `read_timeout_ms` | int | 否 | 30000 | 每次尝试的套接字读取超时 |
| `request_deadline_ms` | int | 否 | 120000 | 单页请求的总时间上限，包含全部尝试和重试等待 |
| `max_attempts` | int | 否 | 4 | 单个 GET 请求的总尝试次数，范围 1 到 10 |
| `max_response_bytes` | int | 否 | 8388608 | 传输和解压后的响应字节独立上限 |
| `tls_trust_certificate` | string | 否 | | Worker 上 PEM 或 DER 信任锚文件的绝对路径 |

Source 通过 HTTPS 将机器人令牌发往 `https://discord.com`，校验主机名并拒绝重定向。
配置大型机器人时，请使用 [Get Current User Guilds](https://docs.discord.com/developers/resources/user#get-current-user-guilds)
接口规定的 REST 分片编号。读取全部服务器时请提供全部适用的编号，Source 按编号升序遍历。

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Discord {
    token = "${DISCORD_BOT_TOKEN}"
    resource = "messages"
  }
}
sink {
  Console {}
}
```

## 分页和恢复

服务器和成员按递增的 Snowflake 标识推进，消息在频道或线程内使用原生递减游标。
归档接口使用每页 100 条的上限，下一页与上一页最旧的归档时间重叠一微秒。
Source 确认重叠结果包含已见的边界线程，并读取同一时间戳尚未处理的标识。
边界线程缺失，或同一时间戳的线程超出接口可区分范围时，作业会报错。

检查点保存分片编号、当前父链与页面位置，恢复时校验相关页面后才应用偏移。
恢复应维持相同的机器人令牌、资源、分片、页大小和页数上限。新作业可能重读已导出的记录。
API 逐页返回实时数据，线程可能在作业运行期间从活动列表移到归档列表或从归档列表恢复。

## 变更日志

<ChangeLog />
