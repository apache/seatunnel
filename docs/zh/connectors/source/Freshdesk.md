import ChangeLog from '../changelog/connector-http-freshdesk.md';

# Http-Freshdesk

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

> Freshdesk 工单源连接器

## 描述

通过 [`GET /api/v2/tickets`](https://developers.freshdesk.com/api/#list_all_tickets) 读取单个 Freshdesk 账户的工单。请使用批处理模式，并将源端并行度设为 1。`updated_since` 用于筛选更新后的工单，API 返回工单的当前记录。按照 API 的默认行为，已删除或标为垃圾邮件的工单不会返回。

## 主要特性

- [x] 批处理
- [ ] 流处理
- [ ] 精确一次
- [ ] 并行读取

## 选项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| base_url | String | 是 | - | Freshdesk 账户可信的 HTTPS 地址，例如 `https://example.freshdesk.com`。 |
| token | String | 是 | - | Freshdesk API 密钥。HTTP Basic 认证使用密钥作为用户名，`X` 作为密码。 |
| updated_since | String | 是 | - | 传给工单列表 API 的 ISO-8601 时间戳。 |
| schema | Config | 是 | - | 使用 SeaTunnel 的 JSON schema 映射定义输出字段。 |
| page_size | Int | 否 | 100 | 每次请求的工单数，范围为 1 到 100。 |
| retry | Int | 否 | 3 | 每页遇到 HTTP 429 或 5xx 时的额外重试次数，范围为 0 到 10。 |
| retry_backoff_ms | Int | 否 | 1000 | 初始重试间隔，单位为毫秒，范围为 1 到 60000。优先遵循有效的 `Retry-After` 响应头。若服务端要求等待超过 60 秒，作业将失败。 |
| request_timeout_ms | Int | 否 | 30000 | 连接、获取连接和套接字超时时间，单位为毫秒，范围为 1 到 300000。 |
| allow_insecure_http | Boolean | 否 | false | 仅允许使用虚拟凭据的隔离测试使用 HTTP。 |

连接器根据 API 的 `Link` 响应头判断是否还有下一页，并在每次请求中保留原始时间筛选条件。Freshdesk 最多返回 300 页工单。如果最后一页已满或仍有下一页，作业会报错。此时可将 `updated_since` 设置为更近的时间。

并发更新工单可能改变分页结果。分片重启后将从第 1 页重新读取，下游应能处理重复的工单 ID。

## 作业示例

使用 Zeta 批处理作业，设置 `base_url`，并通过作业的密钥配置传入 API 密钥。

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  Freshdesk {
    base_url = "https://example.freshdesk.com"
    token = "${freshdesk_token}"
    updated_since = "2026-01-01T00:00:00Z"
    schema {
      fields {
        id = bigint
        status = int
        priority = int
        created_at = string
        updated_at = string
      }
    }
  }
}

sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
