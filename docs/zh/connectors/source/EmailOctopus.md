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

import ChangeLog from '../changelog/connector-http-emailoctopus.md';

# EmailOctopus

## 描述

读取账户级[活动](https://emailoctopus.com/api-documentation/v1/campaigns/get-all)和[列表](https://emailoctopus.com/api-documentation/v1/lists/get-all)。本连接器明确实现 `/api/1.6`；官方将其标为 [API v1 legacy](https://emailoctopus.com/api-documentation/v1)，此处不实现 v2 协议。账户访问权限及旧版 API 仍可用是运行前提。

仅向固定 `emailoctopus.com` 发 GET。该旧版原生接口要求将 `api_key` 放在 HTTPS 查询参数中，不使用 Bearer 或自定义 API key 请求头。连接器自身诊断不输出请求 URL、上游错误正文或底层异常原因；配置和基础设施访问日志仍需按这一原生密钥传递契约保护。不跟随重定向或记录内的 URL。

`resources` 为 campaigns、lists 的非空、去重、有序选择，默认两者都读。完整保留原生记录，包括活动 HTML/纯文本、列表字段与计数、标签、空值和精确数值。不读取联系人或详细报表，不发送邮件或修改列表。执行有界全量扫描，没有日期过滤或跨任务增量水位。

## 输出

| 字段 | 类型 | 描述 |
| --- | --- | --- |
| resource | STRING | campaigns 或 lists。 |
| id | STRING | 必须有效、非空白的原生字符串 id。 |
| record | STRING | 完整原生记录 JSON；格式可能调整。 |

## 配置

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `api_key` | string | 是 | `-` |
| `resources` | list | 否 | `[campaigns, lists]` |
| `page_size` | int | 否 | `50` |
| `max_pages_per_resource` | int | 否 | `10000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |

`page_size` 为 1～100，`max_pages_per_resource` 为 1～100000。响应记录数超过请求页大小时失败，不截断。`max_response_bytes` 独立限制传输压缩体及解压后字节数，为 1024～67108864。API key 必须是非空可见 ASCII，最多 4096 字符。

连接与单次请求超时为 100～300000 毫秒。整页操作总时限包含请求、重试等待、解析和摘要计算，不小于单次请求超时且最多 600000 毫秒。`max_retries` 为 0～8 次额外 GET 尝试，可重试合适的传输失败及 HTTP 408/429/500/502/503/504。鉴权失败、重定向和成功响应格式错误不盲重试。等待同时受总时限及 `max_retry_delay_ms`（250～600000 毫秒）限制。

可选信任锚为单张内联 PEM 或 Base64 DER X.509 证书，最多 16384 字符，仅用于此 Source；域名校验始终开启，不修改全局信任。

## 分页与恢复

页号从 1 开始。每个成功响应必须包含 data 数组及显式 `paging.next`，null 表示结束，满页也可结束；有下一页时即使当前页短或空仍继续。输出前核对链接的 HTTPS 域名/端口、当前资源路径、API key、limit 和严格递增一页的 page。重复或额外参数、改变密钥、userinfo、fragment、循环和跳页均失败。只使用已校验的页号重建下一请求，不直接访问或序列化返回 URL。

一个有效 reader 按顺序读取资源，其余并行子任务空闲完成。断点保存账户/资源/页大小范围、资源序号、已读页数、数值页号、已发布行数和完整响应摘要。部分页恢复校验所有记录与分页，再输出尚未发布的后缀。对象键重排可接受，内容、数组顺序、后续页变化均拒绝。已完成页/资源不重读，终态恢复零请求。split 不保存密钥、URL、原始记录或证书。恢复时改变 API key、有序资源或页大小会失败。

原生分页不是事务快照；权限、在线数据变动及旧版 API 可用性仍受上游约束。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  EmailOctopus {
    api_key = ${EMAILOCTOPUS_API_KEY}
    resources = ["campaigns", "lists"]
    page_size = 50
  }
}
sink { Console {} }
```

## 变更日志

<ChangeLog />
