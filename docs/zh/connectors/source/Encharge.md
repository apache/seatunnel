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

import ChangeLog from '../changelog/connector-http-encharge.md';

# Encharge

## 描述

通过固定 `api.encharge.io/v1` 读取七类资源：`people`、`accounts`、`account_tags`、`segments`、`fields`、`schemas`、`segment_people`。默认全部选择，`resources` 必须非空且无重复。使用当前用户自己账户的原生 `X-Encharge-Token` 请求头，不将 key 放入 URL，也不改用 Bearer。仅发 GET，不访问记录中的外部 URL。参见 [REST API 说明](https://docs.encharge.io/api-documentation)及其 [ReDoc 规范](https://app-encharge-resources.s3.amazonaws.com/redoc.html)。

人员读取 `/people/all`，分群成员读取 `/segments/{segmentId}/people`，使用 limit/offset。原始满页继续下一 offset，原始短/空页结束。匿名人员无需 email/userId，不按 email 去重，同一个人可以同时出现在不同分群中。标签、分群、字段、Schema 分别读取 tags/segments/items/objects 不分页数组，不发送虚构的分页参数。

选择 segment_people 时自动发现分群；若未选择 segments，发现记录不输出。重复分群记录被选中时仍输出，但同一分群只展开一次。不同分群 ID 有明确上界，在该页输出前检查。完整保留 JSON、嵌套、空值和数值精度，用独立 segment_id 列提供真实分群上下文，不覆盖原记录中的同名字段。

## 账户视图

`account_view = "public"` 使用公开规范中的 `/accounts/info`，返回完整账户元数据对象。显式 `"legacy"` 选择历史 `/accounts` 全对象契约；当前公开规范未列此接口，需要上游保留兼容访问能力，返回数据可以包含 apiKeys、writeKey、webhookSeed 等凭据。选择此视图时保留这些返回字段，需相应保护下游存储。尚未用真实账户验证该历史接口当前互操作，不自动切换或回退两种视图。不选择 accounts 时不会读任一账户接口。

## 输出

| 字段 | 类型 | 描述 |
| --- | --- | --- |
| resource | STRING | 资源族名称。 |
| id | STRING | 原生标识；数值标识使用精确规范十进制字符串。 |
| segment_id | STRING | 分群自身 id 或成员真实父分群 id，其余资源为空。 |
| record | STRING | 完整原生 JSON，格式可能调整。 |

人员及成员使用字符串 id；账户使用数值 accountId；分群使用数值 id；标签使用 tag；字段/Schema 使用 name。文本标识必须非空白且最多4096字符。数值 ID 不经 double 转换，保留 number 形态契约允许的小数、负值和零。规范标识/路径字符串最多128字符，先检查精度和 scale 再展开指数。

## 配置

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `api_key` | string | 是 | `-` |
| `resources` | list | 否 | `上述七类资源` |
| `account_view` | string | 否 | `public` |
| `page_size` | int | 否 | `100` |
| `max_pages_per_resource` | int | 否 | `10000` |
| `max_rows_per_response` | int | 否 | `20000` |
| `max_segments` | int | 否 | `10000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |

API key 为非空可见 ASCII，最多4096字符。`page_size` 为连接器预算1～100，不把它称为未公开的上游硬上限，仅作用于人员数组。`max_pages_per_resource` 为每个资源/分群限制1～100000页，包含最终短/空页读取；满页要求继续而将超过预算时，在该页输出前失败。`max_rows_per_response` 为所有原始响应独立限制1～100000条，不把不分页目录截到 page_size。`max_segments` 为1～100000个不同分群数值ID。超限失败而非截断。

`max_response_bytes` 分别限制传输压缩体和解压体，为1024～67108864字节。连接/单次请求超时为100～300000毫秒；整页时限包含请求、等待、校验和摘要，不小于单次超时且最多600000毫秒。额外重试0～8次，可重试适当传输失败及HTTP 408/429/500/502/503/504，等待同时受整页时限和 `max_retry_delay_ms`（250～600000毫秒）限制。鉴权失败、重定向、成功坏响应不盲重试；诊断不包含凭据、上游正文及底层异常原因。

可选信任锚为单张内联 PEM 或 Base64 DER X.509证书，最多16384字符，仅作用当前 Source，保留域名校验，不改全局信任。

## 恢复与限制

一个有效 reader 按资源及已发现分群读取，其余并行子任务空闲完成。状态保存资源/父序号、原生 offset/页数、发布行数、完整响应摘要及有界规范分群ID，不保存凭据、原始记录或证书。完成该页发布时才提交分群发现。部分页恢复先校验完整原始响应再输出后缀；对象键重排可接受，内容、数组顺序或信封字段变化会失败。分配和快照深复制ID列表。

已提交发现、父分群切换、offset 不重读，终态恢复零HTTP。恢复要求key、resources、account_view、page_size一致。在线列表不是事务快照，不同批次没有共享增量水位。账户权限及所选历史视图的兼容可用性仍由上游决定。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  Encharge {
    api_key = ${ENCHARGE_API_KEY}
    resources = ["people", "segments", "segment_people"]
    page_size = 100
  }
}
sink { Console {} }
```

## 变更日志

<ChangeLog />
