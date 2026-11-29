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

import ChangeLog from '../changelog/connector-http-elasticemail.md';

# ElasticEmail

## 描述

通过 [Elastic Email REST API v4](https://elasticemail.com/developers/api-documentation/rest-api) 读取九类原生资源。Source 仅向固定域名 `api.elasticemail.com` 发起只读 GET 请求，API key 仅放在 `X-ElasticEmail-ApiKey` 请求头中。密钥需要具备所选资源的读取权限，不会访问记录内保存的外部 URL。

默认资源及顺序为 `campaigns`、`contacts`、`events`、`files`、`inboundroute`、`lists`、`segments`、`statistics`、`templates`。`resources` 必须非空且无重复。除入站路由和统计外，其余七类使用原生 `limit`/`offset` 数组分页。原始满页即继续翻页，即使其中所有事件均被时间过滤；原始短页或空页结束当前资源。入站路由读取一个不分页数组；统计读取一个不分页报表对象。空路由数组不输出记录；合法的空统计对象仍是上游真实返回的报表，不是本地伪造记录。

仅事件按 `EventDate` 使用左闭右开区间 `[start_date, end_date)`。请求包含上界时刻，本地排除恰好等于上界的事件，同时保留区间内更细的亚秒时间。配置时间必须包含时区偏移且精确到整秒；省略上界时在枚举阶段一次性冻结。空事件窗口跳过事件，不跳过所选目录。目录全量读取，不按创建时间过滤。统计单独使用原生包含边界的 `from`/`to` 参数，`statistics_from` 默认取 `start_date`；统计下界晚于冻结上界时在请求前失败，不伪造空报表。统计边界相等时仍请求真实报表。

选择模板时必须显式指定 `scope_type = "Personal"` 或 `"Global"`，默认选择全部九类资源时同样需要配置。请求使用所配置的原生 `scopeType`。

## 输出

| 字段 | 类型 | 描述 |
| --- | --- | --- |
| resource | STRING | 原生资源名。 |
| id | STRING | 原生标识元数据，可为空。 |
| record_time | STRING | 事件 EventDate 转为 UTC，其余资源为空。 |
| record | STRING | 完整原生 JSON，保留嵌套、空值及数字精度；格式可能调整。 |

标识元数据：活动、分组和模板使用 `Name`；联系人使用 `Email`；文件使用 `FileName`；入站路由使用 `PublicId`；列表使用 `PublicListID`。活动 Name、联系人 Email 必须有效。可选标识缺失、null 或空白时输出 null。事件和统计的 id 为 null，交易或消息 ID 不能唯一标识单条事件；相同消息的多个事件及重复记录均保留。

## 配置

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `api_key` | string | 是 | `-` |
| `start_date` | string | 是 | `-` |
| `resources` | list | 否 | 按上述顺序的全部九类资源 |
| `end_date` | string | 否 | `-` |
| `scope_type` | string | 选择模板时必填 | `-` |
| `statistics_from` | string | 否 | `-` （使用 start_date） |
| `page_size` | int | 否 | `100` |
| `max_pages_per_resource` | int | 否 | `10000` |
| `max_rows_per_response` | int | 否 | `20000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |

`page_size` 为 1～1000，不限制不分页路由数组，也不会给统计接口添加分页。`max_pages_per_resource` 为 1～100000；`max_rows_per_response` 为 1～100000，独立限制包含被过滤事件在内的原始记录数。超限失败，不静默截断。`max_response_bytes` 分别限制传输和解压后的响应字节数，为 1024～67108864。

连接与单次请求超时为 100～300000 毫秒；操作总时限包含请求、重试等待、校验与摘要计算，不小于单次请求超时且不超过 600000 毫秒。`max_retries` 为 0～8 次额外尝试，可重试合适的传输故障及 HTTP 408/429/500/502/503/504。鉴权失败、重定向、成功响应格式错误和重放内容变化直接失败。重试等待受 `max_retry_delay_ms`（250～600000 毫秒）及总时限共同限制。错误诊断不包含密钥或上游错误响应正文。

可选 `tls_trust_certificate` 为单张内联 PEM 或 Base64 DER X.509 证书，最多 16384 字符，仅应用于当前 Source。域名校验始终开启，不修改全局信任和其他连接器。

## 恢复与限制

一个有效 reader 按资源顺序扫描，其余并行子任务空闲完成。状态保存资源序号、offset、已读页数、已发布行位置、冻结上界和完整原始页摘要。部分页恢复先校验完整响应，包括被过滤的事件，再输出未发布后缀。对象键顺序变化可接受，字段、数组顺序或内容变化会在后缀输出前失败。已提交的资源和分页进度不重读，终态恢复不发 HTTP 请求。

恢复要求 API key、有序资源列表、配置日期、统计下界、模板范围和页大小一致。更换密钥可能改变账户，因此纳入范围校验；状态不保存原始密钥、证书或记录。在线 offset 列表不是事务快照，读取间内容可能变化。不同批任务不共享增量水位；需显式安排时间窗口并按下游要求处理重叠。上游权限及保留期仍适用。本连接器仅实现读取方向。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  ElasticEmail {
    api_key = ${ELASTICEMAIL_API_KEY}
    resources = ["contacts", "events", "statistics", "templates"]
    scope_type = "Personal"
    start_date = "2026-11-01T00:00:00Z"
    end_date = "2026-11-15T00:00:00Z"
  }
}
sink { Console {} }
```

## 变更日志

<ChangeLog />
