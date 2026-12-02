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

import ChangeLog from '../changelog/connector-http-eventbrite.md';

# Eventbrite

## 描述

使用个人令牌的 `Authorization: Bearer` 请求头，从固定 `https://www.eventbriteapi.com/v3/` 读取十四类资源。只发送 GET，凭据不进入 URL，不访问记录中返回的外部链接。构造 Source、枚举及初始化 reader 时不额外探测账户。参见[官方 API 说明](https://www.eventbrite.com/platform/new/api)。

| Resource | Native path after /v3/ | Identity | Time predicate |
| --- | --- | --- | --- |
| organizations | users/me/organizations/ | id | created |
| events | organizations/{org}/events/ | id | changed |
| attendees | events/{event}/attendees/ | id | changed |
| categories | categories/ | id | - |
| formats | formats/ | id | - |
| orders | organizations/{org}/orders/ | id | changed |
| organizations_members | organizations/{org}/members/ | user_id | - |
| organizations_roles | organizations/{org}/roles/ | id | - |
| default_questions | events/{event}/canned_questions/ | id | - |
| custom_questions | events/{event}/questions/ | id | - |
| ticket_buyer_settings | events/{event}/ticket_buyer_settings/ | null | - |
| ticket_classes | events/{event}/ticket_classes/ | id | - |
| available_ticket_classes | events/{event}/ticket_classes/for_sale/ | optional id | - |
| venues | organizations/{org}/venues/ | id | - |

默认全选，resources 必须非空且无重复。组织所属资源自动发现组织，活动所属资源还会发现各组织的活动。发现过程读取完整父列表，独立于输出时间窗口，因此较早创建的活动不会遮蔽近期修改的参会人。重复父记录被选中时仍输出，但同一归属关系只展开子资源一次。max_subjects 限制不同组织及组织/活动组合的总数。默认问题请求额外发送官方要求的 include_all=true。

## 时间窗口与输出

start_date 和显式 end_date 必须为 UTC 整秒字符串，例如 `2024-02-29T00:00:00Z`。结束早于开始时报错，相等则无带日期输出。省略结束时间时在枚举时固定整秒上界，恢复后保持原值。四类带日期资源按 [start_date, end_date) 半开区间输出。组织 created 无时区时按 UTC 解释，其他响应时间要求时区偏移；保留响应小数秒精度。只对参会人和订单发送原生 changed_since，不编造结束时间 API 参数。其余目录/设置始终全读，即使窗口为空；只选择带日期资源且窗口为空时零 HTTP。

| 字段 | 类型 | 描述 |
| --- | --- | --- |
| resource | STRING | 资源族名称。 |
| organization_id | STRING | 组织自身 ID 或发现得到的父组织，全局目录为空。 |
| event_id | STRING | 活动自身/父活动 ID，或订单中存在的 event_id，其余为空。 |
| id | STRING | 原生标识，设置及可售票种允许为空。 |
| record_time | STRING | 所选带日期资源的 UTC 时间，其余为空。 |
| record | STRING | 完整原生 JSON，保留嵌套、空值和数值精度。 |

字符串标识非空白且最多4096字符；父路径ID仅允许1～256位ASCII字母、数字、下划线和连字符。购票人设置是单个根对象，不虚构ID。可售票种缺失、null或空白ID输出null，非文本ID报错。独立上下文列不覆盖原记录字段；已知归属字段必须与请求父资源一致。

## 配置

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `private_token` | string | 是 | `-` |
| `start_date` | string | 是 | `-` |
| `resources` | list | 否 | `上述十四类资源` |
| `end_date` | string | 否 | `枚举时固定时间` |
| `page_size` | int | 否 | `50` |
| `max_pages_per_resource` | int | 否 | `10000` |
| `max_rows_per_response` | int | 否 | `20000` |
| `max_subjects` | int | 否 | `10000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |

个人令牌为非空可见ASCII，最多4096字符。page_size 为连接器预算1～200，仅发给官方列出该参数的组织活动列表，不声称是上游所有接口的硬上限，其余接口不编造此参数。max_pages_per_resource 为每个资源/父对象1～100000页，包含最终探测。max_rows_per_response 对每个原始响应独立限制1～100000条。max_subjects 为不同组织和组织/活动组合总数1～100000。超限在该页发布前失败，不截断数据。

原生 pagination.has_more_items 为继续依据，false 时即使还有 continuation 也结束；true 时要求非空可见ASCII游标，最多4096字符，保留字符编码为单个查询值。短页或空页遇true仍继续。重复游标摘要、错误的可选数值分页元数据会失败。继续将超过页预算时，在该页输出前报错。设置接口不分页。

max_response_bytes 分别限制传输压缩体和解压体为1024～67108864字节。连接/单次请求超时100～300000毫秒，整页时限包括重试、等待、解析和摘要，不小于单次超时且最多600000毫秒。额外重试0～8次，适当传输失败及HTTP 408/429/500/502/503/504同时受整页时限和 max_retry_delay_ms（250～600000毫秒）限制。鉴权失败、重定向、成功坏响应不盲重试。诊断不包含凭据、上游正文和底层异常。可选信任锚为单张内联PEM或Base64 DER X.509证书，最多16384字符，仅用于本Source，保留域名校验且不改全局信任。

## 恢复与限制

一个有效reader读取资源及发现的父对象，其余并行任务空闲完成。状态保存固定上界、资源/父序号、有界父ID列表、游标/页数、已提交游标摘要、发布行号及完整原始响应摘要，不保存凭据、原始记录和证书，但保留当前不透明分页游标。该页所选记录发布结束才提交父发现，分配及快照深复制列表和游标历史。

部分页恢复先验证全部原始记录及分页，再发布剩余后缀。允许对象键重排；已输出、未输出、时间窗口外记录、数组顺序或分页变化都会失败，避免恢复位置悄然漂移。已提交的发现/父切换/游标不重放，终态恢复零HTTP。恢复要求凭据、资源选择顺序、起始时间、显式/省略结束时间方式及page_size一致。在线集合不是事务快照，此批Source不提供跨任务增量水位。账户权限和服务可用性取决于上游；真实账户互操作和运行行为仍需独立验证，不能由已编写的容器fixture代替。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  Eventbrite {
    private_token = ${EVENTBRITE_PRIVATE_TOKEN}
    start_date = "2024-02-29T00:00:00Z"
    end_date = "2024-03-01T00:00:00Z"
    resources = ["events", "attendees", "orders"]
  }
}
sink { Console {} }
```

## 变更日志

<ChangeLog />
