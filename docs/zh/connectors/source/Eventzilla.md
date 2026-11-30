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

import ChangeLog from '../changelog/connector-http-eventzilla.md';

# Eventzilla

## 描述

使用原生x-api-key请求头，从固定 `https://www.eventzillaapi.net/api/v2/` 读取六类资源。只GET，凭据不进入URL，不访问返回记录中的URL，构造、枚举、reader初始化不额外探测账户。参见[官方API说明](https://developer.eventzilla.net/)。

| Resource | Path after /api/v2/ | Identity | Connector paging |
| --- | --- | --- | --- |
| events | events | numeric id | offset/limit |
| attendees | events/{event}/attendees | numeric id | Complete returned array |
| categories | categories | category string | Complete returned array |
| tickets | events/{event}/tickets | numeric id | Complete returned array |
| users | users | numeric id | offset/limit |
| transactions | events/{event}/transactions | transaction_ref string (fallback refno) | offset/limit |

默认全选，资源必须非空无重复，按表格固定顺序读取。选择参会人、票种、交易时自动发现events，未选事件只发现不输出。被选中时重复事件记录仍输出，但不同原生事件ID只展开一次子资源，不组合无关配置ID。tickets输出原生tickets数组，根级donation不是新增的可选资源。

当前分接口规范在events、users、活动交易明确列出offset/limit和分页元数据，连接器仅向这些接口发送分页参数。参会人、票种、分类规范只声明结果数组，连接器读取完整返回数组，不编造分页或按page_size截断。这是依据分接口契约的实现选择；概述中的泛化分页措辞不能代替真实账户验证。如这些数组意外携带元数据且仍声明更多，则明确失败，避免接受静默不完整结果；能证明整个数组已返回的元数据可接受。

## 输出

| 字段 | 类型 | 描述 |
| --- | --- | --- |
| resource | STRING | 资源族名称。 |
| event_id | STRING | 事件自身ID或发现的父事件，分类/用户为空。 |
| id | STRING | 精确原生数值ID、分类文本或交易引用。 |
| record | STRING | 完整原生JSON，保留嵌套、null和数值精度。 |

数值标识不经double，规范十进制字符串最多128字符，展开指数前检查精度和scale；父路径标识还须为规范整数。分类和交易引用须为最多4096字符的字符串，保留上游空字符串。交易优先使用transaction_ref，仅在该字段缺失时回退到refno；字段存在但无效时直接报错。不将id列视为唯一性保证，不按id或email去重。非null event_id归属必须与实际请求父事件一致，上下文列不覆盖原记录字段。

## 配置

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `api_key` | string | 是 | `-` |
| `resources` | list | 否 | `上述六类资源` |
| `page_size` | int | 否 | `100` |
| `max_pages_per_resource` | int | 否 | `10000` |
| `max_events` | int | 否 | `10000` |
| `max_rows_per_response` | int | 否 | `20000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |

key为非空可见ASCII，最多4096字符。page_size为连接器请求预算1～100，不声称是上游统一硬上限。max_pages_per_resource为每个分页资源/事件1～100000页，包含必要的最终探测。max_events为1～100000个不同事件ID；max_rows_per_response独立限制每个原始结果数组为1～100000条，全数组接口可超过page_size。发布第一条前校验整页记录、分页及发现上限，超限失败不截断。

非空pagination数组只能含一个对象，offset/limit/total须为整数；offset等于请求偏移，分页limit为正且不大于page_size，原始条数不超limit和剩余total。按实际返回条数推进，用total判断继续，避免服务端较小limit或短页跳过记录。空页仍声明更多时失败。缺失/null/空pagination沿用原始满页继续、短空页结束的规则。要求续页超过页预算时，在当前页发布前失败。所选记录完成发布后才提交该页事件发现。

max_response_bytes分别限制压缩传输体和解压体为1024～67108864字节。连接/单次请求超时100～300000毫秒，整页时限包括请求、重试、等待、解析和摘要，不小于单次超时且最多600000毫秒。额外重试0～8次，等待同时受max_retry_delay_ms（250～600000毫秒）及剩余时限限制。适当传输失败及408/429/500/502/503/504可重试，鉴权失败、重定向、成功坏响应不盲重试。诊断不含凭据、上游正文或底层异常。

可选信任锚为单张内联PEM或Base64 DER X.509证书，最多16384字符，只作用当前Source，保留域名验证且不改全局信任。

## 恢复与限制

一个有效reader读取资源及真实父事件，其余并行任务空闲完成。状态保存范围摘要、资源/父序号、实际offset/页数、发布行号、有界事件ID及完整原始响应摘要，不保存key、原始记录或证书。分配/快照深复制事件列表。部分恢复先核对完整响应，包括未输出根字段及分页，再发后缀；对象键重排允许，内容或数组顺序变化拒绝。已提交发现、父切换和偏移不重读，终态零HTTP。

恢复要求同key、资源集合和page_size。在线集合不是事务快照，不提供跨任务共享水位。账户权限、服务可用性、未文档化分页行为及真实账户互操作仍须外部验证，已编写fixture不等于运行验收。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  Eventzilla {
    api_key = ${EVENTZILLA_API_KEY}
    resources = ["events", "attendees", "tickets", "transactions"]
    page_size = 100
  }
}
sink { Console {} }
```

## 变更日志

<ChangeLog />
