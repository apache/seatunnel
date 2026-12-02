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

import ChangeLog from '../changelog/connector-http-everhour.md';

# Everhour

## 描述

从固定 `https://api.everhour.com` 使用原生X-Api-Key头读取六类资源。只GET，凭据不进入URL，不访问返回记录中的URL，构造、枚举、reader初始化不额外探测账户。当前[官方文档](https://developers.everhour.com/introduction)明确了[逐接口分页](https://developers.everhour.com/pagination)及[两端包含日期](https://developers.everhour.com/dates-and-timezones)。

| Resource | Native path | Identity | Paging |
| --- | --- | --- | --- |
| projects | /projects | string id | page/limit |
| tasks | /projects/{project}/tasks | string id | page/limit |
| time_records | /projects/{project}/time | numeric id | page/limit |
| clients | /clients | numeric id | Complete returned array |
| time | /team/time | numeric id | page/limit |
| users | /team/users | numeric id | Complete returned array; limit omitted |

默认全选，因此默认选择必须提供工时日期范围。资源必须非空且无重复，按表格固定顺序读取。任务及项目工时自动完整发现projects，未选项目只发现不输出；重复项目被选中时仍输出，但不同原生ID只展开一次子读取。共享任务跨项目重复及同一工时在全局/项目资源中的重复均保留真实上下文，不错误合并。

保留as:、ev:等原生平台前缀，编码为单一路径分段。父标识为最多512字符的非空白有效UTF-8字符串，拒绝斜杠、反斜杠、控制字符和点路径段。返回的任务projects关系或项目工时task.projects关系存在时必须包含实际请求父项目，上下文不覆盖原记录。

## 显式工时范围

选择time或time_records时，必须同时提供YYYY-MM-DD格式start_date、end_date，原生from/to两端都包含。相等表示读取一天；倒置、非法日期或不完整日期对在HTTP前失败。纯目录可省略两者，但任填一个都要求完整合法日期对。

这避免/team/time省略日期只返回当天的默认行为，不把当天数据冒充历史覆盖。两类工时响应date必须为有效日期且在配置包含区间内，否则整页失败。其他原生日期时间字段保留在record，不做时区转换。

## 输出

| 字段 | 类型 | 描述 |
| --- | --- | --- |
| resource | STRING | 资源族名称。 |
| project_id | STRING | 项目自身ID或发现的父项目，全局目录/工时为空。 |
| id | STRING | 精确原生字符串或规范数值标识。 |
| record | STRING | 完整JSON，保留嵌套、null、原生秒数及数值精度。 |

字符串记录ID非空白且最多4096字符。数值ID不经double，指数展开前检查精度/scale，规范字符串最多128字符。不按ID去重，不转换原生工时或金额单位。

## 配置

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `api_key` | string | 是 | `-` |
| `resources` | list | 否 | `上述六类资源` |
| `start_date` | string | 选择工时资源时 | `-` |
| `end_date` | string | 选择工时资源时 | `-` |
| `page_size` | int | 否 | `100` |
| `max_pages_per_resource` | int | 否 | `10000` |
| `max_projects` | int | 否 | `10000` |
| `max_rows_per_response` | int | 否 | `20000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |

key为非空可见ASCII，最多4096字符。page_size是连接器请求预算1～100，不声称为上游统一硬上限，只作用于四类分页资源。页码从1开始，裸数组无分页头、信封或总量；原始满页继续，短/空页结束。客户无分页，用户接口只列可选limit而没有page，因此不发送限量参数，读取完整返回目录；目录可超过page_size，不截断。

max_pages_per_resource为每个分页资源/项目1～100000页，包含必要的最后空页探测；满页要求续页而将超预算时，在该页发布前失败。max_projects为1～100000个不同项目ID，max_rows_per_response独立限制每个原始数组1～100000条。发布首条前完成整页身份、日期、归属及发现检查，超限失败不截断。

max_response_bytes分别限制压缩传输体及解压体为1024～67108864字节。连接/单次请求超时100～300000毫秒，整页时限包括尝试、重试、等待、解析和摘要，不小于单次超时且最多600000毫秒。额外重试0～8次，等待受max_retry_delay_ms（250～600000毫秒）及剩余时限限制。适当传输错误及408/429/500/502/503/504可重试，鉴权错误、重定向、成功坏响应不盲重试。诊断不含key、上游正文或底层异常。

可选信任锚为单张内联PEM或Base64 DER X.509证书，最多16384字符，仅作用当前Source，保留域名验证且不改全局信任。

## 恢复与限制

一个有效reader读取资源/项目，其余并行任务空闲完成。读取器在已接收的记录之间释放检查点锁。状态保存绑定key、规范资源集合、page_size及显式日期的范围摘要、资源/父序号、已提交满页数、发布行数、有界项目ID及完整裸数组摘要，不保存key、原始记录或证书。分配和快照深复制列表，整页所选记录发布结束才提交项目发现。

部分恢复先验证整个数组再发布后缀。允许对象键重排，记录内容、数组顺序或页长度变化失败。已提交发现、父切换、页码不重读，终态零HTTP。在线数据不是事务快照，不提供跨任务共享增量水位。账户访问、服务可用性和真实账户互操作仍需外部验证，已编写fixture不等于运行验收。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  Everhour {
    api_key = ${EVERHOUR_API_KEY}
    resources = ["projects", "tasks", "time_records", "time"]
    start_date = "2024-02-01"
    end_date = "2024-02-29"
    page_size = 100
  }
}
sink { Console {} }
```

## 变更日志

<ChangeLog />
