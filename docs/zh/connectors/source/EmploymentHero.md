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

import ChangeLog from '../changelog/connector-http-employmenthero.md';

# EmploymentHero

## 描述

通过固定 `api.employmenthero.com` 读取十类原生 v1 资源：`organisations`、`employees`、`leave_requests`、`employee_certifications`、`pay_details`、`teams`、`policies`、`certifications`、`custom_fields`、`employee_custom_fields`。默认全部选择；`resources` 必须非空且不重复。

先通过原生列表发现组织、员工及真实归属，不把互不相关的组织和员工 ID 做笛卡尔积。按组织→员工→上述其余所选资源的依赖顺序读取。未选中的组织/员工只贡献有界的发现 ID，不输出记录。员工认证、薪酬历史和员工自定义字段使用员工实际所属组织。薪酬接口是分页历史列表，不是单个当前工资对象。保留记录内 URL 但不访问。只发资源 GET 和 OAuth 续期 POST，不修改 HR 数据。

完整保留 JSON、嵌套、空值和数值精度。执行有界全量扫描，没有日期谓词或跨任务增量水位。上游权限与订阅条件仍适用；子资源拒绝访问时失败，不静默跳过。原生契约见[组织](https://developer.employmenthero.com/api-references/organisation/get-organisations)、[员工](https://developer.employmenthero.com/api-references/employee/get-employees)和[薪酬历史](https://developer.employmenthero.com/api-references/pay-detail)。

## 鉴权

先按官方 [OAuth 流程](https://developer.employmenthero.com/api-references/authentication) 完成用户授权，初始授权需满足 PKCE，获得 refresh token 种子。本连接器负责续期，不执行交互式登录。固定 token 域名为 `oauth.employmenthero.com`：grant_type、refresh_token 放查询参数，client_id、client_secret 放 URL 编码表单正文，不使用 Basic。数据请求仅向 API 域名携带 Bearer。

reader 根据返回过期时间缓存 access token，并保留本次返回的最新 refresh token 用于后续续期。官方明确同一 refresh token 可复用，因此恢复可从原配置种子重新续期，令牌不进入断点。若该上游保证改变或种子被撤销，需要重新授权。一次数据 401 最多强制续期一次。只有明确的 token 限流可重试续期；未知 POST 结果或无效 token 响应直接失败。

自身诊断不输出 token URL、凭据、上游错误正文及底层异常原因。配置与基础设施访问日志仍需保护凭据，尤其原生查询参数中的 refresh token。

可选 `organisation_ids` 限制组织输出及所有组织级后续读取；`employee_ids` 在这些组织内限制员工输出及员工子资源。每项接受至多 100000 个不重复 UUID，空列表表示全部。对已校验的原生记录作本地选择，不改变原生分页，因此整页被排除仍继续翻页。选择条件纳入恢复范围。

## 输出

| 字段 | 类型 | 描述 |
| --- | --- | --- |
| resource | STRING | 原生资源名。 |
| organisation_id | STRING | 真实所属组织 UUID；组织记录使用自身 id。 |
| employee_id | STRING | 员工及员工级子资源的员工 UUID，其余为空。 |
| id | STRING | 必须有效的原生记录 UUID，保留上游返回写法。 |
| record | STRING | 完整原生 JSON；格式可能调整。 |

## 配置

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `client_id` | string | 是 | `-` |
| `client_secret` | string | 是 | `-` |
| `refresh_token` | string | 是 | `-` |
| `resources` | list | 否 | `上述十类资源` |
| `organisation_ids` | list | 否 | `[]`（全部可访问组织） |
| `employee_ids` | list | 否 | `[]`（全部发现员工） |
| `page_size` | int | 否 | `20` |
| `max_pages_per_resource` | int | 否 | `10000` |
| `max_subjects` | int | 否 | `10000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |

凭据必须是非空可见 ASCII，最多 4096 字符。`page_size` 为 1～100，使用官方单数 `item_per_page`，`page_index` 从 1 开始。响应必须包含 data.items 及整数 page_index/item_per_page/total_items/total_pages。页号/页大小不匹配、负总量、非法零页、超页和缺元数据均在该页输出前失败。根据 total_pages 翻页，不用中间短页/空页判断结束。

`max_pages_per_resource` 为每个资源/父对象限制 1～100000 页，返回总页数超过预算时失败。`max_subjects` 为 1～100000，限制发现并保存的不同组织 ID 与组织/员工对的合计数量。重复父记录被选择时仍输出，但不重复展开子资源。整页输出前核对发现上界，超限失败不截断。`max_response_bytes` 独立限制传输及解压后的字节数，为 1024～67108864。

连接/单次请求超时为 100～300000 毫秒；整页时限包含 token 续期、等待、读取、校验和摘要，不小于单次超时且最多 600000 毫秒。`max_retries` 为 0～8 次额外尝试，可重试适当传输错误及数据 HTTP 408/429/500/502/503/504。等待同时受整页时限及 `max_retry_delay_ms`（250～600000 毫秒）限制。重定向和成功响应格式错误不盲重试。

可选信任锚为单张内联 PEM 或 Base64 DER X.509 证书，最多 16384 字符，仅作用当前 Source。两个固定域名均保留域名校验，不修改全局信任。

## 恢复与限制

一个有效 reader 顺序读取依赖图，其余并行子任务空闲完成。状态保留组织/员工 UUID 关系、资源/父位置、数值页号/页数、已发布行数和完整页摘要，不包含记录、URL、access/refresh token、client_secret 或证书。该页选中记录完全发布后才合入发现 ID。部分页恢复校验包括元数据和未选发现记录的原始全页，再发布后缀及提交发现变更。对象键重排可接受，内容、数组顺序或元数据变化会失败。

已提交的发现、父切换、分页不重读，终态恢复零 token/API 请求。恢复要求应用 ID、配置 refresh token 种子、资源选择、页大小一致；同一应用 client_secret 可轮换。状态规模受发现上限约束，分配和快照各持独立副本。

在线列表不是事务快照；token 仅能读取已授权组织，SSO 场景尤其需要相应授权。本项只覆盖上述读取，不代表写接口或增量 CDC。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  EmploymentHero {
    client_id = ${EMPLOYMENTHERO_CLIENT_ID}
    client_secret = ${EMPLOYMENTHERO_CLIENT_SECRET}
    refresh_token = ${EMPLOYMENTHERO_REFRESH_TOKEN}
    resources = ["employees", "pay_details", "employee_custom_fields"]
    page_size = 20
  }
}
sink { Console {} }
```

## 变更日志

<ChangeLog />
