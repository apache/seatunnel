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

import ChangeLog from '../changelog/connector-http-deputy.md';

# Deputy

在 SeaTunnel Zeta 批作业中使用 `Deputy` 从一个 Deputy 安装实例读取已授权的记录。通过 SeaTunnel 插件安装脚本安装 `connector-http-deputy`。

## 资源

| 资源 | 原生操作 | 读取范围 |
| --- | --- | --- |
| `locations` | `POST /api/v1/resource/Company/QUERY` | Resource API 地点 |
| `employees` | `GET /api/v1/supervise/employee` | 主管视角的员工列表 |
| `award_lists` | `GET /api/v1/payroll/listAwardsLibrary` | 可用的薪酬规则 |
| `departments` | `POST /api/v1/resource/OperationalUnit/QUERY` | Resource API 部门 |
| `timesheets` | `GET /api/v1/my/timesheets` | 认证用户的工时表 |
| `tasks` | `GET /api/v1/my/tasks` | 认证用户的任务 |
| `news_feed` | `GET /api/v1/my/memo` | 认证用户的消息流 |
| `addresses` | `POST /api/v1/resource/Address/QUERY` | Resource API 地址 |
| `categories` | `POST /api/v1/resource/Category/QUERY` | Resource API 类别 |
| `comments` | `POST /api/v1/resource/Comment/QUERY` | Resource API 评论 |
| `company_periods` | `POST /api/v1/resource/CompanyPeriod/QUERY` | Resource API 公司周期 |
| `employee_agreements` | `POST /api/v1/resource/EmployeeAgreement/QUERY` | Resource API 员工协议 |
| `employee` | `POST /api/v1/resource/Employee/QUERY` | Resource API 员工记录 |

输出包含 `resource`、`id`、`record` 三个 STRING 字段。薪酬规则的 ID 取原生 `AwardCode`，其他资源使用原生整数 `Id` 的十进制文本。`record` 保留完整原生 JSON 对象，包括嵌套字段、空值和高精度数字。

## Source 选项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `base_url` | String | 是 | — | 安装实例的 HTTPS 根地址，格式为 `https://<install>.<region>.deputy.com`。 |
| `token` | String | 是 | — | Deputy 永久令牌或外部签发的 OAuth 访问令牌。 |
| `resources` | Array[String] | 否 | 按表中顺序读取全部 | 非空资源列表，按指定顺序读取且名称不得重复。 |
| `page_size` | Integer | 否 | 500 | Resource API 单次查询请求条数，范围 1 至 500。 |
| `max_pages_per_resource` | Integer | 否 | 10000 | 单资源最多查询次数，包含标记结束的空页查询，范围 1 至 1000000。 |
| `max_response_bytes` | Integer | 否 | 16777216 | 传输和解压后分别执行的字节限制，范围 1024 至 67108864。 |
| `connect_timeout_ms` | Integer | 否 | 10000 | TCP 连接超时，范围 100 至 300000 毫秒。 |
| `request_timeout_ms` | Integer | 否 | 30000 | 单次 HTTPS 请求时限，范围 100 至 300000 毫秒。 |
| `operation_timeout_ms` | Integer | 否 | 120000 | 单页含重试的时限，范围从 `request_timeout_ms` 至 600000 毫秒。 |
| `max_retries` | Integer | 否 | 3 | 可重试读取失败后的额外尝试次数，范围 0 至 8。 |
| `max_retry_delay_ms` | Integer | 否 | 60000 | 允许的最大退避时长，范围 250 至 600000 毫秒。 |
| `tls_trust_certificate` | String | 否 | — | 可选的源端专用 PEM 或 Base64 DER X.509 信任锚。连接器仍校验证书主机名。 |

## 认证与读取范围

通过部署环境的密钥机制提供有权读取所选资源的令牌。个人资源按认证用户权限和范围读取。主管视角的员工与 Resource API 员工记录是独立的资源。连接器向指定的 HTTPS 安装实例发出请求，收到重定向时会失败。

八个 Resource API 资源按数字 ID 升序读取，每个非空页之后继续查询，直到返回空数组。五个直接 GET 资源各发送一次请求。这些接口没有文档化的续页机制。若返回量达到 API 公布的 500 条上限，连接器在输出该响应中的记录前失败。个人资源继续使用原生接口提供的范围和时间边界。

## 检查点

恢复时使用已保存的资源、ID 翻页位置和已发送行数。页内检查点会重读该页，并在继续输出前核对整页指纹。终态检查点恢复后无需访问服务端。恢复要求相同的令牌、安装实例、资源顺序和页大小。轮换令牌后请启动新扫描。

Deputy 数据可能在请求之间发生变化，扫描期间没有全租户快照。恢复时当前页内容发生变化会导致失败。HTTP 429 等可重试的读取失败在预算内重试，有效的 `Retry-After` 会作为等待时长的下限。

## 示例

```hocon
env {
  job.mode = "BATCH"
}

source = [
  Deputy {
    base_url = "https://example.au.deputy.com"
    token = ${DEPUTY_TOKEN}
    resources = ["locations", "employees", "timesheets"]
    result_table_name = "deputy_records"
  }
]

sink = [
  Console {
    source_table_name = "deputy_records"
  }
]
```

[Deputy API 入门](https://developer.deputy.com/docs/the-hello-world-of-deputy) · [Deputy Resource API](https://developer.deputy.com/docs/resource-api-objects)

<ChangeLog />
