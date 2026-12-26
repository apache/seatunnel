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

import ChangeLog from '../changelog/connector-http-commercetools.md';

# commercetools

`Commercetools` Source 在单并行度的有界批作业中读取一个项目中的一个集合。

| 资源 | 默认 OAuth 权限 |
| --- | --- |
| `customers` | `view_customers:<project_key>` |
| `discount_codes` | `view_discount_codes:<project_key>` |
| `orders` | `view_orders:<project_key>` |
| `payments` | `view_payments:<project_key>` |
| `products` | `view_products:<project_key>` |

## 区域和 OAuth 权限

支持 `us-central1.gcp`、`us-east-2.aws`、`europe-west1.gcp`、`eu-central-1.aws` 和 `australia-southeast1.gcp`。旧配置也可将短区域和云平台分别填写为 `region`、`host`。连接器使用同一区域的授权与 API 主机，以客户端凭据获取有时限的令牌。令牌只发给该区域的 API。 [API 授权](https://docs.commercetools.com/api/authorization)

OAuth 客户端可使用上表所列的默认读取权限。如果已有客户端使用其他受支持权限，`scope` 可接受同一项目的 `manage_project`，或选用折扣码的 `view_orders` 和已发布产品的 `view_published_products`。后者可能限制返回范围。修改权限会改变检查点的读取范围。

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `resource` | string | 是 | - | 上表中的单个资源。 |
| `region` | string | 是 | - | 下文所列的项目区域。 |
| `host` | string | 否 | - | 原配置中的云平台，为 `gcp` 或 `aws`，且必须与区域匹配。 |
| `project_key` | string | 是 | - | 要查询的项目键。 |
| `client_id` | string | 是 | - | 项目的 OAuth 客户端 ID。 |
| `client_secret` | string | 是 | - | 仅发给对应区域授权服务的 OAuth 客户端密钥。 |
| `scope` | string | 否 | 资源读取权限 | 可选的同项目权限，请参见下文 OAuth 权限说明。 |
| `start_date` | string | 是 | - | `lastModifiedAt` 的包含下界。 |
| `end_date` | string | 否 | 首次读取时间 | `lastModifiedAt` 的包含上界。 |
| `page_size` | int | 否 | 500 | 每页请求的记录数，范围 1 至 500。 |
| `max_pages` | int | 否 | 10000 | 允许接受的查询页面数，范围 1 至 100,000。 |
| `connect_timeout_ms` | int | 否 | 10000 | TCP 连接超时（毫秒），范围 1 至 120,000。 |
| `read_timeout_ms` | int | 否 | 30000 | 套接字读取超时（毫秒），范围 1 至 300,000。 |
| `request_deadline_ms` | int | 否 | 60000 | 单页请求含授权和重试的共享时限，范围 1 至 300,000 毫秒。 |
| `max_attempts` | int | 否 | 4 | 单次查询或单次获取令牌的尝试次数，包含首次，范围 1 至 10。 |
| `max_response_bytes` | int | 否 | 8388608 | 压缩和解压分别适用的响应体限制，范围 1,024 至 33,554,432 字节。 |
| `tls_trust_certificate` | string | 否 | JVM 信任库 | 引擎工作节点上 PEM 或 DER 信任证书的绝对路径。始终验证主机名。 |

## 输出与恢复

输出三列字符串。`entity_id` 为资源 ID，`last_modified_at` 为标准化的 UTC 时间，`data` 保存服务端返回的完整记录。资源版本及 `centAmount`、`fractionDigits`、`preciseAmount` 等金额表示在 JSON 中保留。

时间参数接受按 UTC 午夜解释的日历日期，或精度不超过毫秒的 ISO 偏移时间戳。区间包含上下界。省略 `end_date` 时，首次读取冻结上界。读取器在该区间内按 ID 升序查询，从每个满页的最后一个 ID 之后继续，因此相同更新时间的记录仍可连续读取，也不受 API 偏移量上限影响。 [分页](https://docs.commercetools.com/api/general-concepts#iterate-over-all-elements)

检查点保存冻结上界、当前页之前的 ID 游标及下一原始行位置。恢复时重新授权，并在跳过已保存行之前验证部分已读页的摘要。服务端数据变更或删除可能改变后续查询结果，也可能使重放验证失败。

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Commercetools {
    region = "europe-west1.gcp"
    project_key = "sample-shop"
    client_id = ${COMMERCETOOLS_CLIENT_ID}
    client_secret = ${COMMERCETOOLS_CLIENT_SECRET}
    resource = "orders"
    start_date = "2026-01-01"
    end_date = "2026-02-01T00:00:00Z"
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
