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

import ChangeLog from '../changelog/connector-http-dwolla.md';

# Dwolla

## 描述

读取 Dwolla 客户、客户资金来源、事件、交换合作伙伴和业务分类目录。连接器使用 HAL 列表接口，保留每条记录的完整 JSON。业务分类记录保留其中的行业分类。

客户、资金来源、事件和交换合作伙伴使用左闭右开的本地创建时间窗口 `[start_date, end_date)`。读取资金来源时会遍历不同创建时间的客户，因为较早创建的客户也可能新增资金来源。业务分类始终全量读取，上下界相等时也会读取。需要参与时间过滤的记录缺失创建时间时，读取失败。

Dwolla 保留 30 天的事件。任务只能读取保留期内可见的事件。参见 [Dwolla API 文档](https://developers.dwolla.com/api-reference)和[事件接口规范](https://github.com/Dwolla/dwolla-openapi/blob/607e27de881aacf06c3e3a7dd267952cc10504da/specs/resources/events/listEvents.yml)。

## 输出

| 字段 | 类型 | 说明 |
|------|------|------|
| resource | STRING | 所选资源名称。 |
| id | STRING | 服务端资源 ID。 |
| customer_id | STRING | 资金来源所属的客户 ID。其他资源为空。 |
| created_at | STRING | 转换为 ISO 8601 UTC 的创建时间。业务分类为空。 |
| record | STRING | 包含嵌套字段和值的完整 JSON 记录。序列化格式可能变化。 |

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|--------|------|
| access_key | string | 是 | - | 对应环境的 Dwolla 应用密钥标识。 |
| secret_key | string | 是 | - | 用于 OAuth 客户端凭证鉴权的 Dwolla 应用密钥。 |
| environment | string | 否 | `production` | `production` 使用 `api.dwolla.com`，`sandbox` 使用 `api-sandbox.dwolla.com`。 |
| start_date | string | 是 | - | 创建时间的包含式下界，使用带时区偏移的 ISO 8601 时间戳。 |
| end_date | string | 否 | 扫描启动时间 | 创建时间的排他式上界，扫描启动时固定。 |
| resources | list | 否 | `[customers, funding_sources, events, exchange_partners, business-classifications]` | 非空且不重复的资源列表，按配置顺序读取。 |
| page_size | int | 否 | 25 | 客户和事件的请求页大小，范围为 1 到 200。 |
| max_pages_per_resource | int | 否 | 10000 | 每个资源或客户分区的请求页数上限，范围为 1 到 10,000。 |
| max_customer_partitions | int | 否 | 100000 | 读取资金来源时可遍历的客户数量上限，范围为 1 到 1,000,000。 |
| max_rows_per_response | int | 否 | 20000 | 单次响应的最大记录数，范围为 1 到 100,000。 |
| max_response_bytes | int | 否 | 16777216 | 单次 HTTPS 响应的传输字节和解压字节上限，范围为 1,024 到 67,108,864。 |
| connect_timeout_ms | int | 否 | 10000 | TCP 连接超时，范围为 100 到 300,000 毫秒。 |
| request_timeout_ms | int | 否 | 30000 | 单次 HTTPS 尝试的截止时长，范围为 100 到 300,000 毫秒。 |
| operation_timeout_ms | int | 否 | 120000 | 读取含令牌获取和重试的总时长，下限为请求超时，上限为 600,000 毫秒。 |
| max_retries | int | 否 | 3 | 可重试请求的额外尝试次数，范围为 0 到 8。 |
| max_retry_delay_ms | int | 否 | 60000 | 允许的重试等待上限，范围为 250 到 600,000 毫秒。 |
| tls_trust_certificate | string | 否 | JVM 信任库 | 可选内联 PEM 或 Base64 DER 格式 X.509 信任证书。主机名校验始终启用。 |
| common-options |  | 否 |  | [Source 通用参数](../common-options/source-common-options.md)。 |

连接器通过 OAuth 客户端凭证获取和续期应用访问令牌。资源操作均为只读，续页请求限于同一环境、资源和客户分区。

连接器使用一个有界 Source split。checkpoint 保存固定的时间范围、HAL 分页位置和客户分区位置。恢复时会验证部分消费的页面和资金来源的父级客户页，然后输出剩余记录。恢复要求应用密钥标识、环境、页大小、资源顺序和日期配置一致。同一应用密钥标识对应的密钥可以轮换。扫描期间服务端列表可能变化。每个独立任务需自行设置时间窗口。

## 示例

```hocon
env {
  job.mode = "BATCH"
}
source {
  Dwolla {
    environment = "sandbox"
    access_key = ${DWOLLA_ACCESS_KEY}
    secret_key = ${DWOLLA_SECRET_KEY}
    start_date = "2026-11-01T00:00:00Z"
    end_date = "2026-11-15T00:00:00Z"
    resources = ["customers", "funding_sources", "events"]
  }
}
sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
