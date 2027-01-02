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

import ChangeLog from '../changelog/connector-http-configcat.md';

# ConfigCat

`ConfigCat` Source 使用公共管理 API 凭据，从 `https://api.configcat.com` 读取管理元数据。每个有界批作业选择一个资源，并行度设为 1。 [管理 API 文档](https://configcat.com/docs/api/reference/configcat-public-management-api/)

| 资源 | 范围 | 标识字段 |
| --- | --- | --- |
| `organizations` | 凭据有权访问的组织。 | `organizationId` |
| `organization_members` | 各已发现组织的用户列表。 | `userId` |
| `products` | 凭据有权访问的产品。 | `productId` |
| `tags` | 各已发现产品的标签列表。 | `tagId` |
| `environments` | 各已发现产品的环境列表。 | `environmentId` |

每个数组作为一个不分页的集合读取。读取器按 API 返回顺序遍历父集合，并为每条子记录输出父标识。空集合是有效结果。单个响应受配置的字节数限制，也最多包含 100,000 行和 500,000 个 JSON token。

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `username` | string | 是 | - | ConfigCat 公共管理 API 用户名。 |
| `password` | string | 是 | - | ConfigCat 公共管理 API 密码。 |
| `resource` | string | 是 | - | 上表中的单个资源。 |
| `max_collections` | int | 否 | 10000 | 包括父集合和空集合在内的最大读取集合数，范围 1 至 100,000。 |
| `connect_timeout_ms` | int | 否 | 10000 | TCP 连接超时（毫秒），范围 1 至 120,000。 |
| `read_timeout_ms` | int | 否 | 30000 | 套接字读取超时（毫秒），范围 1 至 300,000。 |
| `request_deadline_ms` | int | 否 | 60000 | 一次集合请求和重试共享的总时限，范围 1 至 300,000 毫秒。 |
| `max_attempts` | int | 否 | 4 | 一次 GET 的最大尝试次数，包含首次，范围 1 至 10。 |
| `max_response_bytes` | int | 否 | 8388608 | 压缩和解压分别适用的响应大小限制，范围 1,024 至 33,554,432 字节。 |
| `tls_trust_certificate` | string | 否 | JVM 信任库 | 引擎工作节点上 PEM 或 DER 信任证书的绝对路径。始终验证主机名。 |

## 输出与恢复

三个输出列均为字符串。`entity_id` 对应表中标识字段，数字类型的标签 ID 在该列输出精确十进制字符串。`parent_id` 对子记录输出发现的组织或产品 ID，对顶层记录输出 SQL null。`data` 保存接口返回的完整 JSON 对象，保留嵌套属性、可选值，以及不同父集合内重复使用的标识。

检查点保存各活动集合的原始位置和摘要。恢复子集合时先读取并验证父集合，再验证相应的子集合。只有验证通过后才跳过已发布的行。集合变化或父资源不可访问时，作业会失败。ConfigCat 中的集合可能在两次请求间变化。

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  ConfigCat {
    username = ${CONFIGCAT_USERNAME}
    password = ${CONFIGCAT_PASSWORD}
    resource = "tags"
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
