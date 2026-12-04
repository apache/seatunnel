<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

import ChangeLog from '../changelog/connector-http-dremio.md';

# Dremio

`Dremio` Source 在 SeaTunnel 有界作业中读取访问令牌可见的顶层目录。源并行度为 1，每行对应一个原生目录项。支持 Dremio Software 及按项目读取的 Dremio Cloud API。 [Software 目录 API](https://docs.dremio.com/current/reference/api/catalog/) · [Cloud 目录 API](https://docs.dremio.com/dremio-cloud/api/catalog/)

| 部署类型 | 原生 GET 路径 | 鉴权 |
| --- | --- | --- |
| `SOFTWARE` | 配置的协调节点上的 `/api/v3/catalog` | 默认 `Bearer <token>`，配置 `auth_scheme = "LEGACY"` 时使用 `_dremio<token>`。 |
| `CLOUD` | `/v0/projects/{project_id}/catalog` | `Bearer <token>`。 |

配置原生 API 地址。对于 Dremio Cloud，选择 `CLOUD` 并提供项目 UUID。Web 门户地址和 API 地址分别配置。令牌必须有目录访问权限。Software 的旧式自包含请求头可用于供应商对应的认证令牌。 [Software 鉴权](https://docs.dremio.com/current/reference/api/#authentication) · [Cloud 鉴权](https://docs.dremio.com/dremio-cloud/api/#prerequisites)

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | 字符串 | 是 | | 不含请求头前缀的访问或认证令牌。 |
| `deployment` | 枚举 | 否 | `SOFTWARE` | `SOFTWARE` 或 `CLOUD`。 |
| `auth_scheme` | 枚举 | 否 | `BEARER` | `BEARER`，或 Software 的 `LEGACY`。 |
| `endpoint` | 字符串 | Software 必填 | Cloud 模式为 `https://api.dremio.cloud` | HTTPS 地址，不带路径、查询参数、片段或凭证。 |
| `project_id` | 字符串 | Cloud 必填 | | Dremio Cloud 项目 UUID。 |
| `trust_certificate` | 字符串 | 自定义 Cloud 地址必填 | | 内联 X.509 PEM 证书链。标准 Cloud 地址及未提供证书的 Software 地址使用 JVM 信任库。 |
| `max_attempts` | 整数 | 否 | `4` | 单次目录读取的最多 HTTP 尝试次数，包含初次请求，范围 1 至 6。 |
| `request_timeout_ms` | 整数 | 否 | `30000` | 整次读取时限，含重试和解码，范围 100 至 600000 毫秒。 |
| `max_response_bytes` | 整数 | 否 | `16777216` | 单个响应解码字节上限，范围 1024 至 33554432。 |

## 输出

| 列 | 类型 | 原生值 |
| --- | --- | --- |
| `id` | 字符串 | 目录实体 ID。 |
| `path` | 字符串数组 | 有序的原生目录路径分段。 |
| `type` | 字符串 | 实体类型。 |
| `container_type` | 字符串 | 供应商返回的容器类型，可为空。 |
| `tag` | 字符串 | 供应商返回的版本标签，可为空。 |
| `created_at` | 字符串 | 供应商返回的创建时间，可为空。 |
| `project_id` | 字符串 | Cloud 模式请求的项目 UUID，Software 模式为 null。 |
| `payload` | 字符串 | 完整的供应商目录实体 JSON。 |

连接器读取顶层目录响应，按供应商返回顺序输出 `data` 数组。空目录输出零行。完整验证单个响应，最多允许 50,000 个目录项。子目录递归、表数据和 SQL 作业不在读取范围。版本标签、响应中的权限字段、Unicode 路径和嵌套字段均保留在原生 JSON 中。

连接器验证 HTTPS 主机名，认证信息只发往已配置地址。对暂时性传输失败与 HTTP 408、429、500、502、503 和 504 有限次数重试，有效的 `Retry-After` 时间受同一总时限约束。成功状态下的截断或异常正文会终止读取。

检查点保存目录读取范围、已发出行数及完整有序数组指纹。部分发出后恢复时，先校验整个原生数组，再发剩余行。记录顺序或内容变化时需要重新扫描。终态恢复不会产生 HTTP 请求。恢复须保留原地址、鉴权、项目及大小限制。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Dremio {
    endpoint = "https://dremio.example.net"
    token = ${DREMIO_TOKEN}
    plugin_output = "dremio_catalog"
  }
}
sink {
  Console {
    plugin_input = "dremio_catalog"
  }
}
```

Cloud 项目可使用以下源配置，保留相同的作业环境和目标。

```hocon
source {
  Dremio {
    deployment = "CLOUD"
    project_id = "73fca69a-0385-4781-8320-342a5063e492"
    token = ${DREMIO_TOKEN}
    plugin_output = "dremio_catalog"
  }
}
```

<ChangeLog />
