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

import ChangeLog from '../changelog/connector-http-coda.md';

# Coda

`Coda` Source 从 `https://coda.io/apis/v1` 读取 Superhuman Docs（原 Coda）。每个有界批作业选择一个资源，并行度为 1。文档列表包含令牌用户有权访问且曾打开过的文档。实际可见资源由令牌范围和用户权限决定。 [API 文档](https://coda.io/developers/apis/v1)

## 资源

| 资源 | 范围 |
| --- | --- |
| `docs` | API 可见的文档。 |
| `categories` | 可用的文档分类。 |
| `permissions` | 各文档的访问控制条目。 |
| `pages` | 各文档的页面。 |
| `tables` | 文档表列表返回的表和视图。 |
| `formulas` | 各文档的命名公式。 |
| `controls` | 各文档的控件。 |
| `rows` | 按文档和发现的表读取行。 |
| `content` | 按文档和发现的页面读取纯文本内容元素。 |

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | string | 是 | - | Coda API Bearer 令牌。 |
| `resource` | string | 是 | - | 上表中的单个资源。 |
| `row_value_format` | string | 否 | API 默认 | 仅用于 `rows`。可选 `simple`、`simpleWithArrays` 或 `rich`，缺省沿用 API 的 `simple` 格式。 |
| `page_size` | int | 否 | API 默认 | 首请求页大小，范围 1 至 1,000。`docs` 和 `content` 分别限制为 100 和 500。`categories` 不发分页参数。 |
| `max_pages` | int | 否 | 10000 | 发现父级和读取数据时共用的总页数上限，范围 1 至 100,000。 |
| `connect_timeout_ms` | int | 否 | 10000 | 连接超时（毫秒），范围 1 至 120,000。 |
| `read_timeout_ms` | int | 否 | 30000 | 套接字读取超时（毫秒），范围 1 至 300,000。 |
| `request_deadline_ms` | int | 否 | 60000 | 一次 GET 和所有重试共享的时限，范围 1 至 300,000 毫秒。 |
| `max_attempts` | int | 否 | 4 | 一次可重试 GET 的尝试次数，范围 1 至 10。 |
| `max_response_bytes` | int | 否 | 8388608 | 分别限制压缩和解压的数据，范围 1,024 至 33,554,432 字节。 |
| `tls_trust_certificate` | string | 否 | JVM 信任库 | 引擎工作节点上可选的 PEM 或 DER 信任证书绝对路径。始终验证主机名。 |

## 输出与恢复

五个输出列均为字符串。`entity_id` 为资源 ID 或分类名称。标准内容元素带有原生 ID。如果旧或不完整的负载缺少 ID，则输出 SQL null，并保留该元素的位置和重复记录。`doc_id`、`table_id` 和 `page_id` 记录适用的父范围。`data` 保存接口返回的完整 JSON 对象，保留以列 ID 为键的单元格值及内嵌内容。页面和记录链接作为负载字段保留。连接器仅请求已支持的 API 路径。

读取嵌套资源时，先发现文档，再读取文档内的表或页面。续页限定在同一 API 集合，请求只发送不透明 token。服务端可以返回少于所请求页大小的记录。内容可能重复，不同父范围内的资源 ID 也可能相同。

检查点为每个活动范围保存有序页面摘要和下一个原始行位置。恢复时先验证保存的父页，再派生子范围。保存的页面或读取范围变化时，连接器会在重放前明确失败。API 可能读取稍早的文档快照，文档也可能在运行期间变为不可访问。检查点恢复依赖服务端仍能返回相关数据。发现后的资源若被删除或不可访问，作业会失败。

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Coda {
    token = ${CODA_TOKEN}
    resource = "rows"
    row_value_format = "rich"
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
