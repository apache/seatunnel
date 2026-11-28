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

import ChangeLog from '../changelog/connector-http-copper.md';

# Copper

`Copper` Source 从 Copper Developer API 导出联系人、项目、公司或商机。使用并行度为 1 的有界批任务，每次选择一种资源。连接器向 `https://api.copper.com/developer_api/v1` 发起只读搜索请求。[Copper Developer API search pagination](https://developer.copper.com/introduction/pagination.html)

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `username` | string | 是 | - | Developer API 令牌所属用户的邮箱。 |
| `token` | string | 是 | - | Developer API 令牌。 |
| `resource` | string | 是 | - | 可选 `people`、`projects`、`companies` 或 `opportunities`。 |
| `minimum_created_date` | long | 否 | 0 | 创建时间下界，使用 Unix 秒，包含边界。范围为 0 至 253402300799。 |
| `maximum_created_date` | long | 否 | 任务初始化时间 | 创建时间上界，使用同一范围的 Unix 秒，包含边界。不得早于下界。 |
| `page_size` | int | 否 | 200 | 每页请求记录数，范围为 1 至 200。 |
| `max_pages` | int | 否 | 10000 | 接纳的搜索响应上限，包括切窗探测和空页，范围为 1 至 100,000。 |
| `connect_timeout_ms` | int | 否 | 10000 | TCP 连接超时，单位毫秒，范围为 1 至 120,000。 |
| `read_timeout_ms` | int | 否 | 30000 | Socket 读取超时，单位毫秒，范围为 1 至 300,000。 |
| `request_deadline_ms` | int | 否 | 60000 | 单次搜索及其重试的总时间预算，单位毫秒，范围为 1 至 300,000。 |
| `max_attempts` | int | 否 | 4 | 搜索尝试次数上限，范围为 1 至 10。 |
| `max_response_bytes` | int | 否 | 8388608 | 传输及解压后独立字节上限，范围为 1,024 至 33,554,432。 |
| `tls_trust_certificate` | string | 否 | JVM 信任配置 | 引擎 worker 上 PEM 或 DER 信任证书的绝对路径。始终核验主机名。 |

## 输出与恢复

输出列为 `entity_id`（BIGINT）、`date_created`（BIGINT Unix 秒）及 `data`（STRING）。JSON 保存完整响应记录，包括可空字段、嵌套属性与精确数值。

Source 初始化分片时冻结创建时间闭区间，按创建时间升序请求各页。短页或空页结束当前时间段。Copper 每个搜索过滤条件最多返回 100,000 条记录。若时间段的首页为满页且供应商估算达到上限，Source 在发布原时间段数据前先将其拆为两个连续的时间段再查询。若搜索仍触及上限，任务会明确失败。同一创建秒不能再拆分。

检查点保存冻结范围、待处理时间段、原始页偏移及摘要。恢复部分已发布的页时，会重新取得并校验该页，再跳过已保存的偏移。已完成的遍历恢复时不发出请求。Copper 数据可能在查询间变化，官方也未指定同一创建秒内的排序。若需要一致导出，请在任务期间保持数据稳定。

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Copper {
    username = ${COPPER_USER_EMAIL}
    token = ${COPPER_API_TOKEN}
    resource = "opportunities"
    minimum_created_date = 1704067200
    maximum_created_date = 1735689599
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
