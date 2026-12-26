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

import ChangeLog from '../changelog/connector-http-countercyclical.md';

# Countercyclical

`Countercyclical` Source 导出工作区 API 密钥可访问的投资项目或备忘录。使用并行度为 1 的有界批任务。每个作业从 `https://api.countercyclical.io` 读取选定的一种 v1 资源。[投资项目 API](https://docs.countercyclical.io/developers/endpoints-catalog/investments.md) [备忘录 API](https://docs.countercyclical.io/developers/endpoints-catalog/memos.md)

## 参数

| 参数 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `token` | string | - | 必填。使用 `X-API-Key` 请求头发送的工作区 API 密钥。 |
| `resource` | string | - | 必填。可选 `investments` 或 `memos`。 |
| `page_size` | int | 100 | 每页请求的记录数，范围为 1 至 200。 |
| `max_pages` | int | 10000 | 页数上限，包括用于结束读取的空页。范围为 1 至 100000。 |
| `connect_timeout_ms` | int | 10000 | TCP 连接超时，范围为 1 至 120000 毫秒。 |
| `read_timeout_ms` | int | 30000 | Socket 读取超时，范围为 1 至 300000 毫秒。 |
| `request_deadline_ms` | int | 60000 | 一页请求及重试的总时间预算，范围为 1 至 300000 毫秒。 |
| `max_attempts` | int | 4 | GET 尝试次数上限，包括首次请求。范围为 1 至 10。 |
| `max_response_bytes` | int | 8388608 | 传输与解压后的独立响应体上限，范围为 1024 至 33554432 字节。 |
| `tls_trust_certificate` | string | JVM | Worker 上 PEM 或 DER 信任证书的绝对路径。 |

## 输出与恢复

两个输出列均为字符串。`entity_id` 为原始非空 ID，`data` 为完整 JSON 对象，保留财务数值精度、嵌套属性、null 和可选字段。备注正文中的标记仅作为数据处理。

Source 从第 1 页开始，直到服务返回空数组。服务端可能缩小实际页大小，返回的条数少于请求值仍继续读取。近期页重复或相邻页 ID 重叠会使任务明确失败。工作区数据可能在两次请求间发生变化，页码不提供工作区一致性快照。

检查点保存原始页偏移和摘要。恢复时先验证已保存的页及记录顺序，再跳过已发布行。已完成分片恢复时不发送请求。重试在总请求预算内遵守 Retry-After 和官方文档定义的绝对限流重置时间。[限流文档](https://docs.countercyclical.io/developers/rate-limiting.md)

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Countercyclical {
    token = ${COUNTERCYCLICAL_API_KEY}
    resource = "investments"
    page_size = 100
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
