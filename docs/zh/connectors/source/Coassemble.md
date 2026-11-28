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

import ChangeLog from "../changelog/connector-http-coassemble.md";

# Coassemble

Coassemble Source 以有界批模式读取课程和学习进度。连接器连接全球版 `https://api.coassemble.com`。使用 Coassemble 签发的完整 `COASSEMBLE:<workspaceId>:<secret>` 作为工作区 API 密钥。工作区套餐需要具备所选接口的权限。密钥的测试或正式模式决定可见的学习进度。

## 参数

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | String | 是 | - | 完整 Authorization 值，包含 `COASSEMBLE:` 前缀。 |
| `resources` | 字符串列表 | 否 | [] | 可选择 `courses` 和 `trackings`。空列表读取两种资源。 |
| `include_deleted` | Boolean | 否 | false | 在课程发现和输出中包含已软删除的课程。 |
| `page_size` | Integer | 否 | 100 | 请求的每页记录数，范围 1–100。 |
| `max_pages_per_collection` | Integer | 否 | 10000 | 课程集合或单门课程进度的最大页请求数，含终止空页，范围 1–100000。 |
| `max_pages_per_scan` | Integer | 否 | 100000 | 本次任务最多确认的页数，范围 1–1000000。 |
| `connect_timeout_ms` | Integer | 否 | 10000 | TCP 连接超时，单位为毫秒，范围 100–300000。 |
| `request_timeout_ms` | Integer | 否 | 30000 | 单次 HTTPS 尝试的时间上限，单位为毫秒，范围 100–300000。 |
| `operation_timeout_ms` | Integer | 否 | 120000 | 读取一页的总时间上限，含等待和重试，至少为 `request_timeout_ms`，至多 600000 毫秒。 |
| `request_interval_ms` | Integer | 否 | 650 | 请求尝试之间的最短间隔，单位为毫秒，范围 0–60000。 |
| `max_retries` | Integer | 否 | 3 | 可重试读取的额外尝试次数，范围 0–8。 |
| `max_retry_delay_ms` | Integer | 否 | 60000 | 接受的最大服务端重试等待时间或本地退避时间，单位为毫秒，范围 250–600000。 |
| `max_response_bytes` | Integer | 否 | 8388608 | 解压前后的最大响应字节数，范围 256–16777216。 |
| `tls_trust_certificate` | String | 否 | - | 可选的连接器专用 PEM 或 base64 DER 格式 X.509 信任锚，继续进行 HTTPS 主机名验证。 |

## 资源与输出

| 资源 | 读取接口 | 范围 |
| --- | --- | --- |
| `courses` | GET `/api/v1/headless/courses` | 工作区密钥可见且满足删除筛选条件的课程。 |
| `trackings` | GET `/api/v1/headless/trackings` | 按可见课程的原生 ID 读取学习进度。 |

页码从零开始，读取至当前集合返回空数组。仅选择 `trackings` 时，连接器仍发现课程，只输出学习进度。进度接口无权限时任务会报告失败。多个 API 客户端共用同一密钥的配额。连接器控制本地请求间隔，收到限流响应时按 `Retry-After` 和服务端的配额重置时间等待。 [Coassemble API 限流规则](https://developers.coassemble.com/errors)

输出包含四个 STRING 字段。 `resource` 为资源名，`id` 为接口提供的原生数字 ID，`course_id` 为进度记录所属的课程 ID，在课程行中为空，`record` 为原生 JSON 对象。进度记录保留学习者、客户、日期、进度、尝试次数、得分等原始值。多个进度行可共享原生 ID，连接器仍保留各行。课程嵌套内容、数字精度和空值也会保留。

## 检查点恢复

一个工作区由一个活动 Reader 读取。检查点保留课程页、学习进度页与已输出的行位置。恢复会验证已读取的页面，以及该页面对应的课程页。重读页面有变化时，连接器会在输出剩余行之前报告失败。接口返回实时数据，跨请求可能观测到变化。

## 示例

```hocon
env {
  job.mode = "BATCH"
}
source {
  Coassemble {
    token = ${COASSEMBLE_AUTHORIZATION}
    resources = ["courses", "trackings"]
    result_table_name = "coassemble"
  }
}
sink {
  Console {
    source_table_name = "coassemble"
  }
}
```

<ChangeLog />
