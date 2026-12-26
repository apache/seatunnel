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

import ChangeLog from '../changelog/connector-http-docuseal.md';

# DocuSeal

## 描述

以有界批任务读取 DocuSeal 的签署请求、模板和签署人。每条输出行标明资源类型，并保留列表接口返回的完整 JSON 对象。

连接器按资源 ID 扫描，在本地应用左闭右开的更新时间窗口 `[start_date, end_date)`。即使当前页记录数不足或为空，只要 API 返回有效的数值续页 ID，就会继续读取。记录缺失 `updated_at` 或时间戳无效时，读取失败，因为无法判断该记录是否属于指定窗口。每种资源遵循服务端默认的列表范围，文档链接作为 JSON 元数据保留。

美国和欧盟云端 API 基地址分别为 `https://api.docuseal.com` 和 `https://api.docuseal.eu`。对提供这些列表接口的自托管部署，请配置带有 `/api` 路径的 HTTPS 基地址，并使用该部署颁发的 API 密钥。参见 [DocuSeal API 文档](https://www.docuseal.com/docs/api)和 [API 地址示例](https://www.docuseal.com/resources/automate-with-n8n)。

## 输出

| 字段 | 类型 | 说明 |
|------|------|------|
| resource | STRING | `submissions`、`templates` 或 `submitters`。 |
| id | BIGINT | 服务端返回的正整数记录 ID。 |
| updated_at | STRING | 转换为 UTC 的更新时间，保留可用的秒以下精度。 |
| record | STRING | 完整的原始 JSON 对象，保留嵌套字段、空值和数值。序列化格式可能变化。 |

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|--------|------|
| token | string | 是 | - | 通过 `X-Auth-Token` 请求头发送的 DocuSeal API 密钥。 |
| start_date | string | 是 | - | `updated_at` 的包含式下界。使用带时区偏移的 ISO 8601 时间戳。 |
| end_date | string | 否 | 扫描启动时间 | 排他式时间上界，扫描启动时固定。上下界相同时无输出。 |
| api_url | string | 否 | `https://api.docuseal.com` | HTTPS API 基地址，使用根路径或 `/api`。可配置端口。禁止包含用户信息、查询串和片段。 |
| resources | list | 否 | `[submissions, templates, submitters]` | 非空且不重复的资源列表，按配置顺序读取。 |
| page_size | int | 否 | 10 | 列表页大小，范围为 1 到 100。 |
| max_pages_per_resource | int | 否 | 10000 | 每个资源的请求页数上限，包含结束页。范围为 1 到 1,000,000。达到上限后若仍有续页，任务失败。 |
| max_response_bytes | int | 否 | 16777216 | 单个 HTTPS 响应的传输字节和解压字节上限，范围为 1,024 到 67,108,864。 |
| connect_timeout_ms | int | 否 | 10000 | TCP 连接超时，范围为 100 到 300,000 毫秒。 |
| request_timeout_ms | int | 否 | 30000 | 单次 HTTPS 请求的截止时长，范围为 100 到 300,000 毫秒。 |
| operation_timeout_ms | int | 否 | 120000 | 单次读取含重试的总时长，下限为请求超时，上限为 600,000 毫秒。 |
| max_retries | int | 否 | 3 | 可重试读取的额外尝试次数，范围为 0 到 8。 |
| max_retry_delay_ms | int | 否 | 60000 | 允许的重试等待上限，范围为 250 到 600,000 毫秒。 |
| tls_trust_certificate | string | 否 | JVM 信任库 | 为配置的部署指定内联 PEM 或 Base64 DER 格式的 X.509 信任证书。主机名校验始终启用。 |
| common-options |  | 否 |  | [Source 通用参数](../common-options/source-common-options.md)。 |

所选资源在一个 Source split 中读取。引擎 checkpoint 保存当前资源、续页 ID、固定的时间上界和页内行位置。恢复页内进度时，连接器会重新读取并校验该页，再输出剩余行。校验覆盖响应中的所有值，包括被过滤的记录，JSON 对象字段顺序可以变化。恢复要求 API 地址、密钥、资源顺序、页大小和日期配置一致。若重读发现该页发生变化，恢复失败。DocuSeal 中的并发更新可能影响扫描结果。后续独立运行的任务需自行指定新的更新时间窗口。

## 示例

```hocon
env {
  job.mode = "BATCH"
}
source {
  DocuSeal {
    token = ${DOCUSEAL_TOKEN}
    start_date = "2026-01-01T00:00:00Z"
    end_date = "2026-02-01T00:00:00Z"
    resources = ["submissions", "submitters"]
    page_size = 50
  }
}
sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
