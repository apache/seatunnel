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

import ChangeLog from '../changelog/connector-http-dropboxsign.md';

# DropboxSign

DropboxSign Source 批量读取签署请求或模板元数据。安装 `connector-http-dropboxsign`，并将 Source 并行度设为 1。

| 资源 | API 路径 | 记录标识 | 时间字段 |
| --- | --- | --- | --- |
| `signature_requests` | `/v3/signature_request/list` | `signature_request_id` | `created_at` |
| `templates` | `/v3/template/list` | `template_id` | `updated_at` |

连接器将 Dropbox Sign API 密钥作为 HTTP Basic 用户名，密码留空。请求发往
`https://api.hellosign.com`，校验主机名并拒绝重定向。

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `entity_id` | STRING | 原生资源标识 |
| `cursor_time` | BIGINT | 对应资源的 Unix 秒级时间 |
| `data` | STRING | 保留原生记录的紧凑 JSON |

文档、签署和详情 URL 作为 JSON 字段输出。Source 只读取两个列表接口，遇到 URL 字段时不会发起请求。

## 配置项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | string | 是 | | Dropbox Sign API 密钥 |
| `resource` | string | 是 | | `signature_requests` 或 `templates` |
| `start_date` | string | 是 | | ISO-8601 时间下界，包含边界 |
| `end_date` | string | 否 | 作业启动时间 | ISO-8601 时间上界，包含边界，最大为作业启动时间 |
| `page_size` | int | 否 | 20 | 请求页大小，范围 1 到 100 |
| `max_pages` | int | 否 | 10000 | 列表页总数上限，范围 1 到 100000 |
| `connect_timeout_ms` | int | 否 | 10000 | 每次尝试的 TCP 连接超时 |
| `read_timeout_ms` | int | 否 | 30000 | 每次尝试的套接字读取超时 |
| `request_deadline_ms` | int | 否 | 120000 | 单页请求的总时限，包含限流等待和重试 |
| `max_attempts` | int | 否 | 4 | 单页 GET 总尝试次数，范围 1 到 10 |
| `max_response_bytes` | int | 否 | 8388608 | 传输和解码后响应的独立字节上限 |
| `tls_trust_certificate` | string | 否 | | Worker 上可选 PEM 或 DER 信任锚文件的绝对路径 |

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DropboxSign {
    token = "${DROPBOX_SIGN_API_KEY}"
    resource = "signature_requests"
    start_date = "2025-01-01T00:00:00Z"
  }
}
sink {
  Console {}
}
```

## 过滤与恢复

签署请求先使用供应商提供的 UTC 日期搜索，再按精确时间边界过滤返回的创建时间。
Dropbox Sign 搜索索引可能存在延迟。模板会读取当前凭据可访问的全部页，并按 `updated_at` 筛选，
因此可以读到在 `start_date` 之前创建、后来更新的模板。

检查点冻结实际时间上界并保存页号和行偏移。恢复未完成的页时，Source 在继续发布前验证页面内容和续页信息。
恢复应维持相同的凭据、资源、日期与分页设置。列表可能在读取期间变化。参见
[Dropbox Sign 搜索文档](https://developers.hellosign.com/api/manual-reference-pages/search)
和 [认证文档](https://developers.hellosign.com/api/api-reference-authentication)。

## 变更日志

<ChangeLog />
