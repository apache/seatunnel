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

import ChangeLog from '../changelog/connector-http-commcare.md';

# CommCare

CommCare Source 读取一个 CommCare HQ 项目中指定应用的表单提交及关联病例。使用有界批模式，Source 并行度为 1。请求通过 HTTPS GET 发送，认证头为 `Authorization: ApiKey <username>:<token>`。密钥需具备 API Access 权限，应用发现需 Edit Apps 权限，读取表单和病例需 Edit Data 权限。 [CommCare API 概览](https://dimagi.atlassian.net/wiki/spaces/commcarepublic/pages/2279637003)

## 读取流程

1. 通过 `/a/{project_space}/api/application/v1/{app_id}/` 和 `extras=true` 读取指定的应用。遍历所有模块，以不同的 XML namespace 标识表单。同名但 namespace 不同的表单分别读取。重复 namespace 保留第一个可用名称。每个表单优先使用英文名称，其次按语言代码顺序选第一个非空译名。 [应用结构 API](https://commcare-hq.readthedocs.io/api/application-structure.html)
2. 通过 `/a/{project_space}/api/form/v1/` 读取表单提交。每次请求限定应用 ID 和一个 namespace，扫描期间保存时间窗内的表单 ID，用于筛选关联病例。 [表单列表 API](https://commcare-hq.readthedocs.io/api/list-forms.html)
3. 通过 `/a/{project_space}/api/case/v1/` 读取病例。病例的 `xform_ids` 只要包含一个当前扫描选中的表单 ID，就会输出该病例。配置 `resources = ["cases"]` 时仍需读取表单以建立关联。若没有命中时间窗的表单 ID，扫描直接结束。 [病例 API v1](https://commcare-hq.readthedocs.io/api/cases-v1.html)

## 输出

| 字段 | 类型 | 描述 |
| --- | --- | --- |
| `resource` | STRING | `forms` 或 `cases`。 |
| `record_id` | STRING | 服务端返回的表单或病例 ID。 |
| `app_id` | STRING | 本次扫描指定的应用 ID。 |
| `xmlns` | STRING | 表单的 XML namespace。病例行为空。 |
| `form_name` | STRING | 可用的表单名称。病例行为空。 |
| `indexed_on` | STRING | 统一为 UTC 的服务端索引时间。 |
| `payload` | STRING | JSON 格式的原始表单或病例记录，保留数组、嵌套字段和空值。 |

应用结构用于发现表单范围，输出表单和病例行。原始记录可能包含个人信息，附件地址作为原始字段保留。

## 配置项

| 名称 | 类型 | 默认值 | 描述 |
| --- | --- | --- | --- |
| `username` | String | 必填 | API 密钥所属的 CommCare HQ 用户名。 |
| `token` | String | 必填 | CommCare HQ API 密钥。 |
| `project_space` | String | 必填 | 项目标识，只允许小写英文字母、数字或连字符。 |
| `app_id` | String | 必填 | 用于发现和筛选表单的应用 ID。 |
| `start_date` | String | 必填 | RFC 3339 时间下界，包含边界，最多六位小数秒。 |
| `end_date` | String | 扫描开始时间 | RFC 3339 时间上界，不包含边界，最多六位小数秒。检查点恢复沿用原值。 |
| `resources` | List<String> | `["forms", "cases"]` | 选择表单、病例或两者。 |
| `endpoint` | String | `https://www.commcarehq.org` | CommCare HQ HTTPS 源地址，填主机和可选端口。 |
| `trust_certificate` | String | JVM 信任库 | 可选的 Worker 本地 X.509 PEM 文件。保持主机名校验。 |
| `form_page_size` | Integer | `500` | 表单请求页大小，1–1,000。 |
| `case_page_size` | Integer | `1000` | 病例请求页大小，1–5,000。 |
| `max_window_rows` | Integer | `10000` | 单个时间窗最多读取的行数，1–10,000，至少覆盖所选接口的一页。实际容量向下取整为对应页大小的整数倍。 |
| `max_form_ids` | Integer | `100000` | 用于病例匹配的最多表单 ID 数，1–250,000。 |
| `max_requests` | Integer | `10000` | 单次扫描的最多逻辑响应数，包含应用发现和时间窗划分，1–20,000。 |
| `max_attempts` | Integer | `4` | 每条读取请求的最多尝试次数，含首次，1–6。 |
| `min_request_interval_ms` | Integer | `100` | 上一次 HTTP 请求完成后到下一次请求的最短间隔，0–240,000 毫秒。 |
| `request_timeout_ms` | Integer | `30000` | 单个响应的期限，包含重试和解码，100–300,000 毫秒，并须超过最短间隔。 |
| `max_response_bytes` | Integer | `8388608` | 单个 JSON 响应解码后的字节上限，1,024–33,554,432。 |

## 时间窗和恢复

服务端按毫秒索引时间。连接器请求配置区间所覆盖的所有毫秒，再按原始记录时间核对精确到微秒的边界。若首个响应的记录总数超出分页窗口容量，就按毫秒边界划分时间窗。单个毫秒仍超容量，或已发送数据后当前窗口的总数超容量，扫描会明确报错。

每个时间窗通过服务端的下一页偏移量继续读取，包括短页。连接器会校验续页地址的源、项目、资源路径和固定的筛选条件。检查点保存时间窗、表单 namespace、偏移量、已提交表单 ID 的摘要和存有输出前缀的当前页指纹。恢复当前页时先核对指纹，再发出余下的行。独立扫描使用各自的时间窗和表单 ID，扫描期间服务端数据仍可能变更。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  CommCare {
    username = "user@example.com"
    token = "${COMMCARE_API_KEY}"
    project_space = "field-project"
    app_id = "your-app-id"
    start_date = "2026-11-01T00:00:00Z"
    end_date = "2026-11-02T00:00:00Z"
    resources = ["forms", "cases"]
  }
}
sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
