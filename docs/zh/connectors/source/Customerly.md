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
import ChangeLog from '../changelog/connector-http-customerly.md';

# Customerly

Customerly Source 通过 REST API v2 读取潜在客户和注册用户，以有界任务运行，Source 并行度为 1。请使用具备联系人列表和详情读取权限的项目令牌。连接器通过 HTTPS `Authorization: Bearer` 请求头发送令牌。 [Customerly 鉴权](https://customerly.readme.io/reference/intro-to-the-customerly-api)

## 资源

| 资源 | 列表请求 | 详情请求 |
| --- | --- | --- |
| `leads` | `GET /v2/contacts?role=lead` | `GET /v2/contacts/{contact_id}` |
| `users` | `GET /v2/contacts?role=user` | `GET /v2/contacts/{contact_id}` |

连接器按原生内部 ID 升序读取列表，沿供应商返回的数字偏移量翻页，直到响应包含 `"cursor": null`。每个联系人会额外发起一次详情请求，核对 ID 和角色后才输出完整资料。详情不存在或读取权限被拒绝时任务会失败，因为此时无法确认资料及其是否符合筛选条件。Customerly 已公告 v1 将于 2026 年 12 月 31 日退役。 [联系人列表](https://customerly.readme.io/reference/get_officialcustomerly_apipublic_v2_contacts_contacts_listcontacts) · [联系人详情](https://customerly.readme.io/reference/get_officialcustomerly_apipublic_v2_contacts_contacts_getcontact) · [v1 退役公告](https://www.customerly.io/changelog/rest-api-v1-retirement-december-2026/)

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | string | 是 | | Customerly 项目访问令牌。 |
| `resources` | list of strings | 否 | `["leads", "users"]` | 要读取的资源及顺序，至少选择一种。 |
| `start_datetime` | string | 否 | | 含边界的 `last_update` 起点，使用原生格式 `yyyy-MM-dd HH:mm:ss`。 |
| `page_size` | integer | 否 | `50` | 列表每页请求的联系人数量，范围 1–100。 |
| `max_requests` | integer | 否 | `100000` | 一次扫描的逻辑列表和详情请求总上限，范围 1–1000000。 |
| `max_attempts` | integer | 否 | `4` | 单次 HTTP 读取的尝试次数上限，包含首次请求，范围 1–6。 |
| `min_request_interval_ms` | integer | 否 | `100` | 每次 HTTP 尝试完成后的最短等待时间，范围 0–240000。 |
| `request_timeout_ms` | integer | 否 | `30000` | 单次列表或详情响应的总时限，包含等待、重试与解码，范围 100–300000，且须大于 `min_request_interval_ms`。 |
| `max_response_bytes` | integer | 否 | `8388608` | 单个解码后响应的字节上限，范围 1024–33554432。 |
| `endpoint` | string | 否 | `https://api.customerly.io` | HTTPS 源地址，仅包含协议、主机和可选端口。 |
| `trust_certificate` | string | 条件必填 | | 使用自定义 `endpoint` 时必填，值为 Worker 本地的 X.509 PEM 文件路径。默认地址使用 JVM 信任库。 |

## 输出

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `resource` | string | `leads` 或 `users`。 |
| `contact_id` | string | Customerly 内部整数 ID，以十进制字符串保留精度。 |
| `last_update` | nullable string | 详情中的原生修改日期与时间。 |
| `payload` | string | 完整详情 JSON，保留自定义属性、标签、嵌套值和显式 null。 |

设置 `start_datetime` 后，连接器仍会遍历已选资源的列表和详情。原生修改时间达到起点的记录会输出，修改时间缺失或为 null 的记录也会输出，以免遗漏未知修改时间的联系人。比较使用原生日期时间，无时区转换。定期任务应显式传入起点，处理边界时间戳带来的重复记录。

检查点保留资源角色、供应商偏移量和已经处理的详情序号。从页内恢复时，先重读列表并校验指纹，再读取剩余详情。重试和指纹校验请求不计入逻辑请求上限。偏移量分页读取的是实时集合，联系人删除、新增或角色变化可能移动分页边界。需要稳定导出时，请选择联系人归属稳定的时间段。发现已恢复页面发生变化或分页成员重叠时，任务会失败。

连接器校验 TLS 主机名、禁用重定向，并限制解码后 JSON 的字节数与嵌套深度。瞬时读取错误会在原始截止时间内重试，并遵守 `Retry-After`。读取成功的资料输出为插入记录。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Customerly {
    token = ${CUSTOMERLY_TOKEN}
    resources = ["leads", "users"]
    start_datetime = "2026-01-01 00:00:00"
    plugin_output = "customerly_contacts"
  }
}
sink {
  Console {
    plugin_input = "customerly_contacts"
  }
}
```

## 变更日志

<ChangeLog />
