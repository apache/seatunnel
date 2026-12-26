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
import ChangeLog from '../changelog/connector-http-easypost.md';

# EasyPost

`EasyPost` Source 在 SeaTunnel Zeta 有界作业中读取 EasyPost v2 的九种资源，源并行度为 1。通过 `token` 提供 API 密钥。HTTPS Basic 鉴权使用密钥作为用户名，密码为空。连接器只发送 GET 请求。 [EasyPost 鉴权](https://docs.easypost.com/docs/authentication)

## 资源

需要读取的资源必须逐项选择。测试密钥只能读取测试数据，无法访问仅限生产密钥的接口。读取实际发货人列表需要账户具备 End Shipper API 权限。

| 资源 | GET 路径，前缀为 `/v2` | 响应和分页 | 本地时间字段 |
|---|---|---|---|
| `batches` | `/batches` | `batches`，`before_id` | `updated_at` |
| `addresses` | `/addresses` | `addresses`，`before_id` | — |
| `trackers` | `/trackers` | `trackers`，`before_id` | `updated_at` |
| `metadata_carriers` | `/metadata/carriers` | `carriers`，单次列表 | — |
| `end_shippers` | `/end_shippers` | `end_shippers`，`after_id` | — |
| `webhooks` | `/webhooks` | `webhooks`，单次列表 | `created_at` |
| `users_children` | `/users/children` | `children`，`after_id`，需要生产密钥 | `created_at` |
| `carrier_accounts` | `/carrier_accounts` | 根数组，需要生产密钥 | 有值时使用 `updated_at` |
| `api_keys` | `/api_keys` | 根账号及子账号树，需要生产密钥 | — |

分页从原始结果的最后一条记录继续，直到 API 返回 `has_more=false`。如果空页声明还有下一页、记录与前一页重叠或近期游标重复，作业将报错。时间区间在本地按表中的字段筛选，包含起止时刻。没有更新时间的承运商账号仍会输出，此时 `record_time` 为 null。不带时间筛选字段的资源仍返回可见的全部记录。EasyPost 的列表默认范围、权限和保留策略仍然生效，例如批次和追踪器默认只返回最近一个月创建的对象。本地 `updated_at` 筛选无法扩大服务端创建时间的查询范围。 [分页](https://docs.easypost.com/docs/pagination)、[批次](https://docs.easypost.com/docs/batches)、[追踪器](https://docs.easypost.com/docs/trackers)、[实际发货人](https://docs.easypost.com/docs/endshippers)、[子账号](https://docs.easypost.com/docs/users/child-users)

输出包含四个字符串字段。`resource` 为资源名，`record_id` 为供应商 ID（`metadata_carriers` 使用承运商名称），`record_time` 为所选时间字段转换到 UTC 后的值或 null，`payload` 为 JSON 字符串。JSON 保留原始数值精度。

### 管理资源输出

默认保留以下字段。

| 资源 | 默认输出字段 |
|---|---|
| `webhooks` | `id`、`object`、`mode`、`created_at`、`disabled_at` 和 `url_origin`。地址仅保留协议、主机名和可选端口。 |
| `users_children` | `id`、`object`、`parent_id`、`name`、`phone_number`、`verified`、`created_at` |
| `carrier_accounts` | `id`、`object`、`type`、`description`、`reference`、`readable`、`billing_type`、`clone`、`created_at`、`updated_at` |
| `api_keys` | 每个账号一行，包含 `id`、`parent_id` 和 `keys`。每个密钥仅保留 `id`、`object`、`mode`、`active`、`created_at`。根账号的 `parent_id` 为 null。 |

设置 `include_sensitive_fields = true` 会输出已选择管理资源的完整原生 JSON。`api_keys` 在此模式下按根账号 ID 输出一行，保留完整账号树。此模式可能**明文输出有效 API 密钥、承运商密码和 Webhook 认证信息**。请使用具备相应访问控制和保留策略的下游。源不会请求 Webhook 地址。 [Webhook](https://docs.easypost.com/docs/webhooks)、[承运商账号](https://docs.easypost.com/docs/carrier-accounts)、[API 密钥](https://docs.easypost.com/docs/api-keys)

## 参数

| 参数 | 类型 | 是否必填 | 默认值 | 说明 |
|---|---|---|---|---|
| `token` | 字符串 | 是 | — | EasyPost API 密钥 |
| `resources` | 字符串列表 | 是 | — | 从资源表按顺序选择，至少选择一项且不可重复 |
| `include_sensitive_fields` | 布尔值 | 否 | `false` | 选中至少一种管理资源时，启用完整字段导出 |
| `start_date` | 字符串 | 选择带时间筛选的资源时必填 | — | 本地时间下界，包含此时间。RFC 3339 格式，需显式偏移，小数秒最多 9 位 |
| `end_date` | 字符串 | 否 | 扫描创建时间 | 本地时间上界，包含此时间。创建 split 时固定 |
| `endpoint` | 字符串 | 否 | `https://api.easypost.com` | HTTPS 源站，不含基础路径、查询串、片段或凭据 |
| `trust_certificate` | 字符串 | 自定义源站必填 | — | 自定义源站的内联 X.509 PEM，最多 64 KiB。官方源站使用系统信任。 |
| `page_size` | 整数 | 否 | `10` | 分页接口的请求条数，范围 1 到 100 |
| `max_requests` | 整数 | 否 | `10000` | 所有资源的逻辑列表请求上限，范围 1 到 100000 |
| `max_attempts` | 整数 | 否 | `4` | 单个逻辑列表请求的尝试次数，含首次，范围 1 到 6 |
| `min_request_interval_ms` | 整数 | 否 | `200` | 同一源任务两次请求尝试间的最短间隔，范围 0 到 240000 毫秒 |
| `request_timeout_ms` | 整数 | 否 | `30000` | 逻辑请求的总时限，包括间隔、重试和解码。范围 100 到 600000 毫秒且须大于最短间隔 |
| `max_response_bytes` | 整数 | 否 | `16777216` | 解码后的响应字节上限，范围 1024 到 33554432 |

时间参数仅适用于包含时间字段的资源选择，必须包含显式偏移。接口须返回 UTF-8 JSON。支持 gzip，字节上限在解压后生效。单次不分页列表最多 50,000 行。密钥清单最多 50,000 个密钥，根账号以下最多 16 层。对 HTTP 429 和部分瞬时错误，在时限内重试并遵循有效的 `Retry-After`。间隔按当前源任务控制。同一密钥被多个作业或客户端共享时，各任务不会共享限流状态。 [限流](https://docs.easypost.com/guides/rate-limiting-guide)

## 检查点恢复

已分配的 split 保存资源位置、原生游标和固定的日期上界。若页面只发布了一部分，split 还保存已发布行数和响应指纹。恢复时先校验有效页面，再发布剩余行。检查点不保存密钥或原始响应内容。已完成的 split 恢复时无需再次请求。资源顺序、日期、凭据范围、源站和管理资源导出模式须保持一致。EasyPost 列表在作业运行期间可能变化。本地时间筛选和检查点恢复不提供一致性快照或跨作业水位，也无法读取供应商列表范围外的历史更新。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  EasyPost {
    token = ${?EASYPOST_API_KEY}
    resources = ["batches", "trackers", "metadata_carriers"]
    start_date = "2026-01-01T00:00:00Z"
    end_date = "2026-01-02T00:00:00Z"
  }
}
sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
