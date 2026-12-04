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
import ChangeLog from '../changelog/connector-http-ding-connect.md';

# DingConnect

`DingConnect` Source 在有界作业中读取 Ding Connect API 的八种目录资源，源并行度设为 1。在 Ding Connect 的开发者设置中创建 API 密钥，通过 `token` 提供。连接器通过 HTTPS 在原生 `api_key` 请求头中发送密钥。[Ding Connect 鉴权](https://www.dingconnect.com/Api/Description#authentication)

## 资源

| 资源 | 原生 GET 路径 | 记录 ID |
| --- | --- | --- |
| `countries` | `/api/V1/GetCountries` | `CountryIso` |
| `currencies` | `/api/V1/GetCurrencies` | `CurrencyIso` |
| `regions` | `/api/V1/GetRegions` | 包含 `CountryIso` 和 `RegionCode` 的紧凑 JSON 数组。 |
| `products` | `/api/V1/GetProducts` | `SkuCode` |
| `providers` | `/api/V1/GetProviders` | `ProviderCode` |
| `error_code_descriptions` | `/api/V1/GetErrorCodeDescriptions` | `Code` |
| `promotions` | `/api/V1/GetPromotions` | 递归排序对象键后，对完整 JSON 记录计算的 SHA-256。 |
| `product_descriptions` | `/api/V1/GetProductDescriptions` | 包含 `LocalizationKey` 和 `LanguageCode` 的紧凑 JSON 数组。 |

每个资源返回一个不分页的 `Items` 数组。连接器按供应商返回顺序输出完整 JSON 记录。单个响应最多包含 50,000 条记录，并受解压后大小限制。`ResultCode` 为 1 或 2 时可返回记录，代码 2 会记录资源名称和警告状态。[Ding Connect API 方法](https://www.dingconnect.com/Api) · [响应约定](https://www.dingconnect.com/Api/Description#responses)

促销资源根据记录的 `EndUtc` 在本地筛选，`start_date` 和 `end_date` 都包含在范围内。筛选只适用于 Ding Connect 当前返回的记录，供应商未返回的历史记录无法通过日期补齐。省略 `end_date` 时使用首次扫描开始的时间。需要读取尚未过期的促销时，可提供未来的截止时间。恢复时沿用原扫描的截止时间。新作业可指定新的日期范围，并按业务需要在目标端处理重叠记录。

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | 字符串 | 是 | | Ding Connect API 密钥。 |
| `resources` | 字符串列表 | 否 | 表中全部八种资源，按表中顺序 | 要读取的资源名称，支持指定顺序的非空子集。 |
| `correlation_id` | 字符串 | 否 | | 可选的 `X-Correlation-Id` 请求头，最多 256 个 ASCII 字符。 |
| `start_date` | 字符串 | 读取促销时必填 | | 促销到期时间下界，包含该时刻。采用包含秒及 UTC 或数字偏移的 RFC 3339 格式。 |
| `end_date` | 字符串 | 否 | 首次扫描时间 | 促销到期时间上界，包含该时刻。格式与 `start_date` 相同。 |
| `endpoint` | 字符串 | 否 | `https://api.dingconnect.com` | HTTPS 源地址，不含路径、查询参数、片段或凭证。 |
| `trust_certificate` | 字符串 | 使用自定义地址时必填 | | 自定义 HTTPS 地址使用的内联 X.509 PEM 证书或证书链。默认地址使用系统信任库。 |
| `max_attempts` | 整数 | 否 | `4` | 每个资源最多请求次数，包含初次请求，范围 1 至 6。 |
| `min_request_interval_ms` | 整数 | 否 | `100` | 一次 HTTP 尝试结束后，同一读取任务内两次请求的最小间隔，范围 0 至 240000 毫秒。 |
| `request_timeout_ms` | 整数 | 否 | `30000` | 单个资源的处理时限，包括重试和响应解码，范围 100 至 600000 毫秒，且须大于 `min_request_interval_ms`。 |
| `max_response_bytes` | 整数 | 否 | `16777216` | 解压后的响应字节数上限，范围 1024 至 33554432。 |

客户端验证 TLS 主机名，只向配置的地址发送请求。在同一时限内，可重试收到响应之前的 I/O 失败，以及供应商允许重试的 HTTP 429 和 503。重试采用有界退避，并遵守有效的 `Retry-After` 秒数或 HTTP 日期。429 缺少重试时间时会失败，500 会直接终止读取。供应商按方法计算配额，重复运行同一账户的作业时请留出间隔。[响应约定和方法限额](https://www.dingconnect.com/Api/Description)

## 输出与恢复

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `resource` | 字符串 | 资源名称。 |
| `record_id` | 字符串 | 上表对应的记录 ID。相同 ID 的记录仍会输出。 |
| `end_utc` | 字符串 | 促销到期时间，统一转换为 UTC。其他资源为 null。 |
| `payload` | 字符串 | 完整的供应商 JSON 记录，保留原始键名、嵌套数据、空值和数值精度。 |

检查点保存当前资源、促销截止时间及该资源已输出的记录数。资源只输出一部分时，恢复阶段会先核对完整返回数组的指纹，再输出余下记录。记录顺序和字段值参与校验，JSON 对象键的顺序不影响校验。从已完成一个资源的检查点恢复会从下一个资源开始，终态恢复不会再发送请求。如果部分输出的资源内容已经改变，作业会明确报错。恢复须沿用原 API 密钥及目录读取配置，更新密钥或更换日期范围时应启动新作业。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  DingConnect {
    token = ${DING_CONNECT_TOKEN}
    resources = ["countries", "products", "promotions"]
    start_date = "2026-10-01T00:00:00Z"
    end_date = "2026-10-31T23:59:59Z"
    plugin_output = "ding_catalog"
  }
}
sink {
  Console {
    plugin_input = ["ding_catalog"]
  }
}
```

## 变更日志

<ChangeLog />
