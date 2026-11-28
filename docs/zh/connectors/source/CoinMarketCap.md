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

import ChangeLog from "../changelog/connector-http-coinmarketcap.md";

# CoinMarketCap

CoinMarketCap Source 以有界批模式读取加密资产分类、清单、报价、法币和交易所元数据。连接器通过 `X-CMC_PRO_API_KEY` 访问 `pro-api.coinmarketcap.com` 的 Pro API。历史覆盖范围及请求额度取决于账户套餐。 [CoinMarketCap Pro API](https://coinmarketcap.com/api/documentation/pro-api-reference)

## 参数

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | String | 是 | - | CoinMarketCap Pro API 密钥。 |
| `data_type` | String | 否 | latest | 为清单与报价选择 `latest` 或 `historical`。 |
| `resources` | 字符串列表 | 否 | [] | 选择 `categories`、`listing`、`quotes`、`fiat` 和 `exchange`，空列表选中全部五种。 |
| `symbols` | 字符串列表 | 读取报价时 | [] | 报价查询代码，取值 1 至 100 个，忽略大小写。 |
| `convert_symbols` | 字符串列表 | 否 | [] | 清单与报价的换算币种，最多三个。空列表使用 API 默认币种。 |
| `snapshot_date` | String | 读历史清单时 | - | 已结束的 UTC 快照日期，格式 `YYYY-MM-DD`。 |
| `quotes_time_start` | String | 否 | - | 历史报价起点，ISO 8601 格式，需含 UTC 偏移。 |
| `quotes_time_end` | String | 否 | 扫描创建时间 | 历史报价截止时刻，包含该时刻，使用含 UTC 偏移的 ISO 8601 格式。省略时冻结扫描创建时间。 |
| `quotes_count` | Integer | 否 | 10 | 每个匹配资产请求的历史点数，范围 1–10000。 |
| `quotes_interval` | String | 否 | 5m | CoinMarketCap 历史报价的日历间隔或相对间隔。 |
| `page_size` | Integer | 否 | 100 | 分页请求条数，范围 1–5000。连接器对最新清单最多请求 100 条。 |
| `max_pages_per_collection` | Integer | 否 | 10000 | 每个集合允许确认的最大页数，含终止空页，范围 1–100000。 |
| `max_pages_per_scan` | Integer | 否 | 100000 | 全部资源累计允许确认的最大响应数，范围 1–1000000。 |
| `connect_timeout_ms` | Integer | 否 | 10000 | TCP 连接超时，范围 100–300000 毫秒。 |
| `request_timeout_ms` | Integer | 否 | 30000 | 单次 HTTPS 尝试的时限，范围 100–300000 毫秒。 |
| `operation_timeout_ms` | Integer | 否 | 120000 | 单次读取含重试与等待的时限，至少为 `request_timeout_ms`，至多 600000 毫秒。 |
| `request_interval_ms` | Integer | 否 | 0 | 请求尝试之间的最短间隔，范围 0–60000 毫秒。 |
| `max_retries` | Integer | 否 | 3 | 可重试读取的额外次数，范围 0–8。 |
| `max_retry_delay_ms` | Integer | 否 | 60000 | 接受的最大重试等待或退避时间，范围 250–600000 毫秒。 |
| `max_response_bytes` | Integer | 否 | 8388608 | 解压前后的响应体字节上限，范围 256–16777216。 |
| `tls_trust_certificate` | String | 否 | - | 可选的连接器专用 PEM 或 base64 DER X.509 信任锚，继续验证 HTTPS 主机名。 |

## 资源

| 资源 | 最新模式 | 历史模式 |
| --- | --- | --- |
| `categories` | `/v1/cryptocurrency/categories` | 使用相同分类接口 |
| `listing` | `/v3/cryptocurrency/listings/latest` | `/v1/cryptocurrency/listings/historical`，读取 `snapshot_date` |
| `quotes` | `/v3/cryptocurrency/quotes/latest` | `/v3/cryptocurrency/quotes/historical`，使用配置的时间和间隔 |
| `fiat` | `/v1/fiat/map` | 使用相同法币接口 |
| `exchange` | `/v1/exchange/map` | 使用相同活跃交易所接口 |

每个历史清单任务读取一个已结束的 UTC 日期。历史报价按每个匹配资产请求最多 `quotes_count` 个点，保留供应商返回的时间序列。若省略 `quotes_time_start`，CoinMarketCap 从结束时刻反向计算。日历间隔 `daily` 返回每个 UTC 日期的首个可用报价，相对间隔 `24h` 以请求时间为锚点。还支持 `hourly`、`weekly`、`monthly`、`yearly`、`5m`、`10m`、`15m`、`30m`、`45m`、`1h`、`2h`、`3h`、`4h`、`6h`、`12h`、`1d`、`2d`、`3d`、`7d`、`14d`、`15d`、`30d`、`60d`、`90d`、`365d`。 [历史报价接口](https://coinmarketcap.com/api/documentation/pro-api-reference/cryptocurrency)

## 输出和恢复

六个 STRING 字段为 `resource`、`id`、`symbol`、`data_type`、`snapshot_date` 和 `record`。 `id` 为资产、分类、法币或交易所的原生 ID，`symbol` 可为空，`snapshot_date` 仅在历史清单行赋值。`record` 保留数值精度、空值、原生换算数组或映射，以及每个资产的历史观测序列。同一代码可能匹配多个资产，连接器会输出全部匹配的资产。

偏移量分页从 1 开始，每页按实际返回的记录数推进，空页结束。检查点保留资源、偏移量、行位置和冻结的历史报价截止时间。恢复时先验证数据摘要，再继续输出。响应状态中的时间可在各次请求之间变化，实时榜单也可能在扫描期间更新。

## 示例

```hocon
env {
  job.mode = "BATCH"
}
source {
  CoinMarketCap {
    token = ${CMC_PRO_API_KEY}
    data_type = "latest"
    resources = ["categories", "listing", "quotes", "fiat", "exchange"]
    symbols = ["BTC", "ETH"]
    result_table_name = "market_data"
  }
}
sink {
  Console {
    source_table_name = "market_data"
  }
}
```

<ChangeLog />
