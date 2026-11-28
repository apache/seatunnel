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

import ChangeLog from "../changelog/connector-http-coinapi.md";

# CoinAPI

`CoinApi` Source 以有界批模式读取单个市场交易标识的历史 K 线、成交和报价。连接器通过 `X-CoinAPI-Key` 向固定域名 `rest.coinapi.io` 发送密钥。CoinAPI 已下线沙箱。供应商可能对返回的数据以及细分时间窗或恢复时发出的重复请求计费。 [CoinAPI 配额与计费](https://www.coinapi.io/products/market-data-api/docs/api-limits-and-billing-metrics)

## 参数

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | String | 是 | - | CoinAPI 密钥。 |
| `symbol_id` | String | 是 | - | 原生 CoinAPI 市场交易标识，例如 `BITSTAMP_SPOT_BTC_USD`。 |
| `start_date` | String | 是 | - | ISO 8601 起始时间，包含该时刻。 |
| `end_date` | String | 否 | 扫描创建时间 | ISO 8601 结束时间，排除该时刻。省略时冻结扫描创建时的 UTC 时间。 |
| `period` | String | 读取 K 线时必填 | - | 原生 K 线周期 ID，例如 `5SEC` 或 `1MIN`。 |
| `environment` | String | 否 | production | 环境选择，使用 `production`。若选择已下线的 `sandbox`，任务在发出请求之前失败。 |
| `resources` | 字符串列表 | 否 | [] | 选择下表中的资源。空列表读取全部三个资源。 |
| `limit` | Integer | 否 | 100 | 向 CoinAPI 请求的最大条数，范围 1–100000。 |
| `max_slice_seconds` | Integer | 否 | 86400 | 初始时间分片最长秒数，范围 1–86400。饱和时间窗可进一步细分。 |
| `max_windows_per_scan` | Integer | 否 | 10000 | 任务允许完成的最大逻辑响应窗口数，范围 1–1000000，含饱和响应。重试和恢复重读可能产生额外请求。 |
| `connect_timeout_ms` | Integer | 否 | 10000 | TCP 连接超时，范围 100–300000 毫秒。 |
| `request_timeout_ms` | Integer | 否 | 30000 | 单次 HTTPS 尝试的时间上限，范围 100–300000 毫秒。 |
| `operation_timeout_ms` | Integer | 否 | 120000 | 一个时间窗含重试及等待的总时限，至少为 `request_timeout_ms`，至多 600000 毫秒。 |
| `request_interval_ms` | Integer | 否 | 0 | 请求尝试之间的最短间隔，范围 0–60000 毫秒。 |
| `max_retries` | Integer | 否 | 3 | 可重试读取的额外尝试次数，范围 0–8。 |
| `max_retry_delay_ms` | Integer | 否 | 60000 | 接受的最大服务端等待或本地退避时间，范围 250–600000 毫秒。 |
| `max_response_bytes` | Integer | 否 | 8388608 | 解压前后的最大响应字节数，范围 256–16777216。 |
| `tls_trust_certificate` | String | 否 | - | 可选的连接器专用 PEM 或 base64 DER 格式 X.509 信任锚，继续验证 HTTPS 主机名。 |

时间戳须包含秒，可带最多七位小数。示例 `2024-02-01T00:00:00`、`2024-02-01T00:00:00.1234567Z`、`2024-02-01T08:00:00+08:00`。缺省偏移量按 UTC 解释。起止时间须按顺序且不晚于扫描创建时间。起止时间相等时直接结束，不发请求。

## 资源和输出

| 资源 | 读取接口 | 行时间 |
| --- | --- | --- |
| `ohlcv_historical_data` | GET `/v1/ohlcv/{symbol_id}/history`，携带 `period_id` | K 线开始时间 |
| `trades_historical_data` | GET `/v1/trades/{symbol_id}/history` | 交易所时间 |
| `quotes_historical_data` | GET `/v1/quotes/{symbol_id}/history` | 交易所时间 |

输出包含五个 STRING 字段。 `resource` 是资源名，`id` 是 K 线的 UTC 开始时间或成交的原生 UUID，报价则为空，`symbol_id` 是请求的交易标识，`event_time` 是七位小数的 UTC 事件时间，`record` 是原生 JSON。保留价格、数量、接收时间、数值精度和空值。相同时间的多条记录全部保留，包括完全相同的报价。

## 时间窗和恢复

连接器读取左闭右开的 `[start_date, end_date)`。CoinAPI 对空 K 线时间窗可能返回附近的记录。连接器只保留开始时间落在所选时间窗中的 K 线。每次请求均传入原生时间范围。

响应正好有 `limit` 条记录时可能被截断。连接器把该时间窗分成相邻的两个子窗，在确认每个子窗后才输出其中的数据。单个 100 纳秒时间窗仍饱和时任务会报告失败。如果供应商上限与响应体预算允许，可提高 `limit`。连接器检查原生时间升序，并保留同一时刻的全部记录。

检查点保留冻结的截止时间、当前区间、待处理的子窗及已输出行的位置。恢复时重新核对原始响应的摘要后再输出剩余行，响应变化时会报告不一致。接口可能随时间返回更新后的数据。

## 示例

```hocon
env {
  job.mode = "BATCH"
}
source {
  CoinApi {
    token = ${COINAPI_KEY}
    symbol_id = "BITSTAMP_SPOT_BTC_USD"
    resources = ["ohlcv_historical_data", "trades_historical_data", "quotes_historical_data"]
    period = "1MIN"
    start_date = "2024-02-01T00:00:00Z"
    end_date = "2024-02-01T00:05:00Z"
    result_table_name = "market_history"
  }
}
sink {
  Console {
    source_table_name = "market_history"
  }
}
```

<ChangeLog />
