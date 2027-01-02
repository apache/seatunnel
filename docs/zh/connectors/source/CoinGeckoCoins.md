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

import ChangeLog from '../changelog/connector-http-coingecko-coins.md';

# CoinGecko Coins

`CoinGeckoCoins` Source 在一个有界批作业中读取某个 CoinGecko 币种的一份历史图表，或一段逐日快照。每个作业选择一个资源，并行度为 1。

| 资源 | 输出 |
| --- | --- |
| `market_chart` | 一个原生对象，按接口原始顺序保存所选计价币种的价格、市值和总成交量观测值。 |
| `history` | 按 UTC 日期从早到晚输出包含区间内的原生快照，每天一个对象。响应可以包含多个计价币种。 |

## API 套餐

`public` 无需密钥，访问 `api.coingecko.com`，其请求配额按 IP 共享。`demo` 使用同一主机和 Demo 密钥请求头，`pro` 使用 `pro-api.coingecko.com` 和 Pro 密钥请求头。一个批次始终使用所选套餐。 [Demo 认证](https://docs.coingecko.com/demo/reference/authentication) · [Pro 认证](https://docs.coingecko.com/reference/authentication) · [速率限制](https://docs.coingecko.com/docs/errors-and-rate-limits)

Public 和 Demo 可读取过去 365 天的数据。付费 Basic 套餐的文档历史范围为两年，更长范围取决于所用 Pro 套餐和币种可用数据。图表参数 `max` 在 Public 和 Demo 模式下请求 365 天，在 Pro 模式下发送接口原生的 `max` 值。采样粒度由 CoinGecko 决定。 [Demo 图表 API](https://docs.coingecko.com/demo/reference/coins-id-market-chart) · [Pro 图表 API](https://docs.coingecko.com/reference/coins-id-market-chart)

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `coin_id` | string | 是 | - | 单个 API 币种 ID，例如 `bitcoin`。 |
| `resource` | string | 是 | - | `market_chart` 或 `history`。 |
| `api_plan` | string | 否 | public | `public`、`demo` 或 `pro`。决定 API 主机名和密钥请求头。 |
| `access_key` | string | 按条件 | - | `demo` 和 `pro` 需要 API 密钥，`public` 省略该参数。 |
| `vs_currency` | string | 按条件 | - | `market_chart` 必填的计价币种。 |
| `days` | string | 否 | 30 | `market_chart` 向前读取的天数，可用正整数或 `max`。`public` 和 `demo` 的数字上限为 365。 |
| `start_date` | string | 按条件 | - | `history` 必填的包含起始日期，格式为 `YYYY-MM-DD` 或 `DD-MM-YYYY`。 |
| `end_date` | string | 否 | 最新已发布 UTC 日期 | `history` 的包含结束日期，格式与 `start_date` 相同。 |
| `max_history_days` | int | 否 | 10000 | 每批允许的日历史请求数量，范围 1 至 100,000，重试次数另计。 |
| `connect_timeout_ms` | int | 否 | 10000 | TCP 连接超时（毫秒），范围 1 至 120,000。 |
| `read_timeout_ms` | int | 否 | 30000 | 套接字读取超时（毫秒），范围 1 至 300,000。 |
| `request_deadline_ms` | int | 否 | 90000 | 一次 GET 和其重试共享的总时限，范围 1 至 300,000 毫秒。 |
| `max_attempts` | int | 否 | 4 | 一次 GET 的最大尝试次数，包含首次，范围 1 至 10。 |
| `max_response_bytes` | int | 否 | 8388608 | 压缩和解压分别适用的响应限制，范围 1,024 至 33,554,432 字节。 |
| `tls_trust_certificate` | string | 否 | JVM 信任库 | 引擎工作节点上的可选 PEM 或 DER 信任证书绝对路径。始终验证主机名。 |

## 输出和恢复

四个输出列均为字符串。`coin_id` 为配置的币种 ID。`date` 为历史快照的 ISO UTC 日期，图表输出 SQL null。`vs_currency` 为图表的标准化计价币种，历史快照输出 SQL null。`data` 保存接口返回的完整 JSON。图表数组保留原始顺序、重复时间和精确数值及 null。历史字段存在时原样保留。CoinGecko 已从当前历史响应中移除 `community_data` 和 `developer_data`。

读取开始时冻结默认历史结束日期。UTC 00:50 前，默认结束日期为当日往前两天。自 00:50 起，默认结束日期为前一 UTC 日。若显式指定更晚的日期，会在首次读取前失败。若开始日期晚于隐式结束日期，则作业输出零行。Public 和 Pro 请求使用 ISO 日期，Demo 请求采用其 API 文档中的日-月-年格式。CoinGecko 可能在之后两天内修订快照。 [Demo 历史 API](https://docs.coingecko.com/demo/reference/coins-id-history) · [Pro 历史 API](https://docs.coingecko.com/reference/coins-id-history)

检查点保存下一次待请求的 UTC 日期与冻结的结束日期。完整响应通过验证后才输出一行。终态恢复无需请求接口。恢复时可能重读尚未输出的日期。滚动图表范围由服务端按实际请求时间计算。

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  CoinGeckoCoins {
    coin_id = "bitcoin"
    resource = "market_chart"
    vs_currency = "usd"
    days = "30"
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
