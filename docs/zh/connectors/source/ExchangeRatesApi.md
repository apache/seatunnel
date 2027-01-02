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

import ChangeLog from '../changelog/connector-http-exchangeratesapi.md';

# ExchangeRatesApi

## 说明

从固定市场网关 `https://api.apilayer.com/exchangerates_data/` 读取有界汇率快照。使用[市场订阅 API](https://marketplace.apilayer.com/exchangerates_data-api?live_demo=show)的密钥，将其配置为 `access_key`，仅通过 `apikey` 请求头发送。[官方网关说明](https://blog.apilayer.com/move-your-fixer-or-currencylayer-code-to-exchange-rate-api/)明确区分不同域名网关；不同网关的密钥和认证方式不能互换。本连接器不会切换到其他域名尝试密钥。

## 日期与模式

默认 `historical` 按实际日期端点 `/exchangerates_data/YYYY-MM-DD` 读取。`start_date` 必填，`end_date` 可选，均使用严格 YYYY-MM-DD，**两端包含**。历史最早为 1999-01-01，支持闰日和同日区间。返回日期必须匹配请求日期。默认 `ignore_weekends=true` 跳过周六、周日请求；纯周末区间零请求结束。设为 false 则请求这些日期。

历史上界必须早于枚举时的 UTC 日期。省略上界时只冻结一次 UTC 昨日，恢复时保持原上界。历史数据可用时间、套餐权限、基准币种及币种权限由服务商决定；缺少权限或数据尚未发布时明确失败，不静默跳过或替换成旧报价。UTC 午夜附近上一日数据尚未发布的情况仍需由部署环境处理。

`latest` 最多请求一次 `/exchangerates_data/latest`，不传日期参数；它只读取最新快照，不会补历史。按响应中的原生报价日期进行包含两端的区间筛选，超界零输出。省略上界冻结 UTC 今日，显式上界不得晚于该日期。周末筛选也依据报价日期，因此在周末请求时返回的工作日报价仍可入选。隐式上界早于起点时，两种模式均零请求结束；显式反向区间非法。

`base` 为可选的三位大写原生基准币种；省略时保留服务商默认值（通常 EUR），不会自行重算汇率或绕过套餐限制。`symbols` 最多 200 个互不重复的三位大写币种，按排序后结果发送；空列表请求全部。响应必须包含每个所请求的币种，显式 null 保留，额外返回的币种也保留。

## 输出

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| resource | STRING | 固定 exchange_rates |
| requested_date | STRING | 历史请求日期；latest 为 null |
| date | STRING | 原生报价日期 |
| base | STRING | 原生基准币种 |
| record | STRING | 完整 JSON 报价，含动态 rates、可选 timestamp 及未知字段 |

每个成功报价对象输出一行，空 rates 对象也保留。精确 JSON 数值、零值、null 和未知嵌套字段均保留，不转为浮点数或按每个币种拆行。日期、币种及 rates 结构错误、非法值、缺失请求币种或 HTTP 200 业务失败均在输出前报错。success/timestamp 可以缺失或为 null；非 null success 必须为 true，timestamp 必须为非负整数。提供 historical 标记时须匹配当前模式。

## 参数

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `access_key` | string | Yes | `-` |
| `start_date` | string | Yes | `-` |
| `end_date` | string | No | `Frozen UTC upper bound` |
| `mode` | string | No | `historical` |
| `base` | string | No | `Provider default` |
| `ignore_weekends` | boolean | No | `true` |
| `symbols` | list | No | `[]` |
| `max_days` | int | No | `20000` |
| `max_rates_per_response` | int | No | `1000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

`max_days` 为历史日历跨度上限，包含被跳过的周末，范围 1..100000；latest 不使用此项限制筛选跨度。`max_rates_per_response` 限制 rates 成员数（1..10000），null 也计数。`max_response_bytes` 分别限制线上字节和解压后字节，范围 1024..67108864。单行发布前完成全部响应校验。

连接和单次请求超时范围 100..300000 毫秒；整个操作超时覆盖请求、重试等待与校验，不小于请求超时且不超过 600000。额外重试次数 0..8，允许的最大重试等待为 250..600000 毫秒。受限重试适用于瞬时 I/O 及 HTTP 408/429/500/502/503/504；永久错误、重定向、业务失败和非法成功响应不盲目重试。等待建议超过上限时失败。校验 UTF-8、JSON 类型、嵌套深度、重复键、gzip 及压缩前后独立大小边界。

`tls_trust_certificate` 支持一个仅限本 Source 的 PEM 或 Base64 DER X.509 信任证书，最多 16384 字符；保持主机名校验。初始化和枚举不提前发送认证请求，取消会关闭活动连接。

工作节点直接连接配置的 HTTPS 地址，不会发现标准 JVM HTTP 或 SOCKS 代理设置。

## 恢复语义

单个有界 split 保存冻结的 UTC 元数据、下一个合格日期及终态。发布与推进日期在 checkpoint 锁下原子完成；在途响应恢复时仍请求同一日期，已提交日期不重读。latest 即使被筛掉也进入终态。快照相互独立，序列化状态不包含密钥、证书或原始报价。密钥、模式、请求币种、日期范围变化及不一致状态在 HTTP 前拒绝。终态恢复零请求。该保证属于 checkpoint 恢复语义，不是远程 API 与任意 Sink 之间的分布式事务。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  ExchangeRatesApi {
    access_key = ${EXCHANGE_RATES_MARKETPLACE_API_KEY}
    start_date = "2024-02-01"
    end_date = "2024-02-29"
    mode = "historical"
    ignore_weekends = true
  }
}
sink { Console {} }
```

账号必须具备所请求数据的套餐权限。编译及运行 E2E 仅走 GitHub CI；独立 TLS 夹具不能证明真实订阅的权限或线上互通性。

<ChangeLog />
