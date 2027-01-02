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

import ChangeLog from '../changelog/connector-http-ebayfinance.md';

# EbayFinance

## 说明

通过卖家的 [Finances API](https://developer.ebay.com/develop/api/sell/finances_api) 批量读取 `transactions` 和 `payouts`，保留完整原生 JSON。使用经过卖家用户授权并包含 `sell.finances` scope 的 refresh token；应用级令牌不能替代卖家授权。一个任务使用一个有界扫描。

创建时间窗口精度为毫秒，采用半开区间 `[start_date, end_date)`；省略结束时间时，在扫描创建时冻结上界。发送给供应商的原生闭区间以上界减一毫秒表示，长窗口按 `window_days` 分片后遍历 offset。交易每页最多 1000 条，付款每页最多 200 条；原生 204 和明确 total 为零的空结果均可处理。供应商五年历史保留范围及账号权限仍然生效，不会静默截断窗口掩盖供应商错误。

## 输出

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| resource | STRING | `transactions` 或 `payouts`。 |
| id | STRING | 原生 transactionId，未返回时为 null；付款使用必需的 payoutId。 |
| transaction_type | STRING | 返回的原生 transactionType；付款为 null。交易 ID 的唯一性需要结合交易类型判断。 |
| record_time | STRING | 原生 transactionDate 或 payoutDate，规范化为 UTC；缺失或无效日期导致读取失败。 |
| record | STRING | 完整 JSON，包括嵌套、null 字段及精确数值。 |

## 参数

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `client_id` | string | 是 | `-` |
| `client_secret` | string | 是 | `-` |
| `refresh_token` | string | 是 | `-` |
| `environment` | string | 否 | `production` |
| `marketplace_id` | string | 否 | `EBAY_US` |
| `start_date` | string | 是 | `-` |
| `end_date` | string | 否 | `-` |
| `resources` | list | 否 | `[transactions, payouts]` |
| `page_size` | int | 否 | `200` |
| `window_days` | int | 否 | `365` |
| `max_pages_per_resource` | int | 否 | `10000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |
| `signing_private_key` | string | 否 | `-` |
| `signing_key_jwe` | string | 否 | `-` |

`environment` 为 `production` 或 `sandbox`，分别使用固定且独立的 OAuth 与数据主机；`marketplace_id` 写入原生市场请求头。`page_size` 范围为 1–1000，付款另限制为 200；`window_days` 为 1–365。`max_pages_per_resource` 限制单个资源全部切片的逻辑页总量，范围 1–100000。`max_response_bytes` 分别限制网络字节和解压后字节，范围 1024–67108864。

连接与单次尝试超时范围为 100–300000 毫秒。操作总超时包含令牌获取、重试及响应校验，不小于单次尝试超时且不大于 600000 毫秒。额外重试次数为 0–8，最大重试等待为 250–600000 毫秒。数据请求仅重试适用的暂态错误；令牌 POST 仅在明确限流时可以重复，未知结果不盲目重试。Bearer 被拒绝时最多强制更新一次。重定向和改变来源的分页链接直接失败。

可选信任证书为内联单张 PEM 或 Base64 DER X.509，最多 16384 个字符。始终执行主机名校验；证书只作用于当前读者，不改变其他连接器的 JVM 信任配置。

## 可选 RSA 签名

EU/UK 卖家财务调用需要[原生数字签名](https://developer.ebay.com/develop/guides/sell/digital-signatures-for-apis)。同时提供运营方通过原生密钥管理创建的同一 RSA keypair 的 `signing_private_key` 和 `signing_key_jwe`。私钥格式为内联 PKCS#8 PEM 或 Base64 DER，RSA 模数为 2048–8192 位；两个选项各最多 16384 个字符。

连接器使用 Java 11 自带 RSA/SHA-256 为每次数据 GET 签名，不创建供应商密钥，也不为 OAuth 请求签名。本实现要求使用 RSA keypair，Java 11 的这条签名路径不支持 Ed25519。凭据和私钥应通过受保护的密钥注入配置提供。

## 检查点恢复

保存冻结结束时间、资源、切片起点、offset、页内已发布行位置和完整响应页摘要。恢复部分页面时，先检查完整原始记录与分页字段，再发布后缀。终态和空窗口不会发送令牌或数据请求。

恢复要求环境、应用及 refresh token 身份、市场、资源顺序、日期配置、页大小和切片天数保持一致。同一应用的 secret 和有效原生签名材料可以轮换。供应商列表是实时列表，不提供事务快照；独立任务之间没有共享增量水位。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  EbayFinance {
    environment = "sandbox"
    client_id = ${EBAY_CLIENT_ID}
    client_secret = ${EBAY_CLIENT_SECRET}
    refresh_token = ${EBAY_REFRESH_TOKEN}
    marketplace_id = "EBAY_US"
    start_date = "2026-11-01T00:00:00.000Z"
    end_date = "2026-11-15T00:00:00.000Z"
    resources = ["transactions", "payouts"]
  }
}
sink { Console {} }
```

需要签名时，再注入同一 RSA keypair 的 `signing_private_key` 和 `signing_key_jwe`。

## 更新记录

<ChangeLog />
