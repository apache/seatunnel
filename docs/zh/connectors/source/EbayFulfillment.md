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

import ChangeLog from '../changelog/connector-http-ebayfulfillment.md';

# EbayFulfillment

## 说明

通过原生 `GET /sell/fulfillment/v1/order` 接口批量读取卖家订单，使用一个有界扫描。接口定义见 [Fulfillment API 规范](https://developer.ebay.com/api-docs/master/sell/fulfillment/openapi/3/sell_fulfillment_v1_oas3.json)。卖家用户 refresh token 的授权范围必须包含 `sell.fulfillment` 或 `sell.fulfillment.readonly`；应用级令牌不能替代卖家授权。

连接器始终发送小写原生筛选名 `lastmodifieddate`，按响应字段 `lastModifiedDate` 读取修改时间半开窗口 `[start_date, end_date)`，不按订单创建时间替代筛选。配置日期精度为毫秒且包含时区偏移，省略结束时间时在枚举扫描时冻结上界。发送的原生闭区间包含上界，再由本地过滤排除该时刻；窗口内更细小数精度的响应时间仍可保留。空窗口无需获取令牌。

供应商最多返回两年内的订单，账号权限和保留期仍然生效。修改时间筛选不能覆盖订单保留期，也不会静默退回默认无筛选的近 90 天列表。原生 `getOrders` 的 `cancelStatus.cancelRequests` 始终为空数组，本连接器保留列表返回值，不额外调用单订单 `getOrder` 获取取消详情。

## 输出

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| order_id | STRING | 必需的原生 orderId。 |
| last_modified_at | STRING | 必需的 lastModifiedDate，规范化为 UTC。 |
| record | STRING | 完整返回订单 JSON，保留嵌套、null 字段和精确数值；JSON 排版可变化。 |

## 参数

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `client_id` | string | 是 | `-` |
| `client_secret` | string | 是 | `-` |
| `refresh_token` | string | 是 | `-` |
| `environment` | string | 否 | `production` |
| `start_date` | string | 是 | `-` |
| `end_date` | string | 否 | `-` |
| `page_size` | int | 否 | `200` |
| `max_pages` | int | 否 | `10000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |

`environment` 为 `production` 或 `sandbox`，对应固定 API 主机与 token 路径。`page_size` 为 1–200，`max_pages` 限制逻辑订单页总量，范围 1–100000。`max_response_bytes` 分别限制网络与解压后的字节数，范围 1024–67108864。

连接与单次尝试超时为 100–300000 毫秒。操作总超时包含令牌获取、尝试、重试等待和响应校验，不小于单次尝试超时且不大于 600000 毫秒。额外重试次数为 0–8，最大重试等待为 250–600000 毫秒。数据请求仅重试适用的暂态错误；令牌 POST 仅在明确限流时允许重复，未知结果不盲目重放。读请求未授权时最多强制更新一次 Bearer。重定向及改变读取范围的分页链接直接失败。

可选信任证书为当前 Source 的内联单张 PEM 或 Base64 DER X.509，最多 16384 个字符。始终执行主机名校验，不改变其他连接器的信任配置。订单 GET 不使用原生退款操作的签名配置。

## 恢复

检查点保存冻结上界、offset、已完成逻辑页数、页内已发布行位置和完整页摘要。恢复部分页时，先复核全部原始记录（包括被时间过滤的记录）及分页字段，再发布剩余行。接受 JSON 对象字段顺序变化，拒绝实际内容或行顺序变化。恢复终态不发 token 或订单请求。如果响应宣称还有结果却遗漏原生 next 链接，则明确失败。

恢复要求环境、应用及 refresh token 身份、配置日期和页大小保持一致。同一应用 secret 可以轮换。原始订单、令牌、secret 和证书不进入 split。供应商实时列表不提供事务快照，独立任务之间没有共享增量水位。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  EbayFulfillment {
    environment = "sandbox"
    client_id = ${EBAY_CLIENT_ID}
    client_secret = ${EBAY_CLIENT_SECRET}
    refresh_token = ${EBAY_REFRESH_TOKEN}
    start_date = "2026-11-01T00:00:00.000Z"
    end_date = "2026-11-15T00:00:00.000Z"
  }
}
sink { Console {} }
```

## 更新记录

<ChangeLog />
