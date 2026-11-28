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

import ChangeLog from "../changelog/connector-http-cj-affiliate.md";

# CJAffiliate

此有界批处理源通过 CJ Affiliate GraphQL API 读取广告主佣金事件。配置广告主公司 ID 和有权读取该账号的 Bearer 令牌。当前令牌无权访问的账号也可能返回空列表。 [CJ Affiliate 佣金明细 API](https://docs.cj.com/docs/adv-commissiondetail-api)

## 参数

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | 字符串 | 是 | - | CJ Bearer 令牌。 |
| `cid` | 字符串 | 是 | - | 十进制广告主公司 ID，以字符串填写。 |
| `start_date` | 字符串 | 是 | - | 包含起点的 ISO 8601 入账时间，带 UTC 偏移且为整秒。 |
| `end_date` | 字符串 | 否 | 扫描创建时间 | 排除终点的入账时间，格式同上。省略时使用固定的扫描创建时间。 |
| `window_days` | 整数 | 否 | 30 | 每个查询窗口的 UTC 天数，范围 1–31。 |
| `max_pages_per_window` | 整数 | 否 | 10000 | 每个入账窗口的确认页数上限，含末页，范围 1–100000。 |
| `max_pages_per_scan` | 整数 | 否 | 100000 | 一次扫描的确认页数上限，范围 1–1000000。 |
| `connect_timeout_ms` | 整数 | 否 | 10000 | TCP 连接时限，单位毫秒，范围 100–300000。 |
| `request_timeout_ms` | 整数 | 否 | 30000 | 单次 HTTPS 尝试时限，单位毫秒，范围 100–300000。 |
| `operation_timeout_ms` | 整数 | 否 | 120000 | 一次读取和重试共享的总时限，范围 `request_timeout_ms` 至 600000 毫秒。 |
| `request_interval_ms` | 整数 | 否 | 1600 | 同一扫描内请求尝试的最小间隔，单位毫秒，范围 0–60000。 |
| `max_retries` | 整数 | 否 | 3 | 瞬时读取故障的额外尝试次数，范围 0–8。 |
| `max_retry_delay_ms` | 整数 | 否 | 60000 | 接受的最大重试延迟，单位毫秒，范围 250–600000。 |
| `max_response_bytes` | 整数 | 否 | 16777216 | 解压前和解压后分别适用的字节上限，范围 256–16777216。 |
| `tls_trust_certificate` | 字符串 | 否 | - | 可选的源专用 X.509 信任证书，支持 PEM 或 Base64 DER，仍验证 HTTPS 主机名。 |

## 输出

| 列名 | 类型 | 说明 |
| --- | --- | --- |
| `commission_id` | 字符串 | 原生佣金 ID。 |
| `advertiser_id` | 字符串 | 原生广告主公司 ID。 |
| `posting_date` | 字符串 | 原生入账时间转换后的 UTC 时间戳。 |
| `original` | 布尔值 | 区分原始事件和冲正的原生标志。 |
| `record` | 字符串 | JSON 对象，包含源请求的 49 个广告主佣金字段。 |

JSON 保留原生金额字符串、时间戳和空值。同一订单的各条佣金事件独立输出，包括负金额的冲正。

## 分页和恢复

源向 `https://commissions.api.cj.com/query` 发送只读查询，逐个读取相邻的入账窗口，包含起点并排除终点。上下界相等时直接完成，无需请求。不支持反向或未来范围。每个窗口首请求省略游标，直至 API 返回 `payloadComplete` 为真。未完成的页必须返回可前进的 `maxCommissionId`。

BATCH 模式由一个子任务读取。检查点保存入账窗口、游标、已输出行数及确认页指纹。使用相同凭据和查询范围恢复时，源重读部分输出的页，指纹变化会报错。扫描期间服务端数据可能变化。调度新的独立作业时，按下游处理需要指定入账范围及重叠区间。

## 示例

```hocon
env {
  job.mode = "BATCH"
}

source {
  CJAffiliate {
    token = "${cj_token}"
    cid = "1234567"
    start_date = "2026-01-01T00:00:00Z"
    end_date = "2026-01-03T00:00:00Z"
  }
}

sink {
  Console {}
}
```

<ChangeLog />
