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

import ChangeLog from '../changelog/connector-http-criteo-marketing.md';

# Criteo Marketing

在 SeaTunnel Zeta 批作业中使用 `CriteoMarketing` 读取 Marketing Solutions API `2026-07`。通过 SeaTunnel 插件安装脚本安装 `connector-http-criteo-marketing`。每个作业有一个活动读取器。

## 资源和输出

| 资源 | 内容 | ID |
| --- | --- | --- |
| `ad_spend_daily` | 按 UTC 日期、广告主、活动和广告组读取 `AdvertiserCost` | 由广告主 ID、活动 ID、广告组 ID 和 ISO 日期组成的紧凑 JSON 数组 |
| `adsets` | Marketing Solutions 搜索返回的完整广告组数据 | 供应商广告组 ID |

两个资源均输出 `resource`、`id`、`report_date` 和 `record` 四个 STRING 列。支出报表的 `report_date` 使用 ISO `yyyy-MM-dd`，广告组该列为 null。 `record` 保存供应商返回的完整行。支出指标的数字、字符串、空值及同一个活动和日期下的不同广告组分别保留。供应商报表汇总值不进入行输出。

## 授权

在 Criteo 创建 Client Credentials OAuth 应用，并取得广告主同意。读取支出需要 Analytics 读取权限，读取广告组需要 Campaign 读取权限。将客户端 ID 配在 `access_key`，客户端密钥配在 `client_secret`。连接器在固定的 HTTPS API 主机获取并更新令牌。通过部署环境的密钥机制提供凭据。

## 连接器选项

| 名称 | 类型 | 必须 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `access_key` | String | 是 | — | Criteo OAuth 客户端 ID。 |
| `client_secret` | String | 是 | — | Criteo OAuth 客户端密钥。 |
| `resources` | Array[String] | 否 | [ad_spend_daily, adsets] | 按读取顺序配置两个原生资源，至少选一个。 |
| `start_date` | String | 报表必需 | — | 起始 UTC 报表日，包含当天，格式为 yyyy-MM-dd。API 支持最多两年历史。 |
| `end_date` | String | 否 | 开始扫描时的 UTC 日期 | 结束 UTC 报表日，包含当天，格式为 yyyy-MM-dd。 |
| `currency` | String | 报表必需 | — | 报表币种，使用大写 ISO 4217 代码。 |
| `advertiser_ids` | Array[String] | 否 | [] | 可选十进制广告主 ID。空列表读取所有已授权广告主。 |
| `adset_ids` | Array[String] | 否 | [] | 可选十进制广告组 ID。空列表不限制广告组。 |
| `report_window_days` | Integer | 否 | 4 | 每次初始 UTC 报表请求天数，范围 1 至 4。 |
| `max_rows_per_response` | Integer | 否 | 100000 | 连接器行数保护阈值。报表达到阈值时会缩小日期窗。广告组响应超阈值时报错。 |
| `connect_timeout_ms` | Integer | 否 | 10000 | TCP 连接期限。 |
| `request_timeout_ms` | Integer | 否 | 30000 | 单次 HTTPS 请求期限。 |
| `operation_timeout_ms` | Integer | 否 | 180000 | 一次读取的总期限，覆盖授权、请求间隔和重试。 |
| `request_interval_ms` | Integer | 否 | 1500 | 该读取器两次 HTTPS 尝试的最短间隔，单位毫秒。 |
| `max_retries` | Integer | 否 | 3 | 可重试操作的额外尝试次数上限。 |
| `max_retry_delay_ms` | Integer | 否 | 120000 | 允许等待的最长重试延迟。 |
| `max_response_bytes` | Integer | 否 | 16777216 | 压缩和解压响应字节数上限，最高 33554432。 |
| `tls_trust_certificate` | String | 否 | 系统信任库 | 仅在当前连接器使用的 PEM 或 base64 DER X.509 信任锚。保留主机名校验。 |

## 检查点和报表窗口

报表日期的首尾两天都包含在结果中。省略结束日期时，连接器以开始扫描当天的 UTC 日期为终点。报表按连续、互不重叠的日期窗读取。报表达到行数阈值时，先缩小当前窗口，再发布接受的记录。单日仍达到阈值时，需要缩小广告主或广告组范围。广告组搜索使用一个有界响应，无分页。

保存点记录扫描范围、当前窗口和下一行位置。恢复时重新读取当前响应，确认行摘要一致后继续。API 报表可以更新，响应变化时恢复会失败。后续作业可使用有重叠的日期，并在下游按报表 ID 执行 upsert，获取迟到的报表调整。轮换客户端密钥后，使用相同客户端 ID 可恢复原扫描。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  CriteoMarketing {
    access_key = "${criteo_client_id}"
    client_secret = "${criteo_client_secret}"
    resources = ["ad_spend_daily", "adsets"]
    start_date = "2026-01-01"
    end_date = "2026-01-07"
    currency = "USD"
  }
}
sink {
  Console {}
}
```

<ChangeLog />
