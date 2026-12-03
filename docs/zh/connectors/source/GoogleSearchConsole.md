import ChangeLog from '../changelog/connector-google-search-console.md';

# GoogleSearchConsole

<!--
 Licensed to the Apache Software Foundation (ASF) under one or more
 contributor license agreements. See the NOTICE file distributed with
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

## 描述

通过 Search Console API v3 的 `searchAnalytics.query` REST 方法读取 Google Search Console
的搜索分析报告。本连接器读取的是聚合报告行，**不是原始事件、CDC 或不可变快照**。

## 支持的连接器版本

Google Search Console，原始 Search Console API v3。
连接器 JAR 已包含 Google 认证和 HTTP 依赖，无需单独安装驱动。

## 支持的引擎

SeaTunnel Zeta、Flink、Spark。

## 主要功能

- 仅支持批处理，source 并行度必须为 1。
- 一个属性、一个明确的绝对日期区间（首尾日期均包含，按太平洋时间解释）。
- 明确的维度与匹配的 SeaTunnel schema，指标列固定。
- 按日期窗口切分查询：date 分组时每个 `window_days` 切片一次请求。
- 有界分页、响应大小、请求时限及瞬时错误重试。

## 一致性与恢复

按 date 维度分组时，API 按日期升序返回；否则按 clicks 降序返回。连接器跨页检查该排序，
页序回退即失败，因为两次请求之间报告可能已发生变化。下一页 `startRow` 按实际返回行数
推进；短页或空页终止其所在窗口；`max_report_rows` 超限总是失败，从不截断。

这些检查不能证明数据完整或具有快照一致性。Search Console 可能在分页请求之间修订历史数据，
即使行数和排序未变化；`data_state = "all"` 还会包含仍在修订中的新数据。
重要场景应使用 `data_state = "final"` 的已稳定历史区间，并进行结果核对。

一次报告读取期间，共用的 single-split reader 持有 checkpoint 锁；没有页级 checkpoint 或
可恢复 offset。任务恢复会使用相同日期从 `startRow` 0 重读整个报告。报告变化时连接器不会
自行重新开始。引擎或作业的重启次数限制由运维配置。已输出的行可能重放，后续页面失败也可能
在非事务 sink 中留下部分数据。应使用暂存/替换流程或符合恢复要求的 sink，
不能把失败作业的输出当作完整报告。

## 认证

向已验证的 Search Console 属性授予服务账号邮箱只读权限。在每个 worker 的配置路径提供可信的
服务账号 JSON 文件，限制文件读取权限。V1 仅支持服务账号密钥文件，不支持 ADC、直接
access token、用户 refresh token 或工作负载身份联合。不要把密钥内容放在作业配置中。

连接器通过 Google Auth Library 使用 `webmasters.readonly` scope，在令牌即将过期时刷新，
每页收到 HTTP 401 后最多强制刷新一次。令牌端点固定为
`https://oauth2.googleapis.com/token`，请求及报告时限同样适用于令牌交换。
无效文件、非标准 token_uri 或刷新错误均失败，连接器错误信息不包含密钥、令牌、
HTTP 正文或底层认证异常。

`emulator_url` 是显式启用的未认证 HTTP 测试服务地址，不是 Google 官方 Search Console
模拟器。它与密钥文件互斥，仅接受非 Google 的 HTTP origin，不允许用户信息、query 或
fragment。不要用于生产 Search Console 访问。生产请求固定使用 Google HTTPS 端点，
禁用重定向、cookie 和隐式 HTTP 重试。

## Source 选项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| site | string | 是 | - | URL 前缀属性（https://host/path）或域属性（sc-domain:example.com），URL 编码后进入请求路径。 |
| start_date | string | 是 | - | 包含的开始日期，按太平洋时间解释的绝对有效日历日期 yyyy-MM-dd。 |
| end_date | string | 是 | - | 包含的结束日期，不早于 start_date 且距其最多 3660 天。 |
| dimensions | array | 否 | [] | 按顺序指定不重复的维度，取值 date、query、page、device、country、searchAppearance，最多 6 个。 |
| search_type | string | 否 | web | 搜索结果类型：web、image、video、news、discover 或 googleNews。 |
| data_state | string | 否 | final | final 只返回已定稿数据；all 还包含后续仍可能修订的新数据。 |
| window_days | int | 否 | 1 | date 分组时每个查询窗口的天数；1 遵循 Google 每天一查的建议；1 至 366。大于 1 要求 date 维度。 |
| schema | config | 是 | - | 字段必须严格按维度及 clicks、impressions、ctr、position 顺序排列。 |
| service_account_key_file | string | 条件必填 | - | worker 上的可信服务账号 JSON 文件，最大 1 MiB；两个认证选项必须且只能选一个。 |
| emulator_url | string | 条件必填 | - | 未认证的隔离 HTTP 测试服务 origin，与密钥文件互斥。 |
| row_limit | int | 否 | 1000 | 每页请求行数；API 合法范围 1 至 25000。 |
| max_report_rows | int | 否 | 1000000 | 报告总行数超过此值则失败，从不截断；1 至 10000000。 |
| max_response_bytes | int | 否 | 4194304 | 每页最大响应字节数，1024 至 16777216；超过时失败且不重试。 |
| request_timeout_ms | int | 否 | 30000 | 包括响应正文传输的 HTTP 请求时限，100 至 120000 毫秒。 |
| report_timeout_ms | int | 否 | 600000 | 报告整体时限，在行/请求之间检查，100 至 3600000 毫秒。 |
| max_retries | int | 否 | 3 | 每页对 429、500、502、503、504 或传输失败的额外尝试次数，0 至 5。 |
| max_retry_wait_ms | int | 否 | 30000 | 每次重试等待上限，1000 至 120000 毫秒；服务端要求的更长等待直接使作业失败而不是提前重试。 |

schema 必须全部维度使用 STRING、全部指标列使用 DOUBLE，类型不匹配在 factory 构造阶段失败。
重试采用有界指数退避和抖动，并遵守 `Retry-After` 秒数或 HTTP 日期。无效 JSON、重复 JSON
字段、首个值后的尾随 token、非对象响应、`error` 字段、返回行数超过 `row_limit` 的页、
无维度时多于一行的页、行宽与配置维度不匹配、缺失指标、非法 `responseAggregationType`、
非有限或负的指标值、`ctr` 超出 0..1，都会使该页失败且不重试。

内存按页限制，不缓存整个报告。JSON 解析和类型化行的内存使用量会超过响应字节大小本身。
应根据 worker 堆内存同时调整 row_limit 与字节上限。关闭/取消会终止活动 HTTP 请求并唤醒
重试等待。Apache HttpClient 在建立 socket 连接之前同步解析主机名；JVM/平台的 DNS 查询
可能在连接和 socket 超时之外阻塞，终止请求也不保证中断该查询。因此，DNS 解析阻塞期间，
请求/报告时限和取消不是严格的墙钟时间上限；OAuth token 请求也有相同限制。

## 数据类型

全部维度使用 STRING，包括日期形式的维度值，不自动解析日期。指标列 clicks、impressions、
ctr、position 一律使用 DOUBLE：API 中的整数 click 与 impression 计数会以 DOUBLE 输出。
非有限或负的数值、`ctr` 超出 0..1 均导致失败。DOUBLE 使用浮点精度，计数和排名不是精确
十进制值。

请求体固定为 startDate、endDate、dimensions、type、dataState、rowLimit 和 startRow。
V1 不做维度过滤，也没有小时粒度；API v3 的 `searchAnalytics.query` 本身不提供这两者。
构造 factory/schema 时不执行网络请求。

## 示例

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}
source {
  GoogleSearchConsole {
    site = "https://www.example.com/"
    service_account_key_file = "/run/secrets/gsc-service-account.json"
    start_date = "2024-01-01"
    end_date = "2024-01-31"
    dimensions = ["date", "query"]
    window_days = 1
    schema {
      fields {
        date = string
        query = string
        clicks = double
        impressions = double
        ctr = double
        position = double
      }
    }
  }
}
sink {
  Console {}
}
```

仅在隔离测试中，将 service_account_key_file 替换为 `emulator_url = "http://fixture:1080"`，
不要同时配置两者。

## 验证

连接器包含针对请求构造、窗口算术、site URL 编码、响应解析与选项校验的确定性单元测试、
一个打包测试，以及覆盖窗口分页、限流重试和短页终止的 mock-server 引擎 E2E 测试。
认证使用生成 RSA 凭据和模拟 OAuth 交换进行测试；这些测试不验证真实 Search Console 属性。
生产使用前仍需用经过授权的真实属性凭据验证访问权限、配额和数据新鲜度。
连接器不包含真实凭据。

## 参考

- [searchAnalytics.query REST API](https://developers.google.com/webmaster-tools/search-console-api-original/v3/reference/searchanalytics/query)
- [Search Console API v3](https://developers.google.com/webmaster-tools/search-console-api-original/v3/)

## 更新日志

<ChangeLog />
