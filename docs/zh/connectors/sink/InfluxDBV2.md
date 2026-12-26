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

import ChangeLog from '../changelog/connector-http-influxdb-v2.md';

# InfluxDB 2.x

在 SeaTunnel Zeta 作业中使用 `InfluxDBV2` 将插入行写入原生 InfluxDB 2.x 存储桶。通过 SeaTunnel 插件安装脚本安装 `connector-http-influxdb-v2`。

## Sink 选项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `url` | String | 是 | — | HTTP 或 HTTPS 根地址，不带路径前缀、内嵌凭据、查询串或片段。 |
| `token` | String | 是 | — | InfluxDB 原生 API 令牌。 |
| `organization` | String | 二选一 | — | 原生组织名称。 |
| `organization_id` | String | 二选一 | — | 原生 16 位十六进制组织 ID。 |
| `bucket` | String | 是 | — | 目标存储桶名称。 |
| `measurement` | String | 二选一 | — | 固定 measurement 名称。 |
| `measurement_field` | String | 二选一 | — | 包含 measurement 名称的字符串输入列或嵌套路径。 |
| `time_field` | String | 否 | 处理时间 | 为数据点提供时间戳的输入列或嵌套路径。 |
| `precision` | String | 否 | ns | 时间戳精度，可选 `ns`、`us`、`ms`、`s`。 |
| `tag_fields` | Array[String] | 否 | [] | 写入标签的输入列或嵌套路径。 |
| `value_fields` | Array[String] | 是 | — | 写入字段的输入列或嵌套路径，至少选择一项。 |
| `create_bucket` | Boolean | 否 | false | 精确查找目标存储桶，缺失时创建。 |
| `retention_seconds` | Long | 否 | 0 | 新存储桶的保留秒数。0 表示无限期保留。非零值要求 `create_bucket`，范围 3600 至 9223372036。 |
| `batch_rows` | Integer | 否 | 1000 | 单个写入请求最多包含的数据点数，范围 1 至 100000。 |
| `batch_bytes` | Integer | 否 | 1048576 | 未压缩 UTF-8 写入请求的最大字节数，范围 64 至 16777216。 |
| `connect_timeout_ms` | Integer | 否 | 10000 | TCP 连接超时，范围 100 至 300000 毫秒。 |
| `request_timeout_ms` | Integer | 否 | 30000 | 单次 HTTP 请求时限，范围 100 至 300000 毫秒。 |
| `operation_timeout_ms` | Integer | 否 | 120000 | 整个批次的时限，包含建桶与重试。最小为 `request_timeout_ms`，最大为 600000 毫秒。 |
| `max_retries` | Integer | 否 | 3 | 符合重试条件时允许的额外尝试次数，范围 0 至 8。 |
| `max_retry_delay_ms` | Integer | 否 | 60000 | 允许的最大退避时长，范围 250 至 600000 毫秒。 |
| `tls_trust_certificate` | String | 否 | — | 可选的 Sink 专用 PEM 或 Base64 DER X.509 信任锚。HTTPS 始终校验证书主机名。 |

`organization` 和 `organization_id` 二选一，`measurement` 和 `measurement_field` 二选一。

## 认证与存储桶

通过部署环境的密钥机制提供令牌。流量离开可信网络时使用 HTTPS。令牌需要目标存储桶的写入权限。启用 `create_bucket` 时，还需要查找和创建存储桶的权限。如果创建前需要按名称解析组织，还需要读取组织的权限。InfluxDB Cloud (TSM) 根据令牌确定目标组织，请配置对应的组织 ID 和区域服务地址。

选择启用后，连接器在首次提交非空批次前查找指定组织下的同名存储桶，缺失时创建。已有桶的保留策略继续生效。若创建响应的结果不明确，连接器会重新读取，确认指定组织下的同名存储桶确实存在后才写入。

## 数据点映射

列选择项可以是顶层列的准确名称，也可以是以 `/` 开头、逐级访问嵌套行的 JSON Pointer。路径片段中的 `~` 与 `/` 分别写成 `~0` 与 `~1`。最后一级列名作为 InfluxDB 标签键或字段键。两个列表中选出的键不能重复。

标签由标量值转换为字符串，跳过空值和空字符串。字段支持字符串、布尔值、有符号整数和有限浮点数。DECIMAL 采用 InfluxDB 的 binary64 浮点表示。需要逐位保留十进制数字时，先在上游转成字符串。连接器跳过空字段，每个点须至少保留一个非空字段。Measurement 名称不可用 `#` 或 `_` 开头。标签和字段键不可用 `_` 开头，也不可使用保留键 `time`。文本不能包含换行符或其他控制字符。

`time_field` 支持 `DATE`、`TIMESTAMP`、`TIMESTAMP_TZ` 和整数 epoch。日期按 UTC 天的起点转换，无时区时间戳按 UTC 解析，带偏移量的时间戳换算为 UTC。整数已经采用 `precision` 指定的单位，日期和时间戳向下取整到该精度。省略 `time_field` 时，写入器在加入批次前分配当前处理时间。作业可能重放数据时，宜使用稳定的输入时间戳。连接器拒绝 CDC 更新、删除事件和作业内 schema 变更。

## 交付与恢复

每个写入器在触及点数或字节限制、收到引擎刷新信号，以及确认检查点之前发送批次。对 InfluxDB OSS，HTTP 204 表示同步写入完成。对 InfluxDB Cloud，HTTP 204 表示请求已入队，数据稍后才能查询。

连接器在预算内重试 HTTP 429，以及带有效 `Retry-After` 的原生 HTTP 503。重试沿用相同的点字节和时间戳。HTTP 400 和 422 可能表示部分成功。收到这两种响应、发送后无法确认结果或遇到其他永久错误时，写入器会失败。重新执行前请检查目标存储桶。关闭或中止写入器时，缓冲区中尚未提交的点被丢弃。

检查点恢复可能重放上游数据。InfluxDB 以 measurement、标签集合与时间戳共同标识数据点。同一标识的点再次写入时，字段集合会合并，同名字段采用后写的值。若用处理时间作为时间戳，重放可能生成额外数据点。该连接器不提供事务或精确一次写入。

## 示例

输入包含 `metric_name`、`observed_at`、`site`、嵌套行 `device.model`、`reading`、`healthy` 和 `display_name`。示例以毫秒精度写入输入时间戳，并从每行读取 measurement 名称。

```hocon
sink = [
  InfluxDBV2 {
    url = "https://influxdb.example.com:8086"
    token = ${INFLUXDB_TOKEN}
    organization = "operations"
    bucket = "telemetry"
    measurement_field = "metric_name"
    time_field = "observed_at"
    precision = "ms"
    tag_fields = ["site", "/device/model"]
    value_fields = ["reading", "healthy", "display_name"]
  }
]
```

[InfluxDB 写入 API](https://docs.influxdata.com/influxdb/v2/api/write/) · [InfluxDB 行协议](https://docs.influxdata.com/influxdb/v2/reference/syntax/line-protocol/)

<ChangeLog />
