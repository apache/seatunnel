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

import ChangeLog from '../changelog/connector-http-customerio.md';

# CustomerIO Sink

使用 Customer.io Track v2 新建或更新人员属性，或写入人员事件。Sink 通过 HTTPS 向指定的工作区区域发送批次。

## 配置项

| 参数 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| operation | 是 | | `person_identify` 或 `person_event`。 |
| username | 是 | | 用于 Basic 认证的 Track API Site ID。 |
| password | 是 | | 用于 Basic 认证的 Track API 密钥。 |
| region | 否 | US | `US` 使用 `track.customer.io`，`EU` 使用 `track-eu.customer.io`。 |
| batch_size | 否 | 100 | 单批最大记录数，范围 1 至 500。实际记录数还受编码字节上限约束。 |
| connect_timeout_ms | 否 | 10000 | TCP 连接超时，范围 1 至 120,000 毫秒。 |
| read_timeout_ms | 否 | 30000 | Socket 读取超时，范围 1 至 120,000 毫秒。 |
| request_deadline_ms | 否 | 120000 | 批量请求总时限，范围 1 至 600,000 毫秒。 |
| max_response_bytes | 否 | 8388608 | 部分成功响应传输和解压后分别限长，范围 1,024 至 33,554,432 字节。 |
| tls_trust_certificate | 否 | JVM 信任库 | Worker 上 PEM 或 DER 信任锚的绝对路径。TLS 始终校验所选主机名。 |

两种模式均要求提供非空 STRING 列 `person_email`，工作区须允许使用邮箱作为标识。`person_identify` 接受新增和更新后的记录，其余列作为人员属性。`person_event` 接受新增，要求非空 STRING 列 `event_name`，最多 100 个 UTF-8 字节。可选 `event_id` 为大写 ULID，可选 `timestamp` 为整数 Unix 秒。其余列保留其 JSON 类型作为事件属性。为空的事件 ID 或时间戳会省略，由接口确定默认值。其他变更类型会使写入失败。

单条记录不得超过 32,000 个 UTF-8 字节，批量 JSON 外层结构达到 500,000 字节前拆批。达到批量阈值、收到引擎刷新信号或执行 Checkpoint 时发送，包括正常结束的 Checkpoint。HTTP 200 表示接口接受整个批次。HTTP 207 时，可通过 Zeta 的 Sink 错误处理按索引路由被拒绝的行，其余行视为已接受。未配置错误处理时作业失败。部分响应畸形、请求结果未知或其他 HTTP 状态都会使批次失败，连接器不会自动重发此批。取消作业时丢弃未发送数据，并停止等待正在执行的请求。

Track 请求先于 SeaTunnel Checkpoint 完成而生效。作业从之前的 Checkpoint 恢复时可能重放输入。Customer.io 文档将同一大写 ULID 的事件去重窗口限定为 30 天。需要重放的场景应为每个原始事件分配并保存独立 ULID。更新人员属性不会使工作区自动化的后续操作具有事务性。

```hocon
sink {
  CustomerIO {
    plugin_input = "orders"
    operation = "person_event"
    username = "${customer_track_site}"
    password = "${customer_track_key}"
    region = "US"
    batch_size = 100
  }
}
```

[Customer.io Track API](https://docs.customer.io/integrations/api/track/)

## 变更日志

<ChangeLog />
