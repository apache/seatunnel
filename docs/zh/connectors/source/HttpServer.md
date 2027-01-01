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

import ChangeLog from '../changelog/connector-http-server.md';

# HttpServer

`HttpServer` Source 在流任务 worker 上接收 HTTP/1.1 POST 和 PUT 请求。Source 并行度设为 1，客户端向该 worker 的指定地址、端口和精确路径发送请求。每个端口由一个作业独占。HTTPS 使用 worker 本地 PKCS12 密钥库，明文 HTTP 只允许绑定回环地址。

## 参数

| 参数 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `bind_address` | string | 127.0.0.1 | Worker 的 IP 字面量。非回环地址须启用 TLS 和 token。 |
| `port` | int | - | 必填，监听端口为 1 至 65535。 |
| `path` | string | / | HTTP 请求的精确路径，不含查询参数。 |
| `format` | string | json | 可选 `json`、`ndjson`、`text` 或 `binary`。 |
| `ack_mode` | string | checkpoint | `checkpoint` 等待 Source 检查点。`admission` 确认已接纳到内存。 |
| `token` | string | - | 可选 bearer token。绑定非回环地址时必填。 |
| `tls_keystore_path` | string | - | Source worker 上包含证书和私钥的 PKCS12 密钥库绝对路径。 |
| `password` | string | - | 密钥库和私钥的密码，须与密钥库路径同时配置。 |
| `max_request_bytes` | int | 1048576 | 传输与解码后的请求体独立上限，范围为 1 至 8388608 字节。 |
| `max_pending_requests` | int | 64 | 等待发布或确认的请求标识数量上限，范围为 1 至 256。 |
| `max_buffer_bytes` | int | 16777216 | 待发布记录的计费上限，范围为 1024 至 67108864 字节。 |
| `max_concurrent_requests` | int | 8 | 并行 HTTP 处理数上限，范围为 1 至 32。 |
| `read_timeout_ms` | int | 10000 | 接收请求的总时间上限，包括 TLS 握手，范围为 1 至 120000 毫秒。 |
| `ack_timeout_ms` | int | 60000 | 单连接等待检查点确认的时间上限，范围为 1 至 300000 毫秒。 |
| `max_recent_receipts` | int | 1024 | 去重记录保留数，范围为 `max_pending_requests` 至 4096。 |

总配置预算按 `4 × max_request_bytes × max_concurrent_requests + max_buffer_bytes` 计算，上限为 256 MiB。队列计费包含记录大小和每条记录的元数据，每个请求最多解码 1024 条记录。请求体可用无压缩或 gzip。

## 输出记录

每个有效请求可产生零条或多条记录。JSON 接受单个对象或对象数组，NDJSON 每个非空行包含一个 JSON 对象。Text 按换行拆分并保留空白行。Binary 将完整解压内容作为一条记录，即使内容为零字节。文本和 JSON 采用 UTF-8。请求数据完整校验后才会进入队列。

| 列 | 类型 | 内容 |
| --- | --- | --- |
| `request_id` | STRING | 通过检查的 `X-Request-Id` 或自动生成的 UUID。 |
| `record_index` | INT | 请求内记录序号，从 0 开始。 |
| `method` | STRING | POST 或 PUT。 |
| `path` | STRING | 配置的请求路径。 |
| `content_type` | STRING | 不含参数的媒体类型，缺省时为 null。 |
| `data` | STRING | 文本或完整 JSON 对象，二进制记录为 null。 |
| `bytes` | BYTES | 二进制记录解压后的精确字节，文本和 JSON 为 null。 |

## 确认和恢复

建议客户端发送稳定的 `X-Request-Id`，最多 128 个字符，可使用字母、数字、点、下划线、冒号和连字符。HTTP 202 回显请求标识，并在 `X-SeaTunnel-Ack` 中返回 `checkpoint` 或 `admission`。

默认 `checkpoint` 模式需要流任务定期触发检查点。只有该请求的所有记录都已发布、且覆盖全部记录的检查点已完成，Source 才会回复成功。若要确认下游提交，仍需读取下游或业务状态。等待超时可返回 504，原请求之后仍可能完成。使用 `admission` 模式时，202 表示已接纳到内存，Worker 在发布前故障可能丢失该请求。

在回执保留范围内，使用相同标识重试相同解码请求将复用确认。若相同标识对应不同请求，则返回 409。超过回执保留数量的标识可以重新接纳。恢复时从指定保存点载入已完整发布的近期回执。连接和待发布请求体属于临时状态，未获确认的部分发布请求可整批重试，需要去重时使用 `request_id` 和 `record_index`。生产者在获取自身业务所需的确认前应持久保留请求。待处理队列满时返回 503，所有连接处理线程均忙时，新连接可能在收到 HTTP 响应前关闭。

此连接器提供请求接收与 Source 确认。同步返回由下游数据生成的业务响应需要有相应契约的服务。

## 示例

~~~hocon
env {
  job.mode = "STREAMING"
  parallelism = 1
  checkpoint.interval = 5000
}
source {
  HttpServer {
    port = 8080
    path = "/ingest"
    format = "json"
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
