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

import ChangeLog from '../changelog/connector-http-curve.md';

# Curve

在 SeaTunnel Zeta 批作业中使用 `Curve`，从 DefiLlama 读取 Curve Finance 的完整 Plume Mainnet TVL 对象。通过 SeaTunnel 插件安装脚本安装 `connector-http-curve`。每个作业由一个活动读取器输出一条聚合记录。

## 输出

| 列 | 类型 | 值 |
| --- | --- | --- |
| `protocol` | STRING | `curve-finance` |
| `chain` | STRING | `Plume Mainnet` |
| `record` | STRING | `chainTvls["Plume Mainnet"]` 下的完整对象 |

记录包含供应商返回的 TVL 历史、代币余额、代币美元价值和其他字段。保留原生数字精度、秒级时间戳和空值。连接器流式跳过其他链，并在校验完整个响应后输出所选对象。

## 接口

默认请求 `GET https://api.llama.fi/protocol/curve-finance`。配置 `access_key` 后，请求 `GET https://pro-api.llama.fi/api/protocol/curve-finance`，仅向 Pro 接口发送 `x-api-key` 请求头。请通过部署环境的密钥存储提供密钥。

## 连接器选项

所有选项均为可选。

| 名称 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `access_key` | String | — | 可选 DefiLlama Pro API 密钥。省略时读取公共接口。 |
| `tls_trust_certificate` | String | 系统信任库 | 仅本连接器使用的 PEM 或 base64 DER X.509 信任锚。保留 HTTPS 主机名校验。 |
| `connect_timeout_ms` | Integer | 10000 | TCP 连接超时。 |
| `request_timeout_ms` | Integer | 30000 | 单次流式 HTTPS 请求期限。 |
| `operation_timeout_ms` | Integer | 180000 | 所有尝试和重试等待的总期限。 |
| `max_retries` | Integer | 3 | 读取的额外尝试次数上限。 |
| `max_retry_delay_ms` | Integer | 120000 | 允许等待的最长限流或重试延迟。 |
| `max_response_bytes` | Integer | 67108864 | 线上字节数和解压后字节数分别使用此上限。允许的最大配置为 134217728。 |
| `max_record_bytes` | Integer | 16777216 | 选中记录的 UTF-8 字节上限。最多配置 67108864，且受响应上限约束。 |

## 恢复

若在响应完整读取之前创建保存点，恢复后会请求当前聚合对象。已完成的检查点恢复为终态，直接完成读取。恢复需使用与原作业相同的接口和凭据范围。后续请求可能读到供应商更新的历史数据。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Curve {}
}
sink {
  Console {}
}
```

<ChangeLog />
