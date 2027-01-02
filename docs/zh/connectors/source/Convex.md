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

import ChangeLog from '../changelog/connector-http-convex.md';

# Convex Source

通过 SeaTunnel Zeta 的单个扫描任务读取 Convex 文档与变更。Convex 部署需要启用流式导出，
部署密钥需要拥有数据查看权限。

## 参数

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| deployment_url | string | 是 | | Convex 部署的 HTTPS 源地址，例如 `https://example.convex.cloud`。 |
| token | string | 是 | | 通过密钥注入提供的 Convex 部署访问密钥。 |
| allow_self_hosted | boolean | 否 | false | 允许显式配置 `*.convex.cloud:443` 之外的 HTTPS 地址。 |
| trust_certificate | string | 否 | | Worker 本地的 X.509 CA PEM 文件。省略时使用 JVM 默认信任配置。 |
| read_mode | enum | 否 | SNAPSHOT | 可选 `SNAPSHOT`、`SNAPSHOT_AND_DELTAS` 或 `STREAMING`。 |
| component_paths | list | 否 | [] | 默认选择所有组件。列表中的空字符串代表根组件。 |
| table_names | list | 否 | [] | 所选组件下的精确表名。空列表选择全部可见表。 |
| start_cursor | long | 否 | | 增量模式下使用的排他型纳秒游标，允许为零。 |
| max_pages | int | 否 | 4096 | 单次快照或追赶当前增量的页数上限，范围为 1–20000。 |
| poll_interval_ms | int | 否 | 1000 | 流模式追赶到最新位置后等待的最短毫秒数。 |
| request_timeout_ms | int | 否 | 30000 | 单页请求、重试和解析的总毫秒上限。 |
| min_request_interval_ms | int | 否 | 100 | 前一次请求尝试结束后到下一次尝试的最短毫秒数，必须小于请求时限。 |
| max_attempts | int | 否 | 4 | 单次读取的尝试次数，包括首次请求，范围为 1–6。 |
| max_response_bytes | int | 否 | 8388608 | 解码后响应的字节上限，范围为 1024–33554432。 |

## 输出与恢复

| 列名 | SeaTunnel 类型 | 值 |
| --- | --- | --- |
| component | STRING | Convex 组件路径，空字符串代表根组件。 |
| table_name | STRING | 表名。 |
| document_id | STRING | Convex 原生文档 ID。 |
| change_timestamp_ns | BIGINT | 文档的原生纳秒时间戳。 |
| operation | STRING | `SNAPSHOT`、`UPSERT` 或 `DELETE`。 |
| payload | STRING | 含原生元数据的完整供应商 JSON 记录。 |

快照输出行类型为 `INSERT`，增量写入为 `UPDATE_AFTER`，删除为 `DELETE`。
删除记录可能只包含文档身份和导出元数据。`payload` 保留供应商的导出 JSON 表示，
如 Convex Int64 值在负载内表示为字符串。外层时间戳和检查点游标保留完整的 64 位精度。

`SNAPSHOT_AND_DELTAS` 获取固定时点的快照，随后读取增量直至追赶到供应商当前末尾。
`STREAMING` 持续获取后续变更，用于流作业。设置 `start_cursor` 会跳过快照并从该位置之后读取。
扫描启动时固定所选表，重新扫描可纳入新建表。

检查点保存所选表、固定快照、供应商游标及未完成页的进度。重放页变化或供应商游标过期时，
作业失败。恢复时使用原部署与表选择。读取重试受总请求时限约束，HTTPS 校验证书和主机名，
客户端禁用重定向。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Convex {
    deployment_url = "https://example.convex.cloud"
    token = "${convex_access_token}"
    read_mode = "SNAPSHOT_AND_DELTAS"
    component_paths = [""]
    table_names = ["items"]
  }
}
sink {
  Console {}
}
```

参见 [Convex 部署认证](https://docs.convex.dev/http-api/)和
[Convex 类型](https://docs.convex.dev/database/types)。

## 变更日志

<ChangeLog />
