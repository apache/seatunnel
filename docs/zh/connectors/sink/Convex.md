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

# Convex Sink

按输入顺序向 Convex 部署的一个根组件表写入。使用 SeaTunnel Zeta，作业并行度为 1。
部署密钥需要拥有数据查看和备份导入权限。目标表的 schema 校验须接受写入模式所用的字段及类型。

## 参数

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| deployment_url | string | 是 | | Convex 部署的 HTTPS 源地址。 |
| token | string | 是 | | 通过密钥注入提供的 Convex 部署访问密钥。 |
| table_name | string | 是 | | 根组件下的精确目标表名。 |
| write_mode | enum | 否 | APPEND | 可选 `APPEND`、`APPEND_DEDUP` 或 `OVERWRITE`。 |
| primary_keys | list | 条件必填 | [] | `APPEND_DEDUP` 模式下的 1–15 个有序字段路径，不能重复。用点号表示嵌套字段。 |
| append_event_id_field | string | 否 | | `APPEND` 或 `OVERWRITE` 模式下稳定、唯一、非空的标量事件 ID 字段，支持点号路径。 |
| overwrite_epoch_millis | long | 条件必填 | | `OVERWRITE` 模式必须指定的正数 UTC 毫秒代次，最大到公元 9999 年。 |
| manage_indexes | boolean | 否 | true | 创建缺失的原生索引。已存在的索引定义不兼容时作业失败。 |
| batch_size | int | 否 | 100 | 单个写入批次的记录数，范围 1–500，编码后同时受 4 MiB 上限约束。 |
| setup_timeout_ms | int | 否 | 120000 | 目标检查、索引就绪和覆盖准备的总毫秒上限，范围 100–900000。 |
| overwrite_validation_max_pages | int | 否 | 4096 | 覆盖前检查的快照页数上限，范围 1–20000。 |
| allow_self_hosted | boolean | 否 | false | 允许显式配置 `*.convex.cloud:443` 之外的 HTTPS 地址。 |
| trust_certificate | string | 否 | | Worker 本地的 X.509 CA PEM 文件。省略时使用 JVM 默认信任配置。 |
| request_timeout_ms | int | 否 | 30000 | 单次请求的总毫秒上限，包含请求间隔与读取重试。 |
| min_request_interval_ms | int | 否 | 100 | 前一次请求尝试结束后到下一次尝试的最短毫秒数。 |
| max_attempts | int | 否 | 4 | 只读请求的尝试次数，包括首次请求，范围 1–6。 |
| max_response_bytes | int | 否 | 8388608 | 准备阶段读取响应解码后的字节上限，范围 1024–33554432。 |

## 写入模式

- `APPEND` 接受 `INSERT`。内容相同的输入行也会分别生成文档。写入端保存生成的
  `seatunnelEventId`。指定稳定事件 ID 字段后，重放相同事件 ID 定位到同一文档，
  该字段必须唯一标识一次逻辑事件。
- `APPEND_DEDUP` 接受 `INSERT`、`UPDATE_AFTER` 和 `DELETE`。插入和更新按有序复合键
  替换完整文档，删除只发送键字段。在上游处理更新前镜像。主键变化时，显式删除旧键后写入新键。
- `OVERWRITE` 接受 `INSERT`，要求独占使用按代次管理的目标表。写入前检查完整目标快照，
  发现未纳管的文档或更高代次即失败。写入端删除 `fivetran.synced` 严格小于本次代次的文档，
  将新文档标记为本次代次。输入 schema 需预留 `seatunnelEventId` 和 `fivetran` 字段。
  每次独立覆盖使用更高代次，同一作业恢复使用原代次。目标表在加载期间可能只包含部分新数据。
  作业执行期间目标表不得有其他写入或索引修改。

写入前检查原生主键索引的精确定义。覆盖模式还要求供应商的原生同步时间索引。
`manage_indexes` 可创建缺失的索引，连接器会等待所需索引就绪。

## 文档格式与投递

输入字段对应目标文档字段。如需解包 Convex Source 的 `payload` 等外层字段，请显式使用转换。
SeaTunnel 整数编码为 Convex Int64，浮点数编码为 Float64，字节编码为原生二进制。
小数和日期时间保留为字符串。支持空值、嵌套行、数组和字符串键映射。
Convex 管理自己的保留字段。单条编码后的操作不超过 1 MiB，嵌套和集合大小也受限。

检查点先刷新待写批次，再保存已确认的初始化状态。恢复已确认的覆盖作业时会跳过删除。
请求超时、断开或未收到写入确认时，供应商可能已写入部分或全部记录。作业失败，连接器停止提交后续批次。
在同一目标表启动新的独立作业前，应先核对结果不明确的请求。未指定稳定事件 ID 的追加重放可能产生重复行，
投递语义为至少一次。HTTPS 校验部署主机名，客户端禁用重定向。

## 示例

```hocon
sink {
  Convex {
    source_table_name = "item_changes"
    deployment_url = "https://example.convex.cloud"
    token = "${convex_access_token}"
    table_name = "items"
    write_mode = "APPEND_DEDUP"
    primary_keys = ["tenant.id", "item_id"]
  }
}
```

参见 [Convex 类型](https://docs.convex.dev/database/types)和
[部署接口权限范围](https://docs.convex.dev/deployment-api/)。

## 变更日志

<ChangeLog />
