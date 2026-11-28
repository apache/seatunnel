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

import ChangeLog from "../changelog/connector-databricks-lakehouse.md";

# DatabricksLakehouse

此目标端通过 SQL Warehouse 将暂存数据加载到 Unity Catalog Delta 表。可使用托管卷，也可使用由 S3 或 ADLS 提供存储的外部卷。执行前需准备工作区、Warehouse、卷、目标 Catalog 和 Schema。工作区 Files API v2 处于公开预览。 [Files API](https://docs.databricks.com/api/files/v2/upload-file) · [从卷加载](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/copy-into/unity-catalog)

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `workspace` | 字符串 | 是 | - | Databricks 工作区 HTTPS 地址。 |
| `token` | 字符串 | 是 | - | 工作区 PAT 或有效 OAuth 访问令牌。 |
| `warehouse_id` | 字符串 | 是 | - | SQL Warehouse ID。 |
| `table` | 字符串 | 是 | - | 目标 Delta 表，格式 catalog.schema.table。 |
| `staging_directory` | 字符串 | 是 | - | 现有卷目录，位于 /Volumes/catalog/schema/volume 下。 |
| `load_id` | 字符串 | 是 | - | 本次加载的唯一标识，恢复同一次加载时沿用。 |
| `write_mode` | 字符串 | 否 | append | `append` 批量 COPY，`merge` 按键应用有序变更。 |
| `primary_keys` | 字符串列表 | merge 时 | [] | 可比较的输入键列，键值不可为空。 |
| `operation_column` | 字符串 | 否 | - | 仅用于 merge 的操作列，支持 INSERT、UPDATE、UPSERT 和 DELETE。 |
| `create_table` | 布尔值 | 否 | false | 首次非空提交前创建缺失的目标表。 |
| `partition_by` | 字符串列表 | 否 | [] | 创建新表时使用的标量分区列名。 |
| `schema_evolution` | 布尔值 | 否 | false | 启用 COPY 和 MERGE 的原生添加列能力。 |
| `purge_staged_files` | 布尔值 | 否 | true | 持久确认提交后才清理本作业的暂存数据。 |
| `batch_rows` | 整数 | 否 | 1000 | 单个文件行数，范围 1–10000。 |
| `batch_bytes` | 整数 | 否 | 2097152 | 单个文件 UTF-8 字节，范围 256–8388608。 |
| `max_files_per_checkpoint` | 整数 | 否 | 128 | 每个写入器检查点的文件数，范围 1–1024。 |
| `connect_timeout_ms` | 整数 | 否 | 10000 | TCP 连接时限，范围 100–300000 毫秒。 |
| `request_timeout_ms` | 整数 | 否 | 30000 | 单次请求时限，范围 100–300000 毫秒。 |
| `statement_timeout_ms` | 整数 | 否 | 300000 | 提交和轮询时限，范围 `request_timeout_ms` 至 3600000 毫秒。 |
| `poll_interval_ms` | 整数 | 否 | 500 | SQL 状态轮询间隔，范围 50–60000 毫秒。 |
| `max_retries` | 整数 | 否 | 3 | 可安全重试的文件和状态请求的额外尝试次数，范围 0–8。 |
| `max_retry_delay_ms` | 整数 | 否 | 30000 | 可接受的最大退避时长，范围 250–600000 毫秒。 |
| `tls_trust_certificate` | 字符串 | 否 | - | 可选的目标端专用 PEM 或 Base64 DER 信任证书，仍验证主机名。 |

## 写入行为

- `append` 接受 INSERT 行，使用固定不可变的暂存文件和 `force=false` 执行 COPY。
- `merge` 要求目标端并行度为 1，输入需按键保证事件顺序。INSERT 新增键，遇到已有键会报冲突。UPDATE 更新匹配行，UPSERT 更新或新增，DELETE 删除匹配行。可选操作列提供这些动作，该列不会写入目标表。
- 使用原生行类型时，同键 UPDATE_BEFORE 与 UPDATE_AFTER 合成一次 UPDATE，支持跨检查点配对。若键变化，请使用显式 DELETE 与 UPSERT。同键多次变更按输入顺序写入不同文件。
- 小数保留声明的 scale，最大 precision 为 38。支持二进制、数组、结构、字符串键映射。TIMESTAMP 对应 `TIMESTAMP_NTZ`，TIMESTAMP_TZ 保留时间点，TIME 以字符串写入。超过微秒精度的时间戳会报错。
- 每个作业使用一个输入 schema 和目标表。作业中收到 schema 变更时停止暂存后续记录。使用 `schema_evolution` 添加列需 Warehouse 支持相应 COPY 或 MERGE 语法。当前范围是基于卷的追加和有序变更。整表替换及直连云存储凭据由外部流程管理。 [Delta MERGE](https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into)

## 检查点与恢复

写入器先暂存检查点的数据。聚合提交器对已确认的文件提交 SQL 并记录语句 ID，持久化完成标记后才删除暂存数据。后续文件失败时，较早成功的文件仍然已提交。恢复沿用加载标识、输入 schema、写入器并行度和暂存目录。

暂存命名空间应专用于该次加载，恢复有效期间需保留日志。已知语句按 ID 查询执行结果。Databricks 保留终态至少 12 小时，之后可能过期。若缺少持久完成标记，语句过期后需核对之前的执行结果。持久意图缺少已确认的语句 ID 时，目标端停止并提供可在 Databricks 查询历史中核对的标识。工作区权限、OAuth 令牌颁发和暂存卷配置由外部管理。

## 示例

```hocon
sink {
  DatabricksLakehouse {
    workspace = "https://dbc-example.cloud.databricks.com"
    token = "${workspace_token}"
    warehouse_id = "abcdef0123456789"
    table = "main.analytics.events"
    staging_directory = "/Volumes/main/analytics/ingest/events"
    load_id = "events-20261128"
    write_mode = "append"
  }
}
```

<ChangeLog />
