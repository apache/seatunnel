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

import ChangeLog from '../changelog/connector-http-tableau-crm.md';

# Tableau CRM Sink

通过 Salesforce External Data API 将数据写入 CRM Analytics 数据集。一个 SeaTunnel Zeta
写入任务负责上传数据头及连续分片，检查点完成回调负责请求供应商处理并等待 `Completed`。

## 参数

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| instance_url | string | 是 | | Salesforce My Domain HTTPS 源地址，例如 `https://example.my.salesforce.com`。 |
| dataset_alias | string | 是 | | CRM Analytics 数据集 API 别名，最长 80 字符。 |
| dataset_container | string | 否 | | 应用的开发者名称或 Salesforce 应用 ID。 |
| operation | enum | 否 | APPEND | `APPEND`、`DELETE`、`OVERWRITE` 或 `UPSERT`。 |
| metadata_json | string | 条件必填 | | 原生元数据 JSON。追加、删除、更新插入模式必填。 |
| expected_rows | long | 条件必填 | | 覆盖模式下完整输入数据集的精确正数行数。 |
| append_timestamp_to_alias | boolean | 否 | false | 覆盖时在数据集别名后追加上传时间的毫秒时间戳，基础别名最多 65 字符。 |
| dataflow_id | string | 否 | | 首次上传成功后启动已预配置的 CRM Analytics 数据流 ID。 |
| api_version | string | 否 | 66.0 | 固定的 Salesforce REST API 版本。 |
| auth_mode | enum | 否 | ACCESS_TOKEN | 可选 `ACCESS_TOKEN` 或 `JWT_BEARER`。 |
| token | string | 条件必填 | | 通过密钥注入提供的 OAuth 访问令牌，用于访问令牌模式。 |
| login_url | string | 否 | https://login.salesforce.com | JWT 模式下的 Salesforce 登录源地址和受众。沙箱使用对应的 Salesforce 沙箱登录地址。 |
| client_id | string | 条件必填 | | JWT 模式下外部客户端应用的消费者密钥。 |
| username | string | 条件必填 | | JWT 模式下获准使用外部客户端应用的 Salesforce 用户名。 |
| private_key_file | string | 条件必填 | | JWT 模式下 Worker 本地的未加密 PKCS#8 RSA PEM 文件。 |
| trust_certificate | string | 否 | | Worker 本地的 X.509 CA PEM 文件或证书包，省略时使用 JVM 默认信任链。 |
| part_bytes | int | 否 | 8388608 | 单个压缩分片的字节上限，范围 1024–9999999。 |
| max_upload_bytes | int | 否 | 33554432 | 单次上传的未压缩字节上限，范围 1024–134217728。 |
| request_timeout_ms | int | 否 | 30000 | 单次请求及其读取重试的总毫秒时限，范围 100–300000。 |
| process_timeout_ms | int | 否 | 120000 | 上传准备和异步处理分别使用的毫秒时限，范围 1000–900000。 |
| poll_interval_ms | int | 否 | 1000 | 状态读取间隔毫秒数，范围 100–60000，必须小于处理时限。 |
| read_attempts | int | 否 | 3 | 单次读取的尝试次数，包含首次请求，范围 1–5。 |

使用 OAuth 访问令牌或所选组织批准的 JWT 应用。JWT 换取令牌时校验响应中的租户源地址。
请妥善保管客户端凭据和私钥文件。HTTPS 校验目标主机名，客户端禁用重定向。
旧版 SOAP 登录的停用时间见 [Salesforce 认证迁移文档](https://help.salesforce.com/s/articleView?id=005387171&type=1)。

## 数据集操作

| 操作 | 输入要求 |
| --- | --- |
| APPEND | 插入行，元数据与数据集一致，省略唯一 ID 属性。 |
| DELETE | 输入仅一个非空 Text 唯一 ID 列，允许 INSERT 和 DELETE 行类型。 |
| UPSERT | 输入包含一个非空 Text 唯一 ID 列及与数据集一致的元数据，允许 INSERT 和 UPDATE_AFTER。 |
| OVERWRITE | 完整数据集的插入行，使用 BATCH 作业、并行度 1，并省略 `checkpoint.interval`。 |

所有操作使用并行度 1。追加、删除和更新插入在检查点或批作业结束时形成一次上传。
每次处理均占用供应商针对单个数据集的配额。

覆盖模式要求准确提供 `expected_rows` 行。行数不足时触发手动保存点，会在开始上传前失败。
达到声明行数的保存点可以发布快照。多出的记录会被拒绝。
如果额外的数据在保存点已达到声明行数之后到来，Salesforce 可能已处理该快照。
请使用已知总行数的稳定有界输入，并在加载期间独占目标数据集。

## CSV 与元数据

连接器生成 UTF-8 逗号分隔 CSV，使用 CRLF 作为记录结尾，字段中嵌入的双引号按 CSV 规则转义。
空值使用空字段，空字符串使用带引号的空字段，目标解释由 Salesforce 元数据决定。
元数据需包含一个对象，字段顺序与输入 schema 一致。省略 `numberOfLinesToIgnore` 或设置为 0
会生成无表头 CSV，设为 1 会同时生成表头。覆盖未提供元数据时带表头上传，Salesforce 将值解释为 Text。

Text 保留标量内容并检查声明精度。Numeric 需指定默认值、精度和小数位数。
需要舍入或超出上限的数值会被拒绝。Date 使用元数据中声明的日期格式。
Text 类型的二进制值使用 Base64。复杂输入请先在上游展平。
整份 CSV 先生成单个 gzip 流，再分割成最多 1024 个连续分片。
参见 [Salesforce 元数据和 CSV 格式](https://developer.salesforce.com/docs/analytics/bi-dev-guide-ext-data/guide/bi-ext-data-schema-reference.html)。

## 处理与恢复

每条上传回执由作业、租户、数据集、输入位置和完整 CSV 指纹确定。完成分片后检查点保存
上传头和分片 ID，状态中不保存源数据字节。处理前，提交器再次校验归属、分片 ID 和编号。
供应商报错、取消或带告警完成时作业失败。

普通批作业最终屏障可能不持久化检查点。同一作业 ID 和输入位置重放时，连接器以有界的上传文件名查询，
确认指纹相同且已提交或完成的上传。查询歧义、输入变化，或没有持久化回执的未处理文件会使作业暂停在错误处，
需先核对实际结果。新作业 ID 代表一次独立加载。由于 Salesforce 文件名允许重复，延迟响应可能遗留待核对的
上传头。对同一目标启动新作业前请先核对未完成上传，恢复时保持上游行序稳定。

配置数据流 ID 时，首次上传完成后启动指定的现有数据流。数据流定义由 Salesforce 管理。
数据流启动响应不明确时需要核对，恢复上传时不会再次启动数据流。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
sink {
  TableauCRM {
    source_table_name = "complete_snapshot"
    instance_url = "https://example.my.salesforce.com"
    token = "${salesforce_access_token}"
    dataset_alias = "Quarterly_Inventory"
    operation = "OVERWRITE"
    expected_rows = 25000
  }
}
```

参见 [Salesforce External Data API](https://developer.salesforce.com/docs/analytics/bi-dev-guide-ext-data/guide/bi-ext-data-overview.html)
和[上传配额](https://developer.salesforce.com/docs/analytics/bi-dev-guide-ext-data/guide/bi-ext-data-limits.html)。

## 变更日志

<ChangeLog />
