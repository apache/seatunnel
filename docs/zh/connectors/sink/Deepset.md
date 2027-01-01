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
import ChangeLog from '../changelog/connector-http-deepset.md';

# Deepset

Deepset Sink 将数据行以 UTF-8 Markdown 文件上传到 Haystack Enterprise Platform 工作空间。Sink 并行度设为 1。API 密钥需能读取工作空间并创建文件。覆盖和去重模式还需要读取文件列表的权限。 [文件上传 API](https://deepsetcloud.readme.io/reference/upload_file_api_v1_workspaces__workspace_name__files_post) · [文件查询 API](https://deepsetcloud.readme.io/reference/list_files_api_v1_workspaces__workspace_name__files_get)

## 输入

输入需要一个非空 STRING 文档键和一个 STRING Markdown 内容列，默认列名为 `document_key` 和 `content`。内容列以外的所有字段（包括文档键）都会转为保留类型的 JSON 元数据。其它文件类型可由上游提取为 Markdown。输入中的文件 URL 作为元数据保留，连接器只访问所配置工作空间的 API。

文件名为 `seatunnel-<digest>.md`，由工作空间 ID、`file_namespace` 和文档键确定。每个独立的文档集合使用稳定的命名空间。连接器写入保留元数据键 `seatunnel_document_id` 和 `seatunnel_document_fingerprint`，用于确认文档及其精确版本。

## 写入模式

| 模式 | 行为 |
| --- | --- |
| `APPEND` | 使用原生 `FAIL`。已经存在相同键的文件时，任务报同名冲突。 |
| `APPEND_DEDUP` | 使用原生 `FAIL`。只有完整查询能确认唯一归属的文件，且版本指纹与字节长度一致时，才接受现有文件。相同键的内容变更仍会报冲突。 |
| `KEEP` | 使用原生 `KEEP`，允许多个同名副本。引擎重放可能产生新副本。 |
| `OVERWRITE` | 写入前确认同名文件是唯一且属于当前文档。版本相同则沿用，版本有变更则调用原生覆盖。 |

所有模式支持 INSERT。只有 `OVERWRITE` 额外支持完整替换文档的 UPDATE_AFTER。DELETE、UPDATE_BEFORE 或运行中变更输入 schema 会明确失败。覆盖作用于单个文档键。覆盖用的命名空间由单个任务独占，供应商同名覆盖接口没有对并发写入做条件隔离。 [原生上传模式](https://deepsetcloud.readme.io/reference/synchronous-client)

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | string | 是 | | Haystack Enterprise Platform API 密钥。 |
| `workspace` | string | 是 | | 精确的工作空间名称。 |
| `file_namespace` | string | 是 | | 当前文档集合的稳定命名空间。 |
| `endpoint` | string | 否 | `https://api.cloud.deepset.ai` | HTTPS 源地址，无 API 路径。美国区域地址为 `https://api.us.deepset.ai`。 |
| `trust_certificate` | string | 条件必填 | | 自定义 HTTPS 地址需要 Worker 本地 X.509 PEM 文件。 |
| `document_key_field` | string | 否 | `document_key` | 文档键对应的 STRING 列。 |
| `content_field` | string | 否 | `content` | Markdown 内容对应的 STRING 列。 |
| `write_mode` | enum | 否 | `APPEND_DEDUP` | 以上四种模式之一。 |
| `max_document_bytes` | integer | 否 | `16777216` | 单文件 UTF-8 字节数上限，范围 1–200000000。 |
| `max_metadata_bytes` | integer | 否 | `32766` | 单个元数据对象 UTF-8 字节数上限，范围 256–32766。 |
| `max_response_bytes` | integer | 否 | `1048576` | 解码后单个 HTTP 响应字节数上限，范围 1024–8388608。 |
| `request_timeout_ms` | integer | 否 | `30000` | 每次 HTTP 操作的时限，包含读取重试，范围 100–300000 毫秒。 |
| `max_read_attempts` | integer | 否 | `4` | 单次只读操作尝试数，包含首次，范围 1–6。 |

## 写入确认与恢复

收到 HTTP 201 和有效文件 ID，或去重时确认完全相同的现有版本后，当前写入才算完成。索引构建异步进行。检查点保存工作空间身份和输入范围，恢复后在下次上传前重新确认工作空间 ID。

连接器仅重试 GET。缺少有效上传回执或结果不确定时，任务会失败。重启前应在 Haystack Enterprise Platform 内核实对应文件，引擎级重试可能重放输入，供应商覆盖也没有可阻止旧请求延迟生效的机制。覆盖任务需要先人工确认不确定结果时，应禁用自动任务重试。

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
  job.retry.times = 0
}
sink {
  Deepset {
    plugin_input = ["documents"]
    token = ${DEEPSET_TOKEN}
    workspace = "my-workspace"
    file_namespace = "product-documents"
    write_mode = "APPEND_DEDUP"
  }
}
```

## 变更日志

<ChangeLog />
