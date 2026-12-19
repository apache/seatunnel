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

import ChangeLog from '../changelog/connector-meilisearch.md';

# Meilisearch

此 Sink 将文档分批写入 Meilisearch 索引。每条 INSERT 或 UPDATE_AFTER 记录都会替换具有相同主键的整个文档。请使用已有的索引，并确保索引主键与源字段一致。

## 支持的版本

已在 Zeta 引擎的批处理模式下使用 Meilisearch 1.59.0 进行测试。

## Sink 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| host | string | 是 | | Meilisearch 服务的基础 URL。 |
| index | string | 是 | | 目标索引的 UID。 |
| primary_key | string | 是 | | 源数据中用作稳定文档 ID 的字段，值不能为空。 |
| api_key | string | 否 | | 具有写入文档和读取任务状态权限的密钥。 |
| batch_size | int | 否 | 100 | 单次请求包含的最大文档数。 |
| max_batch_bytes | int | 否 | 5242880 | 单次请求的最大 UTF-8 字节数，包括方括号和逗号。 |
| request_timeout | int | 否 | 30000 | 从提交一批文档到等待索引任务完成的总超时时间，单位为毫秒。 |

若加入下一条文档会超出 `max_batch_bytes`，Sink 会先提交当前批次。若单条文档加上方括号就已超出限制，作业将失败。Sink 不会发送该文档，错误信息也不会包含文档内容。

提交文档或轮询任务时，Sink 接收的每个 HTTP 响应体最大为 64 KiB。若超过此限制，当前批次会失败，检查点无法推进。

## 示例

```hocon
sink {
  Meilisearch {
    host = "http://localhost:7700"
    index = "products"
    primary_key = "sku"
  }
}
```

## 检查点与重放

HTTP 202 表示 Meilisearch 已将任务加入队列。处理检查点时，Sink 会提交缓冲区中的记录并等待索引任务成功。任务失败、被取消或等待超时都会使本次执行失败。即使提交请求的响应丢失，Meilisearch 也可能已经写入了文档。如果 Sink 在超时前收到了任务 UID，可以用该 UID 查询任务状态。

恢复时可能会重复提交同一文档。对于同一个 ID，应让同一个写入者按可重现的顺序提交所有更新。例如，故障前已写入版本 1 和版本 2，重放期间读者可能再次读到版本 1，恢复完成后再读到版本 2。如果其间另一个作业写入了版本 9，重放可能会将它覆盖。Meilisearch 按收到替换请求的顺序写入，不会比较文档中的版本字段。

## 变更日志

<ChangeLog />
