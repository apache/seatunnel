import ChangeLog from '../changelog/connector-google-drive.md';

# GoogleDrive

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

## 描述

只读批处理源连接器，扫描“我的云端硬盘”中的一个文件夹及其所有后代，并为每个可见文件输出一行。
元数据模式下只生成文件清单，不发出任何下载请求；开启 `include_content = true` 时会下载普通文件，
并将 Google 文档、表格和幻灯片导出为 PDF。文件夹仅用于遍历，不会输出为行。

连接器只使用一个 split，由单个 reader 负责遍历、下载和重试，因此实际源并行度为 1。

## 支持的引擎

SeaTunnel Zeta、Flink、Spark。

## 主要功能

- 仅支持有界批处理作业。
- 读取单个根文件夹及其所有后代，按文件夹 ID 记录已访问集合以避免循环。
- 仅支持通过服务账号访问“我的云端硬盘”。不支持共享云端硬盘和用户 OAuth；快捷方式会被跳过。
- 元数据模式不会发出任何下载或导出请求。
- 内容模式一次只缓冲一个文件；文件超限、不支持或不可访问时立即失败，不会静默发布不完整文档。
- 对分页数量、响应体大小和重试次数均有上限，退避等待可被中断。

## 输出 Schema

| 字段 | SeaTunnel 类型 | 含义 |
| :--- | :--- | :--- |
| `file_id` | STRING | Drive 文件 ID；名称可重复且文件可移动，因此它是稳定键，同时声明为表主键。 |
| `parent_id` | STRING | 遍历时包含该文件的文件夹 ID。 |
| `name` | STRING | 原始文件名。 |
| `mime_type` | STRING | 原始 Drive MIME 类型。 |
| `modified_time` | STRING | Drive 时间戳，RFC 3339 格式。 |
| `size_bytes` | BIGINT | Drive 报告的大小，可为空（例如 Google 文档/表格/幻灯片没有二进制大小）。 |
| `content_mime_type` | STRING | 返回字节的 MIME 类型；元数据模式为空，普通下载为原始 MIME 类型，导出为 `application/pdf`。 |
| `content` | BYTES | 完整下载或导出的文件；元数据模式为空。 |

文件夹和快捷方式不产生行。Google 文档（`application/vnd.google-apps.document`）、表格
（`application/vnd.google-apps.spreadsheet`）和幻灯片
（`application/vnd.google-apps.presentation`）会导出为 PDF。其他 Google Workspace MIME 类型无法下载，
在内容模式下会使读取失败。

## Source 选项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `folder_id` | string | 是 | - | 已共享给服务账号的“我的云端硬盘”文件夹 ID。 |
| `include_content` | boolean | 否 | `false` | 为 false 时仅输出元数据且不发出下载请求；为 true 时输出完整文件字节。 |
| `max_file_size_bytes` | int | 否 | `10000000` | 单个文件下载或导出时缓冲的最大字节数，范围 1 到 20000000。下载前检查已知的文件大小，读取过程中持续校验。 |
| `page_size` | int | 否 | `100` | 每次 `files.list` 请求的最大条目数，范围 1 到 1000。 |
| `api_endpoint` | string | 否 | `https://www.googleapis.com` | Drive API origin。仅用于隔离的模拟测试服务，access token 会发送到该地址。 |

## 认证

连接器在 worker 上通过 `GoogleCredentials.getApplicationDefault()` 加载应用默认凭据（ADC），
要求其解析为服务账号，并申请 `https://www.googleapis.com/auth/drive.readonly` scope。可在每个
worker 上设置 `GOOGLE_APPLICATION_CREDENTIALS` 指向服务账号 JSON 密钥文件，或提供 ADC 的
知名配置文件。请将目标文件夹共享给服务账号邮箱。

使用生产端点时，服务账号的 `token_uri` 必须是 Google 的 OAuth token 端点。使用模拟
`api_endpoint` 时，`token_uri` 必须与该 origin 完全一致，避免真实凭据被发送到测试主机。
凭据、access token 和底层认证异常不会写入 split 状态、日志或连接器异常信息。

## 扫描、内容与限制

1. reader 先校验 `folder_id` 存在、未放入回收站、是文件夹且不属于共享云端硬盘。不存在或无权限会
   直接失败。
2. 每个文件夹通过 `files.list` 使用 `'<folder_id>' in parents and trashed = false` 列举。即使
   页面为空也会继续跟随 `nextPageToken`；token 缺失时结束该文件夹。
3. 子文件夹按广度优先排队，并按已访问 ID 去重。快捷方式被跳过。
4. 响应中 `incompleteSearch = true`、同一文件夹内重复的 page token、无效 page token，或整个扫描
   超过 10,000 个列举页都会使作业失败。
5. `include_content = false` 时，`content_mime_type` 与 `content` 始终为空。
6. `include_content = true` 时，要求 `capabilities.canDownload` 为 true。普通文件使用
   `files.get?alt=media` 下载；文档/表格/幻灯片使用 `files.export` 导出为 PDF。已知
   `size_bytes` 大于 `max_file_size_bytes` 时在下载前直接失败。读取每个流时都会计数，导出同时受
   Drive 10 MB 导出限制约束，重试前会丢弃已读取的部分字节。超限、不支持或不可访问的文件会使读取
   失败。

每个文件的内容都存入一个 BYTES 字段。单文件上限为 20,000,000 字节，以便为序列化和排队的行预留内存。
Worker 可用堆内存较小时，请调低此上限。响应长度已知时，读取器直接填充最终字节数组。
响应长度未知时，读取器在内存中保留前 64 KiB，将剩余字节暂存到 `java.io.tmpdir` 下的文件中，
确定实际大小后再生成最终数组。临时文件在关闭时删除，读取失败时也会清理。请使用仅 Worker 可访问的
可写临时目录，并为每个读取器预留足以存放一个响应的空间。

## 重试与恢复

同一个列举页或文件在传输失败/超时、HTTP 429、限流 403（`rateLimitExceeded`、
`userRateLimitExceeded`、`sharingRateLimitExceeded`、`dailyLimitExceeded`、`quotaExceeded` 及等价
错误详情）和 5xx 响应时最多重试三次。退避采用带抖动的指数间隔，并可在取消时中断。合法的
`Retry-After` 在不超过 60 秒时会被遵守；超过上限或非法值会使作业失败。权限错误、被拒绝的 page
token 和重试耗尽都会使作业失败。

扫描失败后会从根文件夹重新开始。v1 不保存扫描 checkpoint，已输出的行可能重放，sink 应按
`file_id` 做 upsert。扫描在读取时观察文件，不产生删除事件。若需要精确替换的清单，请仅在作业成功后
将暂存表发布为正式结果。

基于 Drive change token 的增量同步计划在后续 PR 中实现；v1 仅提供有界批处理扫描。

## 示例

### 元数据清单

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  GoogleDrive {
    folder_id = "1AbCdEfGhIjKlMnOpQrStUvWxYz"
    include_content = false
  }
}

sink {
  Console {}
}
```

### 下载 PDF 并将 Google 文档导出为 PDF

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  GoogleDrive {
    folder_id = "1AbCdEfGhIjKlMnOpQrStUvWxYz"
    include_content = true
    max_file_size_bytes = 10000000
    page_size = 100
  }
}

sink {
  Console {}
}
```

隔离的模拟测试环境还需设置 `api_endpoint = "http://fixture-host:8080"`，并使用 `token_uri` 与该
origin 一致的模拟服务账号凭据。切勿在生产环境使用模拟凭据或模拟端点。

## 变更日志

<ChangeLog />
