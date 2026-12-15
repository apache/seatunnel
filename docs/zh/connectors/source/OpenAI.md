import ChangeLog from '../changelog/connector-openai.md';

# OpenAI

## 支持的引擎

> SeaTunnel Zeta<br/>
> Flink<br/>
> Spark

## 描述

OpenAI source 从 OpenAI API 读取 LLM 平台资产清单：已上传的 `files` 元数据、`vector_stores`
状态（含文件处理计数）与 Batch API 的 `batches` 作业状态。它是有界、只读的批式 source：
每个 source 实例读一种资源，一次作业完整读取一份清单，输出的列按资源固定。

读取仅使用普通 API Key（`Authorization: Bearer` 认证）。已弃用的 Assistants API
（assistants/threads/runs，日落日期 2026-08-26）与 `/organization/*` 管理端点不在覆盖范围内，范围有意保持在仅 Bearer 凭据模型下、每种资源一个有界清单端点。

## Source 选项

| 名称 | 类型 | 必填 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| api_key | String | 是 | - | OpenAI API 密钥，仅通过 `Authorization: Bearer` 请求头发送。请视为机密材料，参见[凭据安全](#凭据安全)。 |
| resource | String | 是 | - | 读取的 OpenAI 清单：`files`、`vector_stores` 或 `batches`。每个 source 实例一种资源。 |
| purpose | String | 否 | - | 仅返回指定用途的文件（`assistants`、`batch`、`fine-tune`、`vision`、`user_data` 等）。仅 `resource = "files"` 时可用；写入取值前会做百分号编码。 |
| page_size | Integer | 否 | 100 | `limit` 列表参数，收敛到 1..100（`vector_stores` 与 `batches` 的端点最大值）。 |
| order | String | 否 | `desc` | 按 `created_at` 排序：`desc`（API 默认，最新在前——快照式尾部读取）或 `asc`（全量导出式读取）。仅对 `files` 与 `vector_stores` 发送；Batch 列表端点未文档化 `order` 参数，`batches` 始终按 API 默认顺序返回。 |
| max_records | Integer | 否 | - | 整个读取超过该上限时失败而非截断；省略时不限。 |
| request_timeout_ms | Integer | 否 | 10000 | 整个请求交换（连接、响应头、响应体）共用的单一截止时间，收敛到 100..120000 毫秒；慢速滴出的响应体即便每次单读都低于 socket 起时，也会在截止时间失败。 |
| retry_attempts | Integer | 否 | 3 | 429、5xx 或传输失败的单请求额外重试次数，收敛到 0..10；遵循 `Retry-After` 并封顶 60 秒。 |
| base_url | String | 否 | `https://api.openai.com/v1` | 以版本路径结尾的 HTTPS API origin；拒绝 query、fragment 与 userinfo 组件。可为网关或测试替身覆盖。 |
| allow_insecure_url | Boolean | 否 | `false` | 仅测试用途的开关，允许非 https 的 `base_url`（mock origin）；默认关闭，保证 api_key 不会被明文发送。 |

## 分页与重启

三种清单端点共享同一响应结构：`{data, first_id, last_id, has_more}`，按 `created_at` 排
序，使用 `after` 游标（上一页的 `last_id`）。读取器逐页推进直到 `has_more=false`；连续
16 个空页仍声称 `has_more=true` 时按畸形响应失败而不是盲信游标，重复游标直接失败而不会
死循环。

这些清单端点没有服务端时间过滤，因此 source 不提供 `start_date`/`end_date`：行携带
`created_at`（以及存在的 `last_active_at`、`completed_at` 等）供下游过滤。`max_records`
上限按页在发出任何行之前校验，超限读取让作业失败而不是静默截断。

读取为有界、单切分且不持久化游标状态：重启后从第一页重读整个清单（at-least-once；失败
前已发出的行可能重复出现）。清单在两次运行之间会变化，期间被删除的文件或批次在任何游标
位置都已无法读回。

## 错误处理

`429` 或 `5xx` 页面按 `Retry-After`（封顶 60 秒）重试至单请求 `retry_attempts` 次；
`401`/`403` 与其他 4xx 立即失败。请求在任何阶段（连接、响应头、响应体）超过
`request_timeout_ms` 截止时间时即刻失败。失败信息上报 HTTP 状态码，以及从
`error.type` / `error.code` 提取的有界标识符——至多 32 个字符、仅限 `[A-Za-z0-9_.-]`
字符集，超出长度或字符集的值折叠为固定标记 `unexpected-field`——服务方
响应原文不会复制进作业诊断信息。

## 输出列

`resource = "files"`（固定 9 列）：

| 列名 | 类型 | 说明 |
| --- | --- | --- |
| id | STRING | 文件标识，如 `file-abc123` |
| object | STRING | 恒为 `file` |
| bytes | BIGINT | 文件字节数；尚未可得时为 null |
| created_at | BIGINT | 秒级 unix 时间戳 |
| expires_at | BIGINT | 未设置过期时为 null |
| filename | STRING | |
| purpose | STRING | `batch`、`fine-tune` 等 |
| status | STRING | API 已弃用但仍返回 |
| status_details | STRING | API 已弃用；未设置时为 null |

`resource = "vector_stores"`（固定 9 列）：`id`、`object`、`created_at`（BIGINT）、
`name`、`usage_bytes`（BIGINT）、`file_counts`（STRING，JSON 原文）、`status`、
`last_active_at`（BIGINT）、`metadata`（STRING，JSON 原文）。

`resource = "batches"`（固定 13 列）：`id`、`object`、`endpoint`、`model`、`errors`
（STRING，JSON 原文；无错误时为 null）、`input_file_id`、`completion_window`、`status`
（`validating`/`failed`/`in_progress`/`finalizing`/`completed`/`expired`/`cancelling`/
`cancelled`）、`created_at`、`in_progress_at`、`completed_at`（BIGINT，未到时为 null）、
`request_counts` 与 `usage`（STRING，JSON 原文）。

## 任务示例

示例从环境变量读取密钥，真实凭据不会落盘到作业文件：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  OpenAI {
    api_key = "${env:OPENAI_API_KEY}"
    resource = "files"
    purpose = "batch"
    order = "desc"
    page_size = 100
  }
}

sink {
  Console {}
}
```

## 凭据安全

- `api_key` **不在** SeaTunnel 内置配置脱敏敏感词列表中（内置包含 password、username、auth、token、access_key、secret_key）。如依赖配置脱敏保护作业文件，需要在脱敏配置的敏感词列表里显式加入 `api_key`。
- `base_url` 必须是严格的 HTTPS origin（强制 https，拒绝 query/fragment/userinfo）；唯一出口是测试用途的 `allow_insecure_url` 开关，默认关闭，生产配置无法把密钥经未加密连接发送。
- 优先使用运行时环境变量替换（`${env:OPENAI_API_KEY}`），避免在共享的作业文件中写死密钥。
- 连接器仅在 `Authorization: Bearer` 请求头中携带密钥：密钥不会进入请求 URL，服务方响应原文也不会复制进作业诊断信息。

## 变更日志

<ChangeLog />
