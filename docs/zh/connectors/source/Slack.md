import ChangeLog from '../changelog/connector-slack.md';

# Slack

> Slack 工作区元数据发现 Source 连接器（支持 `conversations.list` 与 `users.list`）。

## 描述

通过 `GET /api/conversations.list`（`resource = "conversations"`）读取频道元数据，或通过 `GET /api/users.list`（`resource = "users"`）读取工作区用户元数据。现有 Slack Sink 保持不变。

## 主要特性

- [x] 批处理
- [ ] 流处理
- [ ] 精确一次

仅支持 `BATCH` 模式和 `parallelism = 1`。引擎注入的失败策略必须为 `FAIL_FAST`。

## 前置条件

创建 Slack App 并安装到目标工作区，获取具备相应只读权限的 Bot OAuth Token（`xoxb-...`）：
- `resource = "conversations"`：需要 `channels:read`（若配置 `types` 包含私有频道或私信，需补充 `groups:read`、`im:read`、`mpim:read`）。
- `resource = "users"`：需要 `users:read`（如需读取 `email`，需补充 `users:read.email`，否则 `email` 为 `null`）。

默认开启 TLS 证书校验。仅在 `mock_mode = true` 且 `token = "mock-token"` 时允许使用 HTTP 测试服务。

## 读取与恢复语义

- 分页使用 Slack 的 `limit`（`page_size`，1–1000）与 `response_metadata.next_cursor`，当 `next_cursor` 为空或缺失时结束读取；空页但带有非空 `next_cursor` 时会继续请求下一页。
- 重复非空游标、`ok: false` 业务错误（如 `missing_scope`、`invalid_auth`）、响应体超限或超过 `max_pages` 时将直接失败，不会静默截断数据。
- 对 HTTP `429`、`500`、`502`、`503`、`504` 和传输异常在 `max_retries` 内重试，遵守 `Retry-After`（秒数或 HTTP 日期，上限 60 秒）。
- 恢复时从第 0 页重新读取完整快照（`at-least-once`）。扫描期间工作区列表可能发生变化（不保证快照一致性）。若写入非事务 Sink，请在下游基于 `id` 去重。

## 输出结构

固定结构，不支持自定义 `schema`。

### `resource = "conversations"`

| 列 | 类型 | 可为空 | 含义 |
| --- | --- | --- | --- |
| id | STRING | 否 | 频道 ID |
| name | STRING | 是 | 频道名称（DM/MPIM 可能为空） |
| is_channel | BOOLEAN | 是 | 是否为公开频道 |
| is_group | BOOLEAN | 是 | 是否为旧版私有群组 |
| is_im | BOOLEAN | 是 | 是否为私信 |
| is_mpim | BOOLEAN | 是 | 是否为多人私信 |
| is_private | BOOLEAN | 是 | 是否为私有会话 |
| is_archived | BOOLEAN | 是 | 是否已归档 |
| created | BIGINT | 是 | 创建时间（Unix 秒） |
| updated | BIGINT | 是 | 更新时间（Unix 毫秒） |
| creator | STRING | 是 | 创建者用户 ID |
| num_members | INT | 是 | 成员数 |
| topic | STRING | 是 | `topic.value` |
| purpose | STRING | 是 | `purpose.value` |
| raw_json | STRING | 否 | 完整频道对象序列化后的 JSON（仅在 `include_raw_json = true` 时输出） |

### `resource = "users"`

| 列 | 类型 | 可为空 | 含义 |
| --- | --- | --- | --- |
| id | STRING | 否 | 用户 ID |
| team_id | STRING | 是 | 工作区/团队 ID |
| name | STRING | 是 | 用户名 |
| real_name | STRING | 是 | 真实姓名 |
| display_name | STRING | 是 | `profile.display_name` |
| email | STRING | 是 | `profile.email`（需 `users:read.email` 权限） |
| is_admin | BOOLEAN | 是 | 是否为管理员 |
| is_owner | BOOLEAN | 是 | 是否为所有者 |
| is_bot | BOOLEAN | 是 | 是否为机器人 |
| deleted | BOOLEAN | 是 | 是否已停用 |
| tz | STRING | 是 | 时区标识 |
| updated | BIGINT | 是 | 更新时间（Unix 秒） |
| raw_json | STRING | 否 | 完整用户对象序列化后的 JSON（仅在 `include_raw_json = true` 时输出） |

## 参数

| 参数 | 类型 | 必填 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| token | STRING | 是 | - | Slack Bot OAuth Bearer Token（`xoxb-...`） |
| resource | STRING | 否 | conversations | 发现资源类型：`conversations` 或 `users` |
| types | STRING | 否 | public_channel | `conversations.list` 的频道类型，逗号分隔：`public_channel`、`private_channel`、`mpim`、`im` |
| exclude_archived | BOOLEAN | 否 | false | 读取 `conversations` 时是否排除已归档频道 |
| api_base_url | STRING | 否 | https://slack.com/api | HTTPS Slack Web API 基础地址 |
| page_size | INT | 否 | 200 | 每页请求条数，1–1000 |
| max_pages | INT | 否 | 10000 | 最大页数上限，1–100000 |
| max_retries | INT | 否 | 3 | 429/5xx/传输异常额外重试次数，0–5 |
| retry_delay_ms | INT | 否 | 1000 | 最小重试间隔（毫秒），1–60000 |
| request_timeout_ms | INT | 否 | 30000 | 单次 HTTP 请求超时（毫秒），1–120000 |
| max_response_bytes | INT | 否 | 8388608 | 响应体字节上限，1024–16777216 |
| include_raw_json | BOOLEAN | 否 | false | 是否追加 `raw_json` 列（默认关闭以减少个人数据暴露） |
| mock_mode | BOOLEAN | 否 | false | 仅允许与 `token = "mock-token"` 配合使用 HTTP 测试服务 |

## 示例

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}

source {
  Slack {
    token = "xoxb-your-bot-token"
    resource = "conversations"
    types = "public_channel,private_channel"
    exclude_archived = true
    page_size = 200
  }
}

sink {
  Console {}
}
```

## 变更日志

<ChangeLog />
