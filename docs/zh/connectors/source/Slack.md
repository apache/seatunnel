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

## 读取会话历史记录

配置 `channel_ids` 后，Source 读取会话历史记录。请勿同时指定工作区发现参数，例如 `resource` 或 `types`。以下默认值仅适用于历史记录模式。

通过 Slack `conversations.history` Web API 有界读取会话历史消息。

### 支持范围

批处理 Source，源并行度必须为 **1**。在现有 `connector-slack` 插件中提供固定表结构、游标分页及检查点恢复。Source 使用默认脱敏的 `token` 凭证参数，既有 Slack Sink 仍使用 `oauth_token`，配置保持有效。

仅读取明确指定的会话，不支持 Events API 流式订阅、会话发现、`conversations.replies` 线程回复遍历、文件、用户列表或其他 Slack 数据流。输出此 API 实际返回的历史条目；可访问数据受工作区保留策略、令牌权限和 Slack API 限制约束。

Bot 必须加入各会话并具备相应的 `channels:history`、`groups:history`、`im:history` 或 `mpim:history` 权限。用户令牌遵循 Slack 的访问规则。私有会话仍需满足成员身份要求，连接器不会扩大令牌权限。

### 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| token | string | 是 | 无 | 只通过 Authorization 请求头发送；使用密钥提供程序。 |
| channel_ids | list(string) | 是 | 无 | 1–10000 个不重复的字母数字会话 ID。 |
| api_root | string | 否 | https://slack.com/api/ | 可信 API 根地址，以 `/` 结尾，无用户信息、查询参数或片段。HTTP 仅供测试夹具使用；拒绝所有重定向。 |
| page_size | int | 否 | 15 | 1–999；Slack 可以返回更少条目或限制实际页大小。 |
| oldest | string | 否 | 无 | 不包含边界的最早 Unix 时间戳字符串。 |
| latest | string | 否 | 创建 Source 的时间 | 不包含边界的最晚 Unix 时间戳，冻结后写入检查点。 |
| request_timeout_ms | int | 否 | 30000 | 单次完整 HTTP 请求截止时间，1–300000 毫秒。 |
| max_retries | int | 否 | 3 | 传输错误、HTTP 429 和 5xx 的额外尝试次数，0–10。 |
| retry_backoff_ms | int | 否 | 1000 | 固定重试间隔，1–max_retry_delay_ms 毫秒。 |
| max_retry_delay_ms | int | 否 | 120000 | 1–300000 毫秒；Retry-After 无效或超限时失败，避免提前重试。 |
| max_response_bytes | int | 否 | 4194304 | 每页解压后字节上限，1–67108864，超限失败。 |
| max_pages_per_channel | int | 否 | 10000 | 每个会话 1–100000 页，含空页；超限失败而非截断数据。 |

时间戳使用最多 40 字符的非负十进制字符串，如 `"1700000000.000001"`，不转换成浮点数。`oldest` 必须小于 `latest`。两个边界均不包含（`inclusive=false`）。不要配置自定义 schema，输出固定为下表。

### 输出结构

全部字段为 `STRING`，顺序如下。缺失的可选字段输出 null，保留 Unicode。

| 字段 | 含义 |
| --- | --- |
| channel_id | 配置的会话 ID，非空。 |
| ts | Slack 原始时间戳字符串，非空，保留全部小数位。 |
| thread_ts | 线程时间戳，缺失时 null。 |
| user | 用户 ID，缺失时 null。 |
| text | 消息文本，缺失时 null。 |
| type | 消息或事件类型，缺失时 null。 |
| subtype | 消息子类型，缺失时 null。 |
| raw_json | 完整消息 JSON，非空；不保留原始空白格式。 |

### 分页、失败和恢复

只要 `response_metadata.next_cursor` 非空，短页和空页都会继续请求。空游标结束当前会话。`has_more=true` 却没有可用游标、响应格式错误或游标重复时，在输出该页前失败。游标最长 4096 字符。HTTP 200 的 `ok:false`、永久 HTTP 错误和重定向均为失败，不会被解释成空历史；日志不输出响应正文、令牌或 Authorization。

状态版本 2 保存会话位置、当前游标、冻结的 latest，以及当前页已接受记录数和八个实际输出字段的 SHA-256 摘要。完整响应及前缀校验不持有检查点锁。每次轮询最多接受一条已准备记录后即交还引擎，最后一行与游标或会话切换、前缀重置一起原子提交。网络读取和重试等待由一个专属线程执行，最多一个待处理请求。单次输出器调用阻塞时仍遵循引擎的检查点及取消行为。恢复时重新读取当前页，验证全部已接受前缀后才跳过；前缀内容、顺序或长度变化时在新输出前失败。不支持早期开发阶段的检查点格式。最近完成检查点之后接受的记录仍可重放，结果取决于下游恢复语义。下游可用 `(channel_id, ts)` 做幂等键，本 Source 不承诺 Sink 端精确一次交付。冻结 latest 不等于事务快照，未接受记录、保留策略、删除及游标过期仍可改变或阻止恢复。恢复同一任务时不要修改会话顺序或时间窗口。

CI 的 API 契约 E2E 使用确定性 HTTP 夹具执行真实引擎作业，不代表真实 Slack 工作区或令牌认证通过。部署时另行确认权限、成员身份、数据保留和 API 限流。参考官方 [history API](https://docs.slack.dev/reference/methods/conversations.history/) 与 [限流规则](https://docs.slack.dev/apis/web-api/rate-limits/)。

### 示例

```hocon
env { parallelism = 1, job.mode = "BATCH" }
source {
  Slack {
    token = ${SLACK_OAUTH_TOKEN}
    channel_ids = ["C0123456789", "C9876543210"]
    oldest = "1700000000.000001"
    latest = "1700086400.000001"
    page_size = 15
  }
}
sink { Console {} }
```

## 变更日志

<ChangeLog />
