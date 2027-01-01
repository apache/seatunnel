import ChangeLog from '../changelog/connector-twilio.md';

# Twilio

> Twilio 源连接器

## 描述

通过经典 Twilio REST API（`2010-04-01`）读取账号的一个列表资源：`messages`（消息）或
`calls`（通话）。每次运行对一段**含端点的时间窗**做一次有界批量读取；不做 schema 推断
——每种资源输出固定的列布局。V1 仅支持列表读取：发送消息、录音、用量记录、媒体下载、
`To`/`From`/`Status` 过滤、子账号读取、API Key 与 OAuth 均不支持。

默认访问 `https://api.twilio.com`；`base_url` 用于区域化部署与测试。

## 主要特性

- [x] 批处理
- [ ] 流处理
- [ ] 精确一次
- [ ] 列裁剪
- [ ] 并行度

## 参数

| 名称 | 类型 | 是否必填 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| account_sid | String | 是 | - | Twilio 账号 SID，`AC` 开头加 32 位十六进制共 34 位，用作 HTTP Basic 用户名。 |
| auth_token | String | 是 | - | Twilio 认证令牌，即 HTTP Basic 密码。请按机密材料管理，参见[凭据安全](#凭据安全)。 |
| resource | String | 是 | - | 读取的列表资源：`messages` 或 `calls`。一个 source 实例只读一种；同作业读两种需声明两个 Twilio source 块。 |
| start_date | String | 是 | - | 含端点下界，UTC 的 ISO 8601：`yyyy-MM-dd` 或 `yyyy-MM-ddTHH:mm:ssZ`（接受显式偏移如 `+08:00`；**不带偏移**的日期时间会被拒绝）。 |
| end_date | String | 否 | reader 启动时刻 | 含端点上界，格式同上。缺省时使用 reader 初始化时刻的 UTC 值，一次计算后整个运行期固定不变。 |
| page_size | Int | 否 | `1000` | `PageSize` 列表参数，1 到 1000（API 上限；API 默认为 50）。 |
| max_records | Int | 否 | 不限制 | 跨页累计读取超过该上限时直接失败，绝不截断。 |
| request_timeout_ms | Int | 否 | `10000` | 整个请求交换（连接、响应头、响应体）共用的单一截止时间，100 到 120000 毫秒；慢速滴出的响应体即便每次单读都低于 socket 超时，也会在截止时间失败。 |
| retry_attempts | Int | 否 | `3` | 针对 429、5xx 或传输失败的额外尝试次数，0 到 10。遵循 `Retry-After` 并封顶 60 秒；等待可被中断。 |
| base_url | String | 否 | `https://api.twilio.com` | 不含路径、query、fragment、userinfo 的 HTTPS API 源地址；区域化部署可覆盖。 |
| allow_insecure_url | Boolean | 否 | `false` | 仅测试用途的开关，允许非 https 的 `base_url`（mock 源地址）；默认关闭，保证账号凭据不会被明文发送。 |

### 时间窗语义

时间窗按资源映射：`start_date`/`end_date` 对 `messages` 变成 `DateSent>=` / `DateSent<=`，
对 `calls` 变成 `StartTime>=` / `StartTime<=`。两个端点均为**包含**。API 不提供
`DateCreated` 过滤，因此窗口按消息的发送时间与通话的开始时间过滤：

- `messages` 按 `DateSent` 过滤。尚未发送（`queued`、`sending`、`accepted`）的消息没有
  `date_sent`，不会匹配任何窗口；建议把窗口上界收在“当前时刻”之前以保持有界，稍后再次
  运行即可补读晚发送的消息。
- `calls` 按 `StartTime` 过滤。尚未拨出的通话开始时间为空，不会匹配。
- 两次运行的窗口如不希望重叠，下一次的 `start_date` 应越过上一次的 `end_date`；两端均
  为包含语义，取同样的值会把相同记录读两遍。

时间戳按 API 返回原文输出（RFC 2822 / GMT 文本，例如 `Fri, 24 May 2019 17:44:50 +0000`），
不做解析与时区转换；需要引擎时间类型时请在 `Sql` transform 中转换。

### 分页与重启

分页通过服务端返回的 `next_page_uri` 推进。该字段被视为传输层数据：必须是同一账号同一
列表的**相对** URI（绝对 URL、外部账号或资源、带 fragment 的一律在任何请求发出前被拒
绝），重复出现的游标会直接失败而不是死循环。`429` 与 `5xx` 按 `Retry-After`（封顶 60 秒）
重试；其他任何 4xx 立即失败；重试耗尽时带着页号、尝试次数与最后状态码失败——窗口绝不
被静默跳过或截断。

读取为有界、单 split、不持久化任何源状态：重启后从第一页重读整个窗口（at-least-once，
失败前已发出的行可能重复出现——按每资源唯一的 `sid` 去重或 upsert）。消息列表默认新的
在前，但连接器不依赖任何顺序做正确性保证。

## 输出列

`resource = "messages"`（固定 20 列）：

| 列 | 类型 | 说明 |
| --- | --- | --- |
| sid | STRING | 消息唯一标识，下游去重键 |
| account_sid | STRING | |
| messaging_service_sid | STRING | |
| date_created | STRING | RFC 2822 / GMT 文本 |
| date_sent | STRING | 消息未发送前为 null |
| date_updated | STRING | RFC 2822 / GMT 文本 |
| from | STRING | 发送方；含 PII |
| to | STRING | 接收方；含 PII |
| body | STRING | 消息文本；含 PII |
| num_segments | INT | 由 API 字符串解析 |
| num_media | INT | 由 API 字符串解析 |
| direction | STRING | |
| status | STRING | |
| error_code | INT | 无错误时为 null |
| error_message | STRING | |
| price | STRING | 十进制文本，不解析 |
| price_unit | STRING | |
| api_version | STRING | |
| subresource_uris | STRING | 原始 JSON 文本 |
| uri | STRING | |

`resource = "calls"`（固定 26 列）：`sid`、`account_sid`、`parent_call_sid`、
`phone_number_sid`、`date_created`、`date_updated`、`start_time`、`end_time`、`duration`
（INT；`busy`/`failed`/`no-answer`/进行中为 null）、`from`、`to`（含 PII）、
`from_formatted`、`to_formatted`、`direction`、`status`、`answered_by`、`forwarded_from`、
`caller_name`、`trunk_sid`、`stir_verstat`、`queue_time`（INT，毫秒）、`price`、
`price_unit`、`api_version`、`subresource_uris`、`uri`。`subresource_uris` 在 API 响应中是 JSON 对象，行内按原文 JSON 文本保留。`date_created`、
`date_updated`、`start_time`、`end_time` 同样输出 RFC 2822 / GMT 原文；起止时间窗本身通过资源对应的服务端比较参数（messages 用 `DateSent`，calls 用 `StartTime`）按同样的 RFC 2822 GMT 秒级语义比较。`from` 与 `to` 在部分 SQL 方言中是
关键字，下游引用请加引号。

## 任务示例

示例从环境变量读取认证令牌，真实凭据不会落盘到作业文件：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  Twilio {
    account_sid = "AC00000000000000000000000000000000"
    auth_token = "${env:TWILIO_AUTH_TOKEN}"
    resource = "messages"
    start_date = "2024-01-01T00:00:00Z"
    end_date = "2024-02-01T00:00:00Z"
    page_size = 1000
  }
}

sink {
  Console {}
}
```

## 凭据安全

- 优先使用运行时环境变量替换（`${env:TWILIO_AUTH_TOKEN}`），避免在共享的作业文件中写死令牌；`${...}` 是受支持的变量形式，带引号的不可解析占位符会被原样当作 Basic 密码发送。
- 内置配置脱敏的敏感词（`auth`、`token` 等）已能匹配本选项名，配置脱敏无需额外设置即可覆盖 `auth_token`。
- 连接器仅在 `Authorization: Basic` 请求头中携带凭据：凭据不会进入请求 URL，服务方响应原文也不会复制进作业诊断信息。

## 变更日志

<ChangeLog />
