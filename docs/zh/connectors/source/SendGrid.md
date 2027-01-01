import ChangeLog from '../changelog/connector-sendgrid.md';

# SendGrid

> SendGrid 源连接器

## 描述

通过 v3 API 读取 Twilio SendGrid 账号的一份抑制列表（suppression list）：`blocks`、
`bounces` 或 `spam_reports`。每次运行对一个闭区间时间窗做一次有界批读；不做 schema
推断——每种资源输出固定列布局。版本 1 仅读取抑制列表：`invalid_asms`、全局与分组
`unsubscribes`、邮件活动（Email Activity）明细、`on-behalf-of` 请求头以及 `email`
过滤参数暂不支持。

连接器默认访问 `https://api.sendgrid.com`，`base_url` 必须是严格的 https 源地址；EU 区域
子账号可设为 `https://api.eu.sendgrid.com`。明文端点仅可通过测试用途的
`allow_insecure_url` 开关访问。

## 核心特性

- [x] 批（Batch）
- [ ] 流（Stream）
- [ ] 精确一次（Exactly-once）
- [ ] 列投影（Column Projection）
- [ ] 并行度（Parallelism）

## 选项

| 名称 | 类型 | 必填 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| api_key | String | 是 | - | SendGrid API 密钥，作为 HTTP `Authorization: Bearer` 令牌发送（绝不会出现在 URL 中）。请视为机密材料，参见[凭据安全](#凭据安全)。 |
| resource | String | 是 | - | 读取哪份抑制列表：`blocks`、`bounces` 或 `spam_reports`。一个 source 实例只读一种资源；同一作业需要读取多份列表时请声明多个 SendGrid source 块。 |
| start_date | String | 是 | - | 闭区间下界，ISO 8601 / UTC：`yyyy-MM-dd` 或 `yyyy-MM-ddTHH:mm:ssZ`（接受显式时区偏移如 `+08:00`；**不带**时区偏移的时间会被拒绝）。 |
| end_date | String | 否 | 读取器启动时刻 | 闭区间上界，格式同上。省略时以读取器初始化时刻（UTC）为上界，且整个运行期间固定不变。 |
| page_size | Int | 否 | `500` | `limit` 列表参数，收拢到 1..500（这些接口的 API 上限）。某页返回行数小于 `page_size` 即结束读取。 |
| max_records | Int | 否 | 无上限 | 跨所有页累计读取条数超过该上限时直接失败，绝不截断。 |
| request_timeout_ms | Int | 否 | `10000` | 整个请求交换（连接、响应头、响应体）共用的单一截止时间，100 到 120000 毫秒；慢速滴出的响应体即便每次单读都低于 socket 超时，也会在截止时间失败。 |
| retry_attempts | Int | 否 | `3` | 单个请求对 429、5xx 或传输失败的重试次数，0 到 10。遵循 `Retry-After` 并以 60 秒封顶；等待可被中断。 |
| base_url | String | 否 | `https://api.sendgrid.com` | 不含路径、query、fragment、userinfo 的 HTTPS API 源地址；EU 区域子账号可覆盖为 `https://api.eu.sendgrid.com`。 |
| allow_insecure_url | Boolean | 否 | `false` | 仅测试用途的开关，允许非 https 的 `base_url`（mock 源地址）；默认关闭，保证 api_key 不会被明文发送。 |

### 时间窗语义

`start_date` 与 `end_date` 会映射为服务端 `start_time` / `end_time` 查询参数；v3 API 将其
定义为秒级 unix 时间戳，按每条记录的 `created` 时间戳过滤，两端均为闭区间。因此过滤完
全发生在服务端，连接器不会对行做二次过滤。若不希望重叠，相邻两次运行应将下一次的
`start_date` 推进到上一次 `end_date` 之后；两端均为闭区间，取值相同会把同一批记录算两次。

`created` 列按 API 返回的原始秒值直接输出为 BIGINT，不做任何时区换算。

### 分页与重启

连接器按 `offset += page_size` 步进，直到某页返回行数小于 `page_size` 即结束。由于这是
对可变列表的偏移分页，读取过程中插入或删除记录可能使页边界漂移，产生漏读或重复；抑制
列表变化缓慢，重复由下文的 at-least-once 语义覆盖。重跑更窄的时间窗是漏读的尽力而为
（best-effort）补救：列表在两次运行间还可能继续变化，期间被移除的记录在任何 offset 上
都已无法读回。省略 `end_date` 时窗口上界只在读取开始时固定一次，重跑各次会得到新的隐
式上界；需要可复现的固定窗口请显式指定 `end_date`。连接器的正确性不依赖任何排序。

`429` 或 `5xx` 页面按 `Retry-After`（封顶 60 秒）重试至 `retry_attempts` 次；请求在任何阶段
（连接、响应头、响应体）超过 `request_timeout_ms` 截止时间时即刻失败。失败信息上报
HTTP 状态码和有界的服务方错误摘要（错误条数，以及存在时的首个字段名——至多 32 个
字符、仅限 `[A-Za-z0-9_.-]` 字符集，超出长度或字符集的值折叠为固定标记
`unexpected-field`）——服务方响应原文不会复制进作业诊断信息；其他 4xx 立即失败；
重试耗尽时该时间窗以页号、尝试次数和最后状态失败——时间窗绝不会被静默跳过或截断。

读取为有界、单切分且不持久化 source 状态：重启后从 offset 0 重读整个时间窗
（at-least-once；失败前已发出的行可能重复出现——请按 `email` 加 `created` 去重或
upsert，因为同一地址在同一抑制列表中最多出现一条）。

## 输出列

`resource = "blocks"` 与 `resource = "bounces"`（固定 4 列）：

| 列名 | 类型 | 说明 |
| --- | --- | --- |
| created | BIGINT | 秒级 unix 时间戳，按 API 返回值原样输出 |
| email | STRING | 被抑制的地址；含 PII；与 `created` 一起构成下游去重键 |
| reason | STRING | SMTP 层面的原因 |
| status | STRING | 增强型 SMTP 状态 |

`resource = "spam_reports"`（固定 3 列）：`created`（BIGINT）、`email`（STRING，含 PII）、
`ip`（STRING，记录该投诉对应的发送方 IP）。

## 任务示例

示例从环境变量读取密钥，真实凭据不会落盘到作业文件：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  SendGrid {
    api_key = "${env:SENDGRID_API_KEY}"
    resource = "bounces"
    start_date = "2024-01-01T00:00:00Z"
    end_date = "2024-02-01T00:00:00Z"
    page_size = 500
  }
}

sink {
  Console {}
}
```

## 凭据安全

- `api_key` **不在** SeaTunnel 内置配置脱敏敏感词列表中（内置包含 password、username、auth、token、access_key、secret_key）。如依赖配置脱敏保护作业文件，需要在脱敏配置的敏感词列表里显式加入 `api_key`。
- 优先使用运行时环境变量替换（`${env:SENDGRID_API_KEY}`），避免在共享的作业文件中写死密钥。
- 连接器仅在 `Authorization: Bearer` 请求头中携带密钥：密钥不会进入请求 URL，服务方响应原文也不会复制进作业诊断信息。

## 变更日志

<ChangeLog />
