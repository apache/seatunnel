import ChangeLog from '../changelog/connector-youtube.md';

# YouTube

> YouTube 数据源连接器

## 描述

通过 YouTube Data API v3 读取公开列表数据，仅使用普通 Google API 密钥（无需 OAuth）：某频道
一个闭区间时间窗内的 `activities`（活动事件），或某个播放列表当前的 `playlist_items`
（列表条目）。每次运行一次有界批读；不做 schema 推断——每种资源输出固定列布局。版本 1 仅
覆盖这两个公开列表读取：`search.list`（每次调用消耗 100 配额单位且结果集不确定）、
`videos.list` / `channels.list`（按 ID 批量读取）、OAuth（`mine=true`、私有播放列表）、
`onBehalfOfContentOwner`、评论与 Analytics/Reporting API 均不支持。

连接器默认访问 `https://youtube.googleapis.com`；`base_url` 用于测试替身。

## 核心特性

- [x] 批（Batch）
- [ ] 流（Stream）
- [ ] 精确一次（Exactly-once）
- [ ] 列投影（Column Projection）
- [ ] 并行度（Parallelism）

## 选项

| 名称 | 类型 | 必填 | 默认值 | 描述 |
| --- | --- | --- | --- | --- |
| api_key | String | 是 | - | Google API 密钥，以 `X-Goog-Api-Key` 请求头发送。按频道过滤的活动与公开/未列出播放列表的读取不需要 OAuth。请视为机密材料，参见[凭据安全](#凭据安全)。 |
| resource | String | 是 | - | 读取哪个列表：`activities` 或 `playlist_items`。一个 source 实例只读一种资源。 |
| channel_id | String | `activities` 必填 | - | 读取其活动事件的频道 ID。对 `playlist_items` **会被拒绝**。 |
| playlist_id | String | `playlist_items` 必填 | - | 要枚举条目的播放列表 ID。仅支持公开或未列出。对 `activities` **会被拒绝**。 |
| start_date | String | `activities` 必填 | - | 闭区间下界，ISO 8601 / UTC：`yyyy-MM-dd` 或 `yyyy-MM-ddTHH:mm:ssZ`。映射为 `publishedAfter`。对 `playlist_items` **会被拒绝**（该接口没有服务端时间过滤）。 |
| end_date | String | 否 | 读取器启动时刻 | 闭区间上界，格式同上，映射为 `publishedBefore`。省略时以读取器初始化时刻（UTC）为上界且整个运行期间固定。对 `playlist_items` **会被拒绝**。 |
| page_size | Int | 否 | `50` | `maxResults` 参数，收拢到 1..50（API 上限）。两个接口每次调用均消耗 1 配额单位。 |
| max_records | Int | 否 | 无上限 | 跨所有页累计读取条数超过该上限时直接失败，绝不截断。 |
| request_timeout_ms | Int | 否 | `10000` | 整个请求交换（连接、响应头、响应体）共用的单一截止时间，100 到 120000 毫秒；慢速滴出的响应体即便每次单读都低于 socket 超时，也会在截止时间失败。 |
| retry_attempts | Int | 否 | `3` | 单个请求对 429、5xx 或传输失败的重试次数，0 到 10。遵循 `Retry-After` 并以 60 秒封顶；等待可被中断。 |
| base_url | String | 否 | `https://youtube.googleapis.com` | 不含路径、query、fragment、userinfo 的 HTTPS API 源地址。 |
| allow_insecure_url | Boolean | 否 | `false` | 仅测试用途的开关，允许非 https 的 `base_url`（mock 源地址）；默认关闭，保证 api_key 不会被明文发送。 |

### 时间窗语义（仅 activities）

`start_date` / `end_date` 一一映射为文档定义的 `publishedAfter` / `publishedBefore` 查询
参数，在服务端按每条活动的 `snippet.publishedAt` 过滤。两端均为闭区间；若不希望重叠，
相邻两次运行应将下一次的 `start_date` 推进到上一次 `end_date` 之后。`playlist_items` 没有
服务端时间过滤，因此两个时间选项对该资源一律拒绝：读取按播放列表当前内容全量枚举。

时间戳按 API 返回值原样输出为 ISO 8601 文本（如 `2024-01-01T00:00:00Z`），不做解析或时区
换算；需要引擎时间戳时请在 `Sql` 转换中处理。

### 分页与重启

两个接口使用 `maxResults` 加服务端下发的 `pageToken` 分页；响应中 `nextPageToken` 缺失即
结束。游标是传输层数据：读取器只回传同一运行内实际收到过的 token，绝不自行构造，且重复
token 直接失败而非死循环。`429` 与 `5xx` 按遵循的 `Retry-After`（封顶 60 秒）重试；`403`
—— YouTube 用它应答配额与权限错误——立即失败；请求在任何阶段（连接、响应头、响应
体）超过 `request_timeout_ms` 截止时间时即刻失败。失败信息上报 HTTP 状态码，以及从
`error.code` / `error.status` 提取的有界标识符——status 至多 32 个字符、仅限
`[A-Za-z0-9_.-]` 字符集，超出长度或字符集的值折叠为固定标记 `unexpected-field`
——API 的 `error.message` 不会复制进作业诊断信息。读取为有界、单切分且不持久化
source 状态：重启后从第一页重读整个列表（at-least-once；请按各资源稳定的 `id` 去重）。

## 输出列

`resource = "activities"`（固定 12 列）：

| 列名 | 类型 | 说明 |
| --- | --- | --- |
| id | STRING | 活动唯一 ID；下游去重键 |
| published_at | STRING | ISO 8601 文本，按返回值原样输出 |
| channel_id | STRING | |
| channel_title | STRING | |
| type | STRING | `upload`、`subscription` 或 `playlistItem` |
| title | STRING | |
| description | STRING | |
| upload_video_id | STRING | 仅 `type = upload` 时非空，其余为 null |
| playlist_item_playlist_id | STRING | 仅 `type = playlistItem` 时非空 |
| playlist_item_playlist_item_id | STRING | 仅 `type = playlistItem` 时非空 |
| playlist_item_video_id | STRING | 仅 `type = playlistItem` 时非空 |
| subscription_resource_channel_id | STRING | 仅 `type = subscription` 时非空 |

`contentDetails` 的多态结构被展平为上述可空列：只有与 `type` 匹配的分支会被填充。

`resource = "playlist_items"`（固定 13 列）：`id`、`playlist_id`、`position`（INT，从 0 起
的序号）、`published_at`（加入播放列表时间，ISO 8601 文本）、`video_id`、`title`、
`description`、`channel_id`、`channel_title`、`video_owner_channel_id`（私有或已删除视频为
null）、`video_owner_channel_title`（同前）、`video_published_at`（同前）、`privacy_status`。
对不可访问的视频，API 会返回占位标题 `"Private video"` / `"Deleted video"` 并省略上传者与
发布时间字段。

## 任务示例

示例从环境变量读取密钥，真实凭据不会落盘到作业文件：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  YouTube {
    api_key = "${env:YOUTUBE_API_KEY}"
    resource = "activities"
    channel_id = "UCxxxxxxxxxxxxxxxxxxxxxx"
    start_date = "2024-01-01T00:00:00Z"
    end_date = "2024-02-01T00:00:00Z"
    page_size = 50
  }
}

sink {
  Console {}
}
```

## 凭据安全

- `api_key` **不在** SeaTunnel 内置配置脱敏敏感词列表中（内置包含 password、username、auth、token、access_key、secret_key）。如依赖配置脱敏保护作业文件，需要在脱敏配置的敏感词列表里显式加入 `api_key`。
- 优先使用运行时环境变量替换（`${env:YOUTUBE_API_KEY}`），避免在共享的作业文件中写死密钥。
- 连接器仅在 `X-Goog-Api-Key` 请求头中携带密钥：密钥不会进入请求 URL，服务方响应原文也不会复制进作业诊断信息。

## 变更日志

<ChangeLog />
