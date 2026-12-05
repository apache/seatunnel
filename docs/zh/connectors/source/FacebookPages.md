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

import ChangeLog from '../changelog/connector-http-facebookpages.md';

# FacebookPages

## 说明

从固定 `https://graph.facebook.com` 使用带版本的GET读取八类Page内容/洞察资源，与广告账号报表是独立能力。默认v26.0，变更版本需显式选择仍受支持的vN.0。参考[Page接口](https://developers.facebook.com/docs/graph-api/reference/page/)和[分页规则](https://developers.facebook.com/docs/graph-api/results/)。

| Resource | Native request | Context |
| --- | --- | --- |
| page | /{page} | Singleton Page |
| post | /{page}/feed | Native Page feed, including visible visitor/tagged posts |
| post_insights | /{post}/insights | Hidden feed-ID discovery |
| page_insights | /{page}/insights | Optional at-most-90-day windows |
| video_insights | /{video}/video_insights | Hidden /{page}/videos discovery |
| reel_insights | /{reel}/video_insights | Hidden /{page}/video_reels discovery |
| comment | /{post}/comments | Hidden feed discovery; filter=stream includes visible replies |
| rating | /{page}/ratings | Native recommendations/reviews; no fabricated key |

资源非空且不重复。三类隐藏ID发现列表独立、有界且不输出；post_insights/comment复用feed发现。父ID重复只展开一次，数据重复保留。独立读取洞察端点，避免字段展开内层分页被截断。所选资源权限不足明确失败，不静默跳过。

## 认证与权限

token_type=page直接使用Page token；user在首次读取时延迟GET page?fields=access_token并仅在reader内存缓存返回的Page token。初始化不提前请求；恢复后重新交换，不将生成的token写入checkpoint。[Meta访问令牌说明](https://developers.facebook.com/documentation/facebook-login/guides/access-tokens)区分令牌类型，[Meta官方Postman集合](https://www.postman.com/meta/messenger-platform-api/collection/iyp204x/messenger-platform-api)提供Graph Bearer头认证配置。本实现仅通过Authorization头发送token，不复制返回URL中的access_token。

App审核、Page任务和scope须由账号满足；Page/评论可能需要pages_read_engagement/pages_read_user_content及MODERATE任务，洞察需要read_insights和相应视频/Page权限。受限数据遵循Meta权限，缺少必需原生id的评论明确报错，原生空数组合法。要求appsecret_proof的应用须满足其集成要求；本连接器不生成该proof，也不提供OAuth登录/refresh-token流程。

## 字段、指标与日期

Page默认id/name，post默认id/message/created_time/updated_time；page_fields/post_fields可选择其他支持的简单原生字段名，并始终加入id。默认值不代表请求全部Page字段，也不证明全部字段权限。保留完整返回对象、精确数值、null、未知字段和原始时间/指标单位，不原地改写时间，也不按每日value拆行。

四组洞察指标可配置且非空，须适用于当前Graph版本、内容和权限；无效或废弃指标整次失败，不静默剔除。可选page_insights_period发送原生聚合周期。不同窗口的同一指标身份仍作为独立记录保留。

start_date **仅影响Page Insights**。省略时请求服务商默认窗口，不冒充完整历史；设置时按不超过90天的连续窗口发送since/until Unix时间。end_date可显式限定上界，省略则枚举时冻结一次UTC当前时刻，恢复不漂移。window_start/window_end标注请求窗口，不对每个values点本地过滤。数据保留期、当日计数与周期边界仍按Meta规则，参考[洞察接口](https://developers.facebook.com/docs/graph-api/reference/insights/)。

post默认完整feed，不受start_date缩短。post_start_date显式开启post输出的原生since/until筛选，共用可选/冻结上界；依据创建时间，老帖编辑需完整刷新。评论/洞察的隐藏feed发现保持完整。日期使用严格UTC秒精度YYYY-MM-DDTHH:mm:ssZ。显式end须晚于所有提供的start，且至少有一种start。本有界连接器不维护跨任务增量水位或自动两日回看。

## 分页与恢复

列表/游标型paging.next决定继续，即使当前页空或短也继续。Insights时间型链接描述相邻日期窗口，不把它当作当前窗口的额外节点分页；显式Page Insights由本地不超过90天窗口推进，默认/生命周期读取保持原生请求窗口。Insights游标分页仍继续，feed时间导航按配置边界重建。只有终态cursor而无next时结束。验证HTTPS域名/版本/路径，仅提取after或since/until并重建固定请求，不跟随URL或复制其凭证。固定fields/metric/period/limit不得改变，显式时间窗不可扩张；重复键、未支持控制及导航循环明确失败。page_size是请求的原生limit，另有独立原始节点数上限。Meta游标失效时恢复失败，不静默重置造成重复；端点特有分页变体仍待互通验证。

完整响应预校验并计算指纹，在已接收的行之间释放checkpoint锁。父发现整页完成才提交。快照独立复制冻结范围、父ID、导航/摘要及资源/父或窗口/页/行位置，不含凭证、原始响应URL、证书或记录。部分恢复允许对象键重排，拒绝前缀/后缀/数组顺序/长度变化；已提交转换不重读，终态零请求。该语义不等于远端Graph与任意Sink之间的分布式事务。

## 输出

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| resource | STRING | 输出资源名 |
| page_id | STRING | 配置的Page ID/用户名 |
| parent_id | STRING | 子读取的post/video/reel父ID；其他为null |
| record_id | STRING | 原生文本id；评价/推荐为null |
| window_start | STRING | 显式Page Insights请求窗口起点；其他为null |
| window_end | STRING | 显式Page Insights请求上界；其他为null |
| record | STRING | 完整原生提取对象JSON |

## 参数

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `access_token` | string | Yes | `-` |
| `page_id` | string | Yes | `-` |
| `token_type` | string | No | `page` |
| `api_version` | string | No | `v26.0` |
| `start_date` | string | No | `-` |
| `end_date` | string | No | `-` |
| `post_start_date` | string | No | `-` |
| `page_insights_period` | string | No | `-` |
| `page_fields` | list | No | `id, name` |
| `post_fields` | list | No | `id, message, created_time, updated_time` |
| `page_insights_metrics` | list | No | `page_total_actions, page_post_engagements, page_fan_adds_by_paid_non_paid_unique, page_media_view, page_total_media_view_unique` |
| `post_insights_metrics` | list | No | `post_media_view, post_total_media_view_unique, post_clicks, post_clicks_by_type, post_reactions_by_type_total` |
| `video_insights_metrics` | list | No | `total_video_views, total_video_complete_views, total_video_avg_time_watched, total_video_view_total_time, total_video_reactions_by_type_total` |
| `reel_insights_metrics` | list | No | `blue_reels_play_count, fb_reels_total_plays, fb_reels_replay_count, post_video_avg_time_watched, post_video_view_time, post_video_likes_by_reaction_type, post_video_social_actions` |
| `page_size` | int | No | `100` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_parents` | int | No | `10000` |
| `max_windows` | int | No | `10000` |
| `max_rows_per_response` | int | No | `20000` |
| `resources` | list | No | `All eight output families` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

路径ID为1..512个ASCII字母/数字/下划线/点/连字符，排除纯点路径段。token为非空可打印ASCII，最多4096字符。字段/指标列表最多200个不同简单名称，连接后不超过8192字符。page_size为1..100，页/父/窗口/原始节点预算1..100000；仍须继续却达到上限时在当前页输出前失败，不截断。

线上/解压字节独立限制1024..67108864。连接/单次请求超时100..300000毫秒；整个操作超时覆盖请求、等待与校验，不小于请求超时且不超过600000，系统DNS解析行为仍为外部网络约束。重试次数0..8，等待上限250..600000毫秒。HTTP瞬时错误、原生transient及公开限流码受预算重试。X-Business-Use-Case-Usage恢复估计单位为**分钟**，取最大值换算，不把超预算等待截短后提前重试；永久认证/权限/指标错误不盲目重放，不输出上游正文。参考[Meta限流说明](https://developers.facebook.com/docs/graph-api/overview/rate-limiting/)。

可选tls_trust_certificate仅加入当前Source的单PEM或Base64 DER X.509信任证书，最多16384字符，保持主机名校验。校验UTF8、JSON类型/重复键/深度、gzip及压缩前后上限；取消关闭活动连接。

## 示例

请在作业的环境配置中保留 `shade.options = ["access_token"]`，以遮蔽已解析配置日志中的访问令牌。

```hocon
env {
  job.mode = "BATCH"
  shade.options = ["access_token"]
}
source {
  FacebookPages {
    access_token = ${FACEBOOK_PAGE_TOKEN}
    page_id = "your-page-id-or-username"
    token_type = "page"
    api_version = "v26.0"
    resources = ["page", "post", "comment", "page_insights"]
    page_fields = ["id", "name", "about"]
    post_fields = ["id", "message", "created_time", "updated_time"]
    page_insights_metrics = ["page_media_view"]
    page_insights_period = "day"
    start_date = "2026-08-01T00:00:00Z"
    end_date = "2026-11-01T00:00:00Z"
  }
}
sink { Console {} }
```

编译和运行E2E仅GitHub CI。独立TLS夹具不能证明真实账号App审核/scope、指标可用性、保留期、token互通或动态集合一致性。

<ChangeLog />
