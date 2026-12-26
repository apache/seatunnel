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

import ChangeLog from '../changelog/connector-http-pipedrive.md';

# Pipedrive

> Pipedrive API v2 商机数据源连接器

## 描述

通过 [`GET /api/v2/deals`](https://developers.pipedrive.com/docs/api/v1/Deals#getDeals) 读取商机。
该接口读取未归档商机，默认排除已删除商机，并受 API Token 所属用户的数据可见范围限制。
当前版本不读取归档商机、删除记录、其他实体或变更事件。

## 主要特性

- [x] 批处理
- [ ] 流处理
- [ ] 精确一次
- [ ] 列裁剪
- [ ] 并行读取

Source 的并行度必须设为 **1**。连接器使用现有 HTTP/JSON 依赖，无需 Pipedrive SDK。

## 配置项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| base_url | String | 是 | - | 明确信任的公司 API 根地址，例如 `https://your-company.pipedrive.com/api/v2`。必须以 `/api/v2` 结尾，可带尾部斜杠；不能包含用户信息、查询参数或片段。 |
| token | String | 是 | - | 个人 API Token，仅通过 `x-api-token` 请求头传递。当前不支持 OAuth。 |
| schema | Config | 是 | - | 非空字段定义，对应单条商机对象，不是整个响应。 |
| page_size | Int | 否 | 100 | 每页请求条数，范围 1～500。 |
| updated_since | String | 否 | - | `update_time` 包含边界的下限，RFC3339 格式，必须包含秒和明确时区偏移。 |
| updated_until | String | 否 | - | `update_time` 不包含边界的上限，RFC3339 格式，必须包含秒和明确时区偏移。同时设置时必须晚于 `updated_since`。 |
| retry | Int | 否 | 3 | 每页遇到 HTTP 429、5xx 时的额外重试次数，范围 0～10。其他状态、传输错误和无效响应使任务失败。 |
| retry_backoff_ms | Int | 否 | 1000 | 指数退避初始毫秒数，范围 1～60000，上限 60000 毫秒。 |
| request_timeout_ms | Int | 否 | 30000 | 建连、连接池等待和 socket 无数据超时毫秒数，范围 1～300000；不是整个任务的期限。 |
| allow_insecure_http | Boolean | 否 | false | 仅允许隔离测试服务使用 HTTP 和虚假 Token；真实 Token 不得开启。 |
| common-options | Config | 否 | - | [Source 公共配置](../common-options/source-common-options.md)。 |

## 认证与分页

使用 Token 对应的公司 API 根地址。默认要求 HTTPS，不跟随重定向。不要把 Token 写进 `base_url`，可使用示例中的环境变量引用传入密钥。

按 `id` 升序请求，通过 `additional_data.next_cursor` 读取下一页，不解释或持久化游标。游标为 null 时结束，即使末页已满；中间空页带有下一页游标时继续读取。游标元数据缺失或格式错误、游标重复、API 返回失败、JSON 对象键重复、数据无法通过 JSON 格式转换，都会明确失败，不会被当成成功的空结果。单次响应解压后最多 32 MiB，超限会明确报错并提示减小 `page_size`。

为检测分页循环，读取器每批最多记录 100,000 个游标。每个游标最多包含 4,096 个 UTF-16 代码单元，每批累计最多 8,388,608 个代码单元。超过任一限制，任务会在输出该页数据前失败。若游标历史已满，可用 `updated_since` 和 `updated_until` 将任务拆分为更小的时间段。

HTTP 429/5xx 的有效 `Retry-After`（秒数或 HTTP 日期）优先于指数退避。如果要求等待超过 60 秒，任务明确失败，留待稍后重试，不提前向服务端重发。缺失或无效的响应头使用配置的退避时间。取消任务会中止当前 HTTP 请求并唤醒重试等待。

## 字段映射与恢复

连接器请求默认商机字段，不发送 `include_fields`、`include_labels` 或 `include_option_labels`；仅在 schema 中声明这类可选字段，不会使 API 返回它们。自定义字段的键是 API 使用的 40 位哈希，不是显示名称。类型不同的自定义字段应使用 ROW；MAP 要求所有值使用同一种类型。

按字段名从每条 `data` 对象读取，忽略未声明字段，缺失字段输出 null。嵌套值使用现有 JSON 格式的 ROW/MAP/ARRAY 转换能力。金额使用适当精度的 DECIMAL；需要保留 RFC3339 时间原始偏移时使用 STRING。

这是有界 API 扫描，**不保证事务快照，也不是 CDC**。分页期间数据可能被修改或变得不可见，日期过滤不会冻结数据。Checkpoint 保留整个 split，恢复时按相同配置从第一页重读，因此可能重复输出已经发出的商机。需要去重时，应使用以商机 ID 为键的幂等/upsert Sink。连接器不持久化跨任务的增量水位，连续时间窗口由调用方管理。

## 示例

提交前在运行环境设置 `PIPEDRIVE_API_TOKEN`。`Console` 适合开发沙箱，实际使用时请选择合适的数据目的地。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}
source {
  Pipedrive {
    base_url = "https://your-company.pipedrive.com/api/v2"
    token = ${PIPEDRIVE_API_TOKEN}
    page_size = 100
    updated_since = "2026-01-01T00:00:00Z"
    updated_until = "2026-02-01T00:00:00Z"
    schema {
      fields {
        id = bigint
        title = string
        value = "decimal(30, 8)"
        currency = string
        status = string
        update_time = string
      }
    }
  }
}
sink {
  Console {}
}
```

<ChangeLog />
