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

import ChangeLog from '../changelog/connector-http-easypromos.md';

# Easypromos

## 描述

通过 [Easypromos REST API](https://easypromos-apiref.redoc.ly/) 批量读取账号数据。使用 White Label 或 Corporate 账号的访问令牌，API 返回该令牌可见的促销活动。作业并行度设为 1。

## 资源和输出

| 资源 | API 路径 | 读取范围 |
| --- | --- | --- |
| `promotions` | `/v2/promotions` | 账号 |
| `organizing_brands` | `/v2/organizing_brands` | 账号 |
| `stages` | `/v2/stages/{promotion_id}` | 促销活动 |
| `users` | `/v2/users/{promotion_id}` | 促销活动 |
| `participations` | `/v2/participations/{promotion_id}` | 促销活动 |
| `prizes` | `/v2/prizes/{promotion_id}` | 促销活动 |
| `rankings` | `/v2/ranking/{promotion_id}` | 每个促销活动最多 25 名用户的默认总排行 |

对于促销活动下的资源，数据源枚举令牌可见的全部促销活动，并逐个读取所选资源。前六种资源使用集合响应中的正整数 `next_cursor` 分页。每个促销活动的排行榜返回一个数组。

每行有三个 STRING 列。`entity_id` 是原始 `id` 的十进制表示。活动下的记录使用 `promotion_id` 标识所在活动，账号级资源的该列为 SQL null。`data` 保留上游 JSON 对象、嵌套结构、空值和数值精度。连接器保留重复行。记录可能包含个人信息和奖品信息，目标端需应用相应的访问权限。

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `token` | string | 是 | | 所选 Easypromos 账号的访问令牌。 |
| `resource` | string | 是 | | 上表中的一种资源。 |
| `max_pages` | int | 否 | `10000` | 单作业的逻辑页数上限，包含活动枚举，范围 1–100000。 |
| `max_response_bytes` | int | 否 | `8388608` | 传输体和解压体各自的字节上限，范围 1024–33554432。 |
| `max_attempts` | int | 否 | `4` | 每页 HTTPS 尝试总次数，范围 1–10。 |
| `connect_timeout_ms` | int | 否 | `10000` | TCP 连接超时，范围 1–120000 毫秒。 |
| `read_timeout_ms` | int | 否 | `30000` | Socket 读取超时，范围 1–300000 毫秒。 |
| `request_deadline_ms` | int | 否 | `120000` | 每页的总时限，包含全部 HTTPS 尝试和等待，范围 1–300000 毫秒。 |
| `tls_trust_certificate` | string | 否 | | 工作节点可读的 PEM 或 DER 信任证书绝对路径，默认使用 JVM 信任库，始终核验主机名。 |

连接器通过 HTTPS GET 请求 `api.easypromosapp.com`。上游每个令牌每分钟限 800 次请求，单读取器按此频率发起请求。使用同一令牌的并行作业共享上游配额。收到 HTTP 429 时，如果没有可用的 `Retry-After`，会在配置的时限内尝试等待 60 秒。

## 检查点恢复

检查点保留活动枚举和结果读取位置、已接受的分页游标及部分结果页摘要。部分结果发生变化，或恢复位置的活动标识和游标发生变化时，恢复在发出后续结果之前报错。恢复已完成的分片无需请求 API。不同请求之间的上游数据变化可能影响作业读到的记录集合。

## 示例

~~~hocon
env {
  job.mode = "BATCH"
  parallelism = 1
  checkpoint.interval = 10000
}
source {
  Easypromos {
    token = "${EASYPROMOS_ACCESS_TOKEN}"
    resource = "participations"
  }
}
sink {
  Console {}
}
~~~

## 变更日志

<ChangeLog />
