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

import ChangeLog from '../changelog/connector-http-eventee.md';

# Eventee

## 描述

按照当前[官方API](https://docs.eventee.com/)及其[OpenAPI规范](https://docs.eventee.com/openapi.yaml)，从固定 `https://eventee.com/public/api/v1/` 读取九类资源。活动专属 api_token 仅放在 `Authorization: Bearer`，令牌已绑定一个活动，不再传活动ID。只发送带JSON头的GET，不访问记录中的URL；构造、枚举、reader初始化不做额外远端探测。

halls、days、lectures、speakers、workshops、pauses、tracks 七类日程共用一次 `/content` 响应，按上述顺序只输出所选数组。partners和participants分别读各自根数组接口。默认全选，资源必须非空、无重复，输入顺序不改变规范输出/恢复顺序。只获取所需响应组。接口不分页，不编造页码、offset、活动或日期参数，也不额外探测空页或截断结果。

## 输出

| 字段 | 类型 | 描述 |
| --- | --- | --- |
| resource | STRING | 所选资源族名称。 |
| id | STRING | 精确原生数值ID，参与人则使用email标识。 |
| record | STRING | 完整原生JSON，保留嵌套、null及数值精度。 |

八类数值标识使用id，不经double转换，规范十进制字符串最多128字符，在指数展开前检查精度和scale。参与人使用非空白且最多4096字符的email，包括官方匿名或已删除账户不含@的占位符；不做邮箱格式或可投递性校验，不按email去重。原生参与人id、角色、票据、签到及其他字段保留在record。重复记录正常保留。

## 配置

| 名称 | 类型 | 必填 | 默认值 |
| --- | --- | --- | --- |
| `api_token` | string | 是 | `-` |
| `resources` | list | 否 | `上述九类资源` |
| `max_rows_per_response` | int | 否 | `20000` |
| `max_response_bytes` | int | 否 | `16777216` |
| `connect_timeout_ms` | int | 否 | `10000` |
| `request_timeout_ms` | int | 否 | `30000` |
| `operation_timeout_ms` | int | 否 | `120000` |
| `max_retries` | int | 否 | `3` |
| `max_retry_delay_ms` | int | 否 | `60000` |
| `tls_trust_certificate` | string | 否 | `-` |

活动令牌为非空可见ASCII，最多4096字符。max_rows_per_response为1～100000，限制一次content响应中所有所选数组原始记录的合计数量，不按资源个数放大预算；各独立根数组也使用同样上限。发布响应组第一条记录前校验全部所选数组和记录。未选内容不输出，但仍参与完整响应恢复摘要。

max_response_bytes分别限制压缩传输体与解压体为1024～67108864字节。连接/单次请求超时100～300000毫秒，整响应operation时限包含尝试、重试、等待、解析与摘要，不小于单次请求且最多600000毫秒。额外重试0～8次，等待同时受max_retry_delay_ms（250～600000毫秒）和剩余整次时限限制。

官方配额每分钟200请求，耗尽返回HTTP400及X-RateLimit-Remaining:0。只有400恰好携带一个值为0的此头才作为配额耗尽处理，至少等待60000毫秒；普通400不盲重试。适当传输失败及408/429/500/502/503/504也采用有界重试。成功坏JSON、鉴权错误、重定向不盲重放。诊断不包含凭据、上游正文或底层异常。配置预算不足以等待上游要求时明确失败。

可选信任锚是单张内联PEM或Base64 DER X.509证书，最多16384字符，仅作用当前Source，保留域名校验且不改全局信任。

## 恢复与限制

一个有效reader读取最多三组响应，额外并行任务空闲完成。断点保存凭据/资源范围摘要、组序号、已发布行数及完整原始响应规范摘要，不保存令牌、原始记录或证书。分配和快照复制发布状态；最后一条所选记录完成时原子推进到下一组，空组也直接推进而非虚构分页。

部分恢复先验证完整响应再发后缀，包括未选数组和额外信封元数据。允许对象键重排，内容或数组顺序变化失败。组内行号跨所选数组边界保持精确。已完成组不重读，终态恢复零HTTP。恢复要求相同活动令牌与资源集合。在线活动数据不是事务快照，此批Source不提供跨任务共享增量水位。真实账户互操作和运行有效性仍需验证，不能由已编写容器fixture代替。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  Eventee {
    api_token = ${EVENTEE_API_TOKEN}
    resources = ["halls", "days", "lectures", "participants"]
  }
}
sink { Console {} }
```

## 变更日志

<ChangeLog />
