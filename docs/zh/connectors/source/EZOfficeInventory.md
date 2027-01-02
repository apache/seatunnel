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

import ChangeLog from '../changelog/connector-http-ezofficeinventory.md';

# EZOfficeInventory

## 说明

按[官方旧版 API](https://ezo.io/ezofficeinventory/developers/)读取17类资源，仅向 `https://<subdomain>.ezofficeinventory.com` 发送GET，使用原生 `token` 请求头。须在Settings > Integrations > API Integration开启API并生成公司token。不自动替换为独立的v2 Bearer/.json协议，不跟随返回URL或重定向，初始化和枚举不提前发送认证请求。

| Resource | Native path | Records | Required identity |
| --- | --- | --- | --- |
| inventories | /inventory.api | assets | identifier |
| assets | /assets.api | assets | identifier |
| checked_out_assets | /assets/filter.api | assets | identifier |
| asset_stocks | /stock_assets.api | assets | identifier |
| members | /members.api | members | id |
| locations | /locations/get_line_item_locations.api | locations | id |
| groups | /assets/classification_view.api | groups[*].group | id |
| subgroups | /groups/get_sub_groups.api | sub_groups | id |
| vendors | /assets/vendors.api | vendors[*].vendor | id |
| labels | /print_label_templates.api | print_label_templates | id |
| custom_fields | /assets/custom_attributes.api | custom_attributes | id |
| purchase_orders | /purchase_orders.api | purchase_orders | id |
| bundles | /bundles.api | bundles | - |
| carts | /baskets.api | baskets | - |
| inventory_histories | /inventory/{sequence_num}/history.api | history | - |
| asset_histories | /assets/{sequence_num}/history_paginate.api | history | - |
| asset_stock_histories | /stock_assets/{sequence_num}/history.api | history | - |

资源选择非空且不重复，按表中顺序遍历。四类资产目录请求图片/文档URL、自定义字段和文档详情，checked_out_assets另带status=checked_out。members/locations/vendors请求自定义字段，locations带status=all，groups带文档详情。groups/vendors解开原生group/vendor包装，保留对象未知字段。不额外发送未经核实的per_page或筛选参数。

三类历史会完整发现对应inventory/assets/stock_assets父目录，即使未选择输出父记录。路径使用 **sequence_num**，不是数据库id或identifier。三类父编号独立收集；父记录重复时仍按选择输出，但同一序列号只展开一次历史。需要历史时缺失合法父序列号整页失败；仅目录读取不要求该可选字段。数据行和历史本身不去重。

## 分页与时间

原生页码从1开始，目录每页25条，历史每页5条，不发送可配置页大小。满页继续，短页或空页结束。满页需要继续却超过页数预算时在该页输出前失败，不静默截断。max_parents限制三类不同父编号总和。不编造尚未核实的总页数字段路径，也不套用v2元数据；未文档化的端点变体仍待真实账号验证。

start_date为必填、严格UTC秒精度YYYY-MM-DDTHH:mm:ssZ，历史下界包含；可选end_date为不包含的上界，须晚于起点。省略上界时枚举一次冻结当前UTC时刻，恢复不漂移。目录不按日期筛选。历史会扫描全部原生页，不假定时间排序，不因某页全是旧数据提前停止。

旧版历史updated_at不带偏移，格式YYYY-MM-DD HH:mm:ss。history_timezone使用Java ZoneId解释，默认UTC。必须按实际租户确认并设置正确时区；默认值是一项明确解释规则，不能证明所有租户都返回UTC。夏令时歧义或不存在的本地时刻明确报错，不猜偏移。原生时间字段保留在record，不做改写。这是有界导出，不是跨任务持续增量水位。

## 输出

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| resource | STRING | 原生资源名 |
| parent_sequence_num | STRING | 历史父序列号；目录为null |
| record_id | STRING | 有必需主键时的原生identifier/id；其他为null |
| record | STRING | 完整原生提取对象JSON |

保留字符串身份、精确数值、嵌套/null、原单位与未知字段。不为bundles/carts/histories制造主键，可选id保留在record。数值身份在指数展开前有上限。包装、身份、时间及发现/行/字节边界异常在整页发布前拒绝，不输出合法前缀。

## 参数

| Name | Type | Required | Default |
| --- | --- | --- | --- |
| `api_key` | string | Yes | `-` |
| `subdomain` | string | Yes | `-` |
| `start_date` | string | Yes | `-` |
| `end_date` | string | No | `Frozen enumeration time` |
| `history_timezone` | string | No | `UTC` |
| `resources` | list | No | `All 17 resources` |
| `max_pages_per_resource` | int | No | `10000` |
| `max_parents` | int | No | `10000` |
| `max_rows_per_response` | int | No | `20000` |
| `max_response_bytes` | int | No | `16777216` |
| `connect_timeout_ms` | int | No | `10000` |
| `request_timeout_ms` | int | No | `30000` |
| `operation_timeout_ms` | int | No | `120000` |
| `max_retries` | int | No | `3` |
| `max_retry_delay_ms` | int | No | `60000` |
| `tls_trust_certificate` | string | No | `-` |

subdomain为单个小写DNS标签，1..63个ASCII字母/数字/连字符，不允许首尾连字符、点、协议、端口、路径或userinfo。token为非空可打印ASCII，最多4096字符，不接受任意API地址。

页/父/行上限范围1..100000，同时执行原生25/5条页上限。线上与解压后字节独立限制1024..67108864。连接/单次请求超时100..300000毫秒；整个操作超时覆盖请求、重试、等待、校验，不小于请求超时且不超过600000。重试次数0..8，等待上限250..600000毫秒。瞬时I/O及HTTP 408/429/500/502/503/504受预算重试；永久错误、重定向和非法成功响应不盲目重放，超长等待建议失败。校验UTF8、JSON类型/重复键/深度及gzip。

可选tls_trust_certificate仅向当前Source加入单个PEM或Base64 DER X.509信任证书，最多16384字符，保留主机名校验。取消关闭活动连接，连接器异常不携带token、证书或上游响应正文。

## 恢复

独立复制的状态包含冻结上界范围、三父列表、资源/父/页/发布行号及完整响应规范摘要，不含key、证书或原始记录。部分页恢复先核对完整响应，再发布未提交后缀；对象键重排允许，前缀/后缀/顺序/长度变化拒绝。发现仅整页完成才提交，已提交发现/父/页不重读。租户、key、资源、时间、时区改变及畸形状态在HTTP前拒绝，终态恢复零请求。该保证不等于远端API与任意Sink的分布式事务。

## 示例

```hocon
env { job.mode = "BATCH" }
source {
  EZOfficeInventory {
    api_key = ${EZO_API_KEY}
    subdomain = "your-company"
    start_date = "2024-02-01T00:00:00Z"
    end_date = "2024-03-01T00:00:00Z"
    history_timezone = "UTC"
    resources = ["assets", "asset_histories", "members"]
  }
}
sink { Console {} }
```

编译与运行E2E只走GitHub CI。独立TLS夹具不能证明真实账号权限、端点变体、租户时间约定及动态集合一致性。

<ChangeLog />
