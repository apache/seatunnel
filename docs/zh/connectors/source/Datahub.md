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

import ChangeLog from '../changelog/connector-datahub.md';

# DataHub

## 说明

从阿里云 DataHub 的一个 TUPLE Topic 分片读取指定序列范围。使用批处理模式，Source 并行度设为 1。只要记录仍在 Topic 的保留期内，就能重复读取同一范围。

## 参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| endpoint | string | 是 | | DataHub HTTP 或 HTTPS 地址。 |
| accessId | string | 是 | | 有权读取 Topic 的访问密钥 ID。 |
| accessKey | string | 是 | | 访问密钥。 |
| project | string | 是 | | DataHub 项目。 |
| topic | string | 是 | | TUPLE Topic。 |
| shard_id | string | 是 | | 要读取的分片。 |
| start_sequence | long | 是 | | 起始序列号，包含此序列。 |
| end_sequence | long | 是 | | 结束序列号，不包含此序列。 |
| fetch_size | int | 否 | 500 | 单次请求的最大记录数，范围为 1 到 1000。 |
| timeout | int | 否 | 3000 | 连接和读取超时，单位为毫秒。 |
| schema | config | 是 | | 输出列名和 SeaTunnel 数据类型。 |

起始序列号须为非负数且小于结束序列号。起始记录已过期、返回结果有缺口或未读完指定范围时，作业会失败。Checkpoint 记录下一条待读取的序列号。

连接器按名称选择输出列。DataHub INTEGER 对应 SeaTunnel INT。DataHub TIMESTAMP 使用 Unix 纪元以来的微秒数，读取为 UTC 时区的日期和时间值。DECIMAL 的精度和小数位必须能精确表示源值。其余支持的 TUPLE 字段使用对应的 SeaTunnel 类型。本连接器读取显式指定的序列范围，暂不支持按时间定位、BLOB Topic 或订阅消费。

## 示例

~~~hocon
env {
    job.mode = "BATCH"
    parallelism = 1
}

source {
    DataHub {
        endpoint = "https://datahub.example.com"
        accessId = "your-access-key-id"
        accessKey = "your-access-key-secret"
        project = "events_project"
        topic = "events"
        shard_id = "0"
        start_sequence = 100
        end_sequence = 200
        schema {
            fields {
                event_id = bigint
                event_time = timestamp
                message = string
            }
        }
    }
}

sink {
    Console {}
}
~~~

## 变更日志

<ChangeLog />
