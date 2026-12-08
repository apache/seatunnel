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

## Description

Reads a bounded range of records from one shard of an Alibaba Cloud DataHub TUPLE topic. Use batch mode and source parallelism 1. Explicit sequence bounds make the range repeatable while its records remain within the topic retention period.

## Options

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| endpoint | string | Yes | | DataHub HTTP or HTTPS endpoint. |
| accessId | string | Yes | | Access key ID with permission to read the topic. |
| accessKey | string | Yes | | Access key secret. |
| project | string | Yes | | DataHub project. |
| topic | string | Yes | | TUPLE topic. |
| shard_id | string | Yes | | Shard to read. |
| start_sequence | long | Yes | | First sequence to read, inclusive. |
| end_sequence | long | Yes | | End of the range, exclusive. |
| fetch_size | int | No | 500 | Maximum records requested per page, from 1 to 1000. |
| timeout | int | No | 3000 | Connection and read timeout in milliseconds. |
| schema | config | Yes | | Output column names and SeaTunnel types. |

The start sequence must be nonnegative and less than the end sequence. An expired sequence, a gap, or a response that ends before the requested range causes the job to fail. A checkpoint records the next unread sequence.

The configured columns are selected by name. DataHub INTEGER maps to SeaTunnel INT. DataHub TIMESTAMP values are microseconds since the epoch and are returned as UTC wall-clock TIMESTAMP values. Choose a DECIMAL precision and scale that can represent the source values exactly. Other supported TUPLE types use the corresponding SeaTunnel types. This source supports explicit sequence ranges. Timestamp-based discovery, BLOB topics and subscription consumption are outside its scope.

## Example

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

## Changelog

<ChangeLog />
