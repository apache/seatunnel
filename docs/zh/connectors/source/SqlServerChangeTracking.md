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

import ChangeLog from '../changelog/connector-sqlserver-change-tracking.md';

# SqlServerChangeTracking Source

读取一个 SQL Server 数据库中表的 Change Tracking 净变化。每轮同步使用 SQL Server 提供的版本号和主键。新增和更新可附带同一数据库快照中的当前行，删除始终保留变更跟踪返回的主键。

## 使用前提

- 在数据库启用 `ALLOW_SNAPSHOT_ISOLATION` 和 Change Tracking，并在所选表启用 Change Tracking。
- 所选表使用单列数值主键。登录账号需有每张表的 `VIEW CHANGE TRACKING` 和主键列的 `SELECT` 权限。`include_current = true` 时，还需有其余列的 `SELECT` 权限。
- 若发行包未在 `lib/` 中提供 SQL Server JDBC 驱动，请在客户端和引擎 Worker 的 `${SEATUNNEL_HOME}/plugins/SqlServerChangeTracking/lib/` 中安装。连接器使用仓库中 SQL Server JDBC 连接器管理的同版本驱动。连接默认加密并校验服务端证书。

## 配置项

| 参数 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| host | 是 | | SQL Server DNS 名称或 IP 地址。 |
| database | 是 | | 已启用 Change Tracking 的数据库。 |
| username | 是 | | SQL Server 登录名。 |
| password | 是 | | SQL Server 登录密码。 |
| table_groups | 是 | | 1 至 32 个数据库内的跟踪表选择规则。 |
| port | 否 | 1433 | SQL Server TCP 端口。 |
| include_current | 否 | true | 从同一快照联接当前行。设置 false 时仅输出主键和跟踪字段。 |
| scan_once | 否 | false | 设为 true 时，完成一轮同步后结束有界作业。 |
| table_order | 否 | catalog | `catalog` 保留组顺序和组内数据库对象顺序。`alphabetical` 按 schema 和表名排序。 |
| database_generation | 否 | 空值 | 数据库从备份恢复且丢失变化后，设置新的标识。恢复时会拒绝旧标识的 Checkpoint。 |
| trust_server_certificate | 否 | false | 设为 true 时，加密连接跳过证书校验。 |
| login_timeout_s | 否 | 15 | 建立连接的时限，1 至 120 秒。 |
| query_timeout_s | 否 | 30 | SQL 语句的时限，1 至 120 秒。 |
| socket_timeout_ms | 否 | 45000 | 驱动 Socket I/O 时限，1,000 至 180,000 毫秒。 |
| snapshot_timeout_ms | 否 | 180000 | 包含下游背压在内的单轮快照时限，1,000 至 900,000 毫秒。 |
| poll_interval_ms | 否 | 1000 | 一轮同步完成后的等待时长，50 至 60,000 毫秒。 |
| page_size | 否 | 256 | 单条原生 SQL 最多读取的行数，1 至 4,096。 |
| max_row_bytes | 否 | 1048576 | 单行内存数据预算，1,024 至 8,388,608 字节。 |
| max_page_bytes | 否 | 8388608 | 单页内存数据预算，1,024 至 33,554,432 字节，不小于 `max_row_bytes`。 |

每个 `table_groups` 项可设置 `schema`（默认 `dbo`）、`table_pattern`（SQL LIKE，默认 `%`）、`exclude_pattern`（可选，使用 Java 正则对完整表名匹配）和 `initial_version`（默认 `-1`）。值为 `-1` 时以作业规划阶段发现的当前版本为起点。指定的非负版本为排除边界，必须在数据库当前可读取的版本范围内。重叠的组为同一表指定相同版本时只读取一次，版本冲突时作业失败。单个作业最多选择 128 张跟踪表。数据库表名和列名使用 SQL 标识符引用，选择规则和版本使用参数绑定。

## 输出与恢复

输出所选物理列，以及 `SYS_CHANGE_VERSION`（BIGINT）、`SYS_CHANGE_CREATION_VERSION`（可空 BIGINT）、`SYS_CHANGE_OPERATION`（STRING）、`SYS_CHANGE_COLUMNS`（可空 BYTES）和 `SYS_CHANGE_CONTEXT`（可空 BYTES）。只读跟踪表模式仅输出主键和这五个字段。`I` 对应 INSERT，`U` 对应 UPDATE_AFTER，`D` 对应 DELETE。删除时联接的非主键列为空。列更新掩码和上下文保留原始二进制，掩码可通过 SQL Server 的 `CHANGE_TRACKING_IS_COLUMN_IN_MASK` 解释。

将 Source 并行度设置为 1。Reader 在同一 SNAPSHOT 事务中校验所有表的最小有效版本，并在查询前捕获本轮上限。每次只保留一页已解码记录。全部记录输出且读取事务关闭后，Checkpoint 才能提升同步版本。若作业在一轮内中断，恢复时从上一个已完成的同步版本重新读取。此前记录可能重复，同一主键的后续变更也可能在 SQL Server 合并。Change Tracking 提供净变化与当前值，无法恢复之前的行版本或中间变更历史。

Checkpoint 的版本超出有效范围、表结构变化或表跟踪实例变化时，作业失败。数据库从备份恢复且丢失数据后，应从已知版本重新初始化同步。备份恢复可能复用版本范围时，使用 `database_generation` 标记新实例。Change Tracking 无法返回启用前就已存在的行，需要这些数据时应先单独执行数据库快照读取。

以下流式作业会打印作业规划完成后产生的变更。请替换为测试数据库的连接信息和凭据。仅在允许打印行内容的环境中使用 Console。

```hocon
env {
  job.mode = "STREAMING"
  parallelism = 1
}
source {
  SqlServerChangeTracking {
    plugin_output = "ct_rows"
    host = "sqlserver.example.com"
    database = "orders"
    username = "${sql_user}"
    password = "${sql_password}"
    table_groups = [
      { schema = "dbo", table_pattern = "sales_%", exclude_pattern = "sales_tmp.*", initial_version = -1 }
    ]
  }
}
sink {
  Console {
    plugin_input = "ct_rows"
  }
}
```

[Microsoft SQL Server Change Tracking 文档](https://learn.microsoft.com/zh-cn/sql/relational-databases/track-changes/work-with-change-tracking-sql-server)

## 变更日志

<ChangeLog />
