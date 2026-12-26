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

Read SQL Server Change Tracking for tables in one database. Each synchronization uses the version and primary key reported by SQL Server. An insert or update can include the current row from the same database snapshot. A deletion always retains the tracked primary key.

## Prerequisites

- Enable `ALLOW_SNAPSHOT_ISOLATION` and Change Tracking on the database, then enable Change Tracking on the selected tables.
- Use tables with a single numeric primary key. Grant the login `VIEW CHANGE TRACKING` and `SELECT` on the primary key of each selected table. When `include_current = true`, also grant `SELECT` for its other columns.
- Place the SQL Server JDBC driver in `${SEATUNNEL_HOME}/plugins/SqlServerChangeTracking/lib/` on the client and engine workers unless the distribution already provides it in `lib/`. The connector uses the same managed driver version as the existing SQL Server JDBC connector. The driver uses TLS and checks the server certificate by default.

## Options

| Option | Required | Default | Description |
| --- | --- | --- | --- |
| host | Yes | | SQL Server DNS name or IP address. |
| database | Yes | | Database with Change Tracking enabled. |
| username | Yes | | SQL Server login. |
| password | Yes | | SQL Server login password. |
| table_groups | Yes | | 1 to 32 selectors for the tracked tables in this database. |
| port | No | 1433 | SQL Server TCP port. |
| include_current | No | true | Join changes to their current values in the same snapshot. With false, return only the primary key and tracking fields. |
| scan_once | No | false | Set true for a bounded job that completes after one synchronization. |
| table_order | No | catalog | `catalog` keeps group order and SQL Server object order within each group. `alphabetical` orders all selected tables by schema and name. |
| database_generation | No | Empty | Change this value after restoring a database from a backup that lost changes. An earlier checkpoint will be rejected when this value changes. |
| trust_server_certificate | No | false | Setting true skips certificate verification on the encrypted connection. |
| login_timeout_s | No | 15 | Maximum time to open a connection, 1 through 120 seconds. |
| query_timeout_s | No | 30 | SQL statement timeout, 1 through 120 seconds. |
| socket_timeout_ms | No | 45000 | Driver socket I/O timeout, 1,000 through 180,000 ms. |
| snapshot_timeout_ms | No | 180000 | Total budget for one snapshot, including downstream backpressure, 1,000 through 900,000 ms. |
| poll_interval_ms | No | 1000 | Delay after one completed synchronization, 50 through 60,000 ms. |
| page_size | No | 256 | Maximum rows in one native SQL query, 1 through 4,096. |
| max_row_bytes | No | 1048576 | Per-row retained data budget, 1,024 through 8,388,608 bytes. |
| max_page_bytes | No | 8388608 | Per-page retained data budget, 1,024 through 33,554,432 bytes, at least `max_row_bytes`. |

Each `table_groups` entry accepts `schema` (default `dbo`), `table_pattern` (SQL LIKE, default `%`), `exclude_pattern` (optional Java regular expression matched against the complete table name), and `initial_version` (default `-1`). Use `-1` to start at the version discovered when planning the job. A specified nonnegative version is exclusive and must be within the provider's retained range. Overlapping groups deduplicate a table when they specify the same version. Conflicting versions fail configuration. The connector selects up to 128 tracked tables for one job. Database table names and column names are quoted and the selector and versions are sent as bound parameters.

## Output and recovery

The source outputs the selected physical columns, then `SYS_CHANGE_VERSION` (BIGINT), `SYS_CHANGE_CREATION_VERSION` (nullable BIGINT), `SYS_CHANGE_OPERATION` (STRING), `SYS_CHANGE_COLUMNS` (nullable BYTES), and `SYS_CHANGE_CONTEXT` (nullable BYTES). Change Tracking-only mode outputs the primary key and these five fields. Operation `I` produces an INSERT, `U` produces UPDATE_AFTER, and `D` produces DELETE. The joined columns other than the primary key are null for a deletion. The SQL column mask and context remain binary. Use SQL Server's `CHANGE_TRACKING_IS_COLUMN_IN_MASK` to interpret a mask.

Configure source parallelism of one. The reader validates the retained minimum version of every table and captures the upper version in a single SNAPSHOT transaction before querying changes. It keeps one bounded decoded page at a time. The checkpoint advances after the reader emits all rows for that transaction and closes it. If a job stops within a snapshot, its next run reads from the prior completed watermark using a new transaction. Previously emitted records may repeat, and SQL Server can coalesce later changes to the same key. Change Tracking supplies net changes and the current value, so earlier versions and intermediate row history are unavailable.

A source fails when the checkpoint is older than the valid range, newer than the current database version, or belongs to a different discovered schema or tracking generation. Reinitialize synchronization from a known baseline after a data-losing database restore. Enable `database_generation` for a restore that could reuse a version range. Tracking does not report existing rows from before it was enabled. Run a separate database snapshot when those rows are required for initial loading.

This streaming job prints changes made after planning. Replace the connection settings and credentials with those for your test database. Use the Console sink only where printing row contents is appropriate.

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

[Microsoft SQL Server Change Tracking documentation](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/work-with-change-tracking-sql-server)

## Change Log

<ChangeLog />
