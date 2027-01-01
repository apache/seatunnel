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

import ChangeLog from '../changelog/connector-http-discord.md';

# Discord

The Discord source reads guild resources from the Discord v10 REST API in a bounded job.
Install `connector-http-discord` and set source parallelism to 1.

| Resource | Output |
| --- | --- |
| `guilds` | Guilds the bot can access |
| `channels` | Visible guild channels |
| `messages` | History from text and announcement channels and their supported thread routes |
| `members` | Guild members |
| `roles` | Guild roles |
| `threads` | Active guild threads |
| `scheduled_events` | Scheduled guild events |

The message source reads history from text and announcement channels, active threads, public
archived threads of text and announcement channels, and private archived threads of text channels.
The bot must have API access to each requested resource. The connector skips inaccessible or
deleted message and thread branches with a warning. Errors in guild, channel, member, role, and
event listings fail the job.

The `GUILD_MEMBERS` privileged intent is required for `members`. For message history, grant
`VIEW_CHANNEL` and `READ_MESSAGE_HISTORY` permissions. Private archived threads also require
`MANAGE_THREADS`. Discord can return empty content fields according to the bot's
`MESSAGE_CONTENT` access. The connector retains the API response as received. See the
[Discord API reference](https://docs.discord.com/developers/reference) and the
[privileged intents documentation](https://support-dev.discord.com/hc/en-us/articles/6207308062871-What-are-Privileged-Intents).

| Column | Type | Description |
| --- | --- | --- |
| `entity_id` | STRING | Native ID. For members this is `user.id` |
| `guild_id` | STRING | Parent guild ID, null for guild rows |
| `channel_id` | STRING | Immediate channel or thread ID for messages, or parent channel for threads. Null elsewhere |
| `data` | STRING | Compact JSON retaining the native record and numeric precision |

## Options

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `token` | string | yes | | Raw Discord bot token |
| `resource` | string | yes | | One resource from the table above |
| `guild_shards` | list(int) | no | [] | Up to 256 distinct nonnegative REST guild shard selectors for large bots. Omit for ordinary bots |
| `page_size` | int | no | per route | Requested rows for guilds, members, and messages, up to the respective limits of 200, 1000, and 100 |
| `max_pages` | int | no | 10000 | Total accepted pages across inventory and output, from 1 to 100000 |
| `connect_timeout_ms` | int | no | 10000 | Per-attempt TCP connection timeout |
| `read_timeout_ms` | int | no | 30000 | Per-attempt socket read timeout |
| `request_deadline_ms` | int | no | 120000 | Total page request budget, including attempts and retry delays |
| `max_attempts` | int | no | 4 | Total attempts per GET request, from 1 to 10 |
| `max_response_bytes` | int | no | 8388608 | Independent wire and decoded response limits |
| `tls_trust_certificate` | string | no | | Absolute worker path to a PEM or DER trust anchor |

The connector sends the bot credential to `https://discord.com` over HTTPS, verifies the hostname,
and rejects redirects. For large bot sharding, use the REST shard selectors documented for
[Get Current User Guilds](https://docs.discord.com/developers/resources/user#get-current-user-guilds).
Supply all applicable selectors to read all guilds. The source visits the configured selectors
in ascending order.

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
}
source {
  Discord {
    token = "${DISCORD_BOT_TOKEN}"
    resource = "messages"
  }
}
sink {
  Console {}
}
```

## Pagination and recovery

Guilds and members advance by increasing snowflake ID. Messages use the native descending ID
cursor within each channel or thread. Archive requests use the API's 100-row maximum and overlap
the previous page's oldest timestamp by one microsecond. The source checks that the overlap
reproduces known boundary threads and reads newly visible IDs at the same timestamp. A missing
boundary or a timestamp group too large to disambiguate causes an error.

Checkpoints record the shard, active ancestry and page positions. The reader verifies saved
pages before applying offsets. Keep the bot token, resource, shard selectors, page size and page
budget fixed during recovery. A fresh job can repeat previously exported rows. A thread can move
between active and archived listings while a job is running, and the API returns live pages.

## Changelog

<ChangeLog />
