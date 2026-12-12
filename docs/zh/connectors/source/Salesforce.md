import ChangeLog from '../changelog/connector-salesforce.md';

# Salesforce

> Salesforce 源连接器

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 关键特性

- [x] [批处理](../../introduction/concepts/connector-v2-features.md)
- [x] [流处理](../../introduction/concepts/connector-v2-features.md)
- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [x] [列投影](../../introduction/concepts/connector-v2-features.md)
- [ ] [并行度](../../introduction/concepts/connector-v2-features.md)
- [x] [支持多表读取](../../introduction/concepts/connector-v2-features.md)

## 描述

使用 Salesforce Bulk API 2.0 从 Salesforce 对象读取数据。支持单对象模式以及通过
`tables_configs` 进行多对象批量读取。

身份验证使用 OAuth 2.0 用户名-密码模式。

## 支持的数据源信息

| 数据源     | 支持的版本        |
|------------|------------------|
| Salesforce | REST API v50.0+  |

## 源选项

| 名称               | 类型    | 必填  | 默认值  | 描述                                                                                          |
|--------------------|---------|-------|---------|-----------------------------------------------------------------------------------------------|
| client_id          | String  | 是    | -       | Salesforce Connected App 的客户端 ID (consumer key)。                                          |
| client_secret      | String  | 是    | -       | Salesforce Connected App 的客户端密钥 (consumer secret)。                                       |
| username           | String  | 是    | -       | Salesforce 用户名。                                                                            |
| password           | String  | 是    | -       | Salesforce 密码。                                                                              |
| security_token     | String  | 否    | ""      | 附加到密码后用于身份验证的安全令牌。如果组织 IP 受信任则可留空。                                |
| instance_url       | String  | 是    | -       | Salesforce 实例 URL，例如 `https://yourorg.salesforce.com`。                                   |
| api_version        | String  | 否    | v59.0   | Salesforce REST API 版本。                                                                    |
| object_name        | String  | 否\*  | -       | 单对象模式下要读取的 Salesforce 对象，例如 `Account`。与 `tables_configs` 互斥。                |
| tables_configs     | List    | 否\*  | -       | 多对象配置列表。每一项必须提供 `table_path`。与 `object_name` 互斥。                            |
| filter             | String  | 否    | -       | 附加到自动构造的 `SELECT FIELDS(ALL) FROM <object>` 查询上的 SOQL WHERE 条件。                 |
| request_timeout_ms | Integer | 否    | 60000   | HTTP 请求超时时间（毫秒）。                                                                    |
| poll_interval_ms   | Long    | 否    | 5000    | Bulk API 作业状态轮询间隔（毫秒）。                                                            |
| job_completion_timeout_ms | Long | 否  | 3600000 | 等待 Bulk API 作业达到终止状态的最长时间（毫秒）。默认 60 分钟。                                |

\* 批处理模式下，`object_name` 与 `tables_configs` 必须且只能提供其中一个。

在批处理模式下，连接器发起 `SELECT FIELDS(ALL) FROM <object> [WHERE <filter>]` 查询，以保证
发出的行与基于 `/describe` 构造的 schema 在位置上保持一致。自定义投影式查询暂不
属于此版本的支持范围。

### tables_configs 项选项

| 名称        | 类型   | 必填 | 描述                                                                |
|-------------|--------|------|---------------------------------------------------------------------|
| table_path  | String | 是   | 格式为 `database.ObjectName`，例如 `salesforce.Account`。            |
| filter      | String | 否   | 针对该对象的 SOQL WHERE 条件。                                       |

## 示例

### 单对象

```hocon
source {
  Salesforce {
    client_id     = "your_client_id"
    client_secret = "your_client_secret"
    username      = "user@company.com"
    password      = "yourpassword"
    instance_url  = "https://yourorg.salesforce.com"

    object_name = "Account"
    filter      = "AnnualRevenue > 1000000"
  }
}
```

### 多对象

```hocon
source {
  Salesforce {
    client_id     = "your_client_id"
    client_secret = "your_client_secret"
    username      = "user@company.com"
    password      = "yourpassword"
    instance_url  = "https://yourorg.salesforce.com"

    tables_configs = [
      {
        table_path = "salesforce.Account"
        filter     = "AnnualRevenue > 1000000"
      },
      {
        table_path = "salesforce.Contact"
        filter     = "IsDeleted = false"
      },
      {
        table_path = "salesforce.Opportunity"
      }
    ]
  }
}
```

## 实时变更捕获（CDC）

设置 `cdc = true`，通过 Salesforce Streaming API 的 CometD/Bayeux long polling
订阅一个 Change Data Capture 通道。默认仍使用 Bulk API 批处理，已有配置、schema
及输出保持不变。CDC 不执行初始快照，也不定时查询对象。

先在 Salesforce 中为目标对象启用 CDC，并为认证用户授予通道及对象访问权限。
认证复用 Connected App 和用户名/密码流程；生产环境使用 HTTPS。
API 版本默认 `v59.0`。

| 选项 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| cdc | Boolean | false | 启用 CDC 事件信封。 |
| cdc_channel | String | - | CDC 模式必填；指定一个 `/data/AccountChangeEvent`、`/data/ChangeEvents` 或自定义 `/data/…__chn` 通道，不支持通配符。 |
| cdc_replay_id | Long | -2 | 初始位置；`-2` 读取保留窗口内全部事件，非负 ID 从该事件之后读取。恢复时 checkpoint 状态优先。 |
| cdc_max_retries | Integer | 5 | 连续暂时性故障的重连重试次数，范围 0～100；永久性订阅失败直接报错。 |
| cdc_retry_interval_ms | Long | 1000 | 长轮询与重试的最小间隔，范围 1～60000 毫秒；服务端 advice 可延长至最多 60000 毫秒。 |
| request_timeout_ms | Integer | 60000 | 建连、响应及获取连接的超时；CDC 模式至少 1000 毫秒。 |

CDC 要求流作业且 Source 并行度为 1，不接受 `object_name`、`tables_configs`、
`filter` 或自定义 `schema`。批处理选项 `poll_interval_ms` 和
`job_completion_timeout_ms` 不控制 CDC。聚合/自定义通道可接收多对象事件，
但连接器始终输出一张事件表，CDC 不支持列投影。

### 事件格式

每个 Salesforce 事件输出一条 SeaTunnel **INSERT** 行，包括删除事件。
根据 `change_type` 判断对象操作。事件按通道接收顺序输出；一个事件可包含多个记录 ID。

| 字段 | SeaTunnel 类型 | 含义 |
|------|----------------|------|
| channel | STRING | 订阅通道。 |
| replay_id | BIGINT | Salesforce 返回的不透明回放 ID，连接器不对其加一。 |
| change_type | STRING | `CREATE`、`UPDATE`、`DELETE` 或 `UNDELETE`。 |
| entity_name | STRING | Salesforce 对象 API 名称。 |
| record_ids | STRING | 包含全部受影响记录 ID 的 JSON 数组。 |
| change_header | STRING | 完整 `ChangeEventHeader` JSON，保留事务、提交元数据及服务端提供的 `changedFields`。 |
| payload | STRING | 完整事件 payload JSON，包含 `ChangeEventHeader`。 |

JSON 保留字段是否存在及其类型，包括大整数和小数精度。
`{"Phone":null}` 表示显式清空 Phone；`{}` 表示未提供 Phone。
连接器不把缺失字段补成 null，也不回查当前对象值来重建完整行。
CometD 不提供 Pub/Sub 的 `nulledFields`、`diffFields`；大文本变更可表现为
`{"diff":"…"}` 对象，下游需解释差异，不能将其当作完整值。
参见 [Salesforce 事件字段](https://developer.salesforce.com/docs/platform/change-data-capture/guide/cdc-event-fields-body.html)
及[文本差异格式](https://developer.salesforce.com/docs/platform/change-data-capture/guide/cdc-data-diff-event-fields.html)。

### 检查点与恢复

Reader 在 checkpoint 锁内先输出事件，再推进回放位置。网络轮询和重试等待不持有
该锁，空通道或慢响应期间仍可生成 checkpoint。版本化状态保存通道、配置的实例 URL
和 replay ID；恢复时改变通道或实例 URL 会被拒绝。批处理 checkpoint 不能迁移到 CDC。

恢复从保存的 ID 之后订阅。网络断开时重新认证、握手，从最后已输出事件的 ID 之后
重新订阅。最后成功 checkpoint 之后输出的事件在作业恢复后可重复，因此提供
**至少一次（at-least-once）**语义，不提供 exactly-once，下游必须容忍重复。
连接器不重建变更前镜像、对象完整行或跨通道事务。

CDC 事件保留 72 小时。无效/过期游标明确失败，不会静默跳到最新位置。
不支持 `-1`（latest），因为尚未收到首个具体 ID 就重连时会漏事件。
首个事件输出前，`-2` 仍表示启动策略，并非持久时间点，恢复只能读取 Salesforce
当时仍保留的事件。GAP/overflow 或格式异常事件会使作业失败且不推进该事件位置，
需核对并补齐缺失变更后再启动。单次响应超过 16 MiB 也会明确失败，不会无界缓存或丢弃。
参见 [Salesforce 回放与保留规则](https://developer.salesforce.com/docs/platform/change-data-capture/guide/cdc-subscribe-delivery.html)。

### 流作业示例

```hocon
env {
  parallelism = 1
  job.mode = "STREAMING"
  checkpoint.interval = 10000
}
source {
  Salesforce {
    client_id = "your_client_id"
    client_secret = "your_client_secret"
    username = "user@company.com"
    password = "yourpassword"
    security_token = "your_security_token"
    instance_url = "https://yourorg.salesforce.com"
    cdc = true
    cdc_channel = "/data/AccountChangeEvent"
    cdc_replay_id = -2
  }
}
sink {
  Console {}
}
```

Console 仅用于查看事件；审计或搜索索引消费应选择合适的持久 Sink。
修改 `cdc_replay_id` 不会覆盖恢复状态；如需主动重新指定起点，应创建不加载旧状态的新作业。


## Changelog

<ChangeLog />
