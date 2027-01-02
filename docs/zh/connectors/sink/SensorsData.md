import ChangeLog from '../changelog/connector-sensorsdata.md';

# SensorsData

> SensorsData Sink 连接器

## 支持的引擎

> Spark<br/>
> Flink<br/>
> SeaTunnel Zeta<br/>

## 主要特性

- [ ] [精确一次](../../introduction/concepts/connector-v2-features.md)
- [ ] [变更数据捕获](../../introduction/concepts/connector-v2-features.md)

## 描述

SensorsData Sink 使用 SensorsData SDK 把 SeaTunnel 行数据发送为 SensorsData 记录。它支持用户事件、
用户明细记录和物品记录。调试时可以设置 `consumer = "console"`，把转换后的记录打印到控制台，而不是发送到
SensorsData 服务端。

## Sink 选项

| 参数名                      | 类型    | 是否必填 | 默认值 | 说明 |
|---------------------------|---------|----------|--------|------|
| server_url                | string  | 是       | -      | SensorsData 数据接收地址，例如 `https://host:8106/sa?project=default`。 |
| bulk_size                 | int     | 否       | 50     | SensorsData SDK 缓存达到多少条后触发发送。 |
| max_cache_row_size        | int     | 否       | 0      | 最大缓存条数，超过后立即发送；`0` 表示跟随 `bulk_size`。 |
| consumer                  | string  | 否       | batch  | 消费方式。`batch` 表示发送到 SensorsData，`console` 表示打印到控制台。 |
| entity_name               | string  | 是       | users  | 实体名称，支持 `users` 和 `items`。 |
| record_type               | string  | 是       | users  | 记录类型，常用值为 `events`、`details`、`items`。 |
| schema                    | string  | 条件必填 | users  | Schema 名称。用户记录（`entity_name = "users"`）需要配置。 |
| distinct_id_column        | string  | 条件必填 | -      | 作为 SensorsData distinct ID 的输入字段。用户记录需要配置。 |
| identity_fields           | array   | 条件必填 | -      | 身份字段映射。用户记录需要配置。 |
| property_fields           | array   | 条件必填 | -      | 属性字段映射和目标类型。用户记录需要配置。 |
| event_name                | string  | 条件必填 | -      | 事件名或 `${field_name}` 表达式。`record_type = "events"` 时必填。 |
| time_column               | string  | 条件必填 | -      | 事件时间字段。`record_type = "events"` 时必填；可用 `current_time()` 表示处理时间。 |
| detail_id_column          | string  | 条件必填 | -      | 明细 ID 字段。`record_type = "details"` 时必填。 |
| item_id_column            | string  | 条件必填 | -      | 物品 ID 字段。`record_type = "items"` 时必填。 |
| item_type_column          | string  | 条件必填 | -      | 物品类型字段。`record_type = "items"` 时必填。 |
| time_free                 | boolean | 否       | false  | 是否启用 SensorsData 历史数据模式。 |
| skip_error_record         | boolean | 否       | false  | 转换失败时是否跳过该条记录。 |
| instant_events            | array   | 否       | []     | 标记为即时事件的事件名列表。 |
| distinct_id_by_identities | boolean | 否       | false  | 当 `distinct_id_column` 为空时，是否从 `identity_fields` 中取 distinct ID。 |
| null_as_profile_unset     | boolean | 否       | false  | 是否把用户属性中的 null 转成 profile unset 操作。 |
| common-options            | config  | 否       | -      | Sink 通用选项，详见 [Sink 通用选项](../common-options/sink-common-options.md)。 |


## 参数解释

### 记录类型要求

- 用户事件：设置 `entity_name = "users"` 和 `record_type = "events"`，并配置 `event_name`、
  `time_column`、`distinct_id_column`、`identity_fields`、`property_fields`。
- 用户明细：设置 `entity_name = "users"` 和 `record_type = "details"`，并配置 `detail_id_column`、
  `distinct_id_column`、`identity_fields`、`property_fields`。
- 物品记录：设置 `entity_name = "items"` 和 `record_type = "items"`，并配置 `item_id_column`、
  `item_type_column`、`property_fields`。

### server_url [string]

SensorsData 数据 Sink 地址，格式为 `https://${host}:8106/sa?project=${project}`

### bulk_size [int]

SensorsData SDK 中触发刷新操作的阈值。当内存缓存队列达到此值时，缓存中的数据将被发送。默认值为 50。

### max_cache_row_size [int]

SensorsData SDK 的最大缓存刷新大小。如果超过此值，将立即触发刷新操作。默认值为 0，取决于 bulkSize。

### consumer [string]

当 consumer 设置为 "console" 时，数据将输出到控制台而不是发送到服务器。

### entity_name [string]

接收数据记录的 SensorsData 实体数据模型的实体名称。

### record_type [string]

SensorsData 实体数据模型的记录类型。

### schema [string]

SensorsData 实体数据模型的模式名称。

### distinct_id_column [string]

用户实体的 distinct id 列。

### identity_fields [array]

用户实体的身份字段。

### property_fields [array]

数据记录的属性字段。支持的类型：
- BOOLEAN
- DECIMAL
- INT
- BIGINT
- FLOAT
- DOUBLE
- NUMBER
- STRING
- DATE
- TIMESTAMP
- LIST
- LIST_COMMA
- LIST_SEMICOLON

### event_name [string]

目前支持两种格式：

1. 填入事件记录的名称。
2. 使用来自上游数据的字段值作为事件名称，格式为 `${your field name}`，其中事件名称是上游数据列的值。

例如，上游数据如下：

|   name   | prop1 |     prop2     |
|----------|-------|---------------|
| Purchase | 16    | data-example1 |
| Order    | 23    | data-example2 |

如果将 `${name}` 设置为事件名称，第一行的事件名称为 "Purchase"，第二行的事件名称为 "Order"。

### time_column [string]

事件记录的时间列。

### time_free [boolean]

启用历史数据模式。

### detail_id_column [string]

用户实体的详细 id 列。

### item_id_column [string]

项目实体的项目 id 列。

### item_type_column [string]

项目实体的项目类型列。

### skip_error_record [boolean]

是否忽略转换数据记录中的错误。

### instant_events [array]

给定事件名称列表，将事件标记为即时事件。

### distinct_id_by_identities [boolean]

启用后，此选项在 distinct_id_column 值为 null 时，自动使用 identity_fields 列中的值填充 distinct_id。这确保 SensorsData 接收到所需的非 null distinct_id 值。

### null_as_profile_unset [boolean]

启用后，配置文件属性中的 null 值将转换为配置文件取消设置操作，有效地从配置文件中删除现有值。

### 通用选项

Sink 插件通用参数，详见 [Sink 通用选项](../common-options/sink-common-options.md)。

## 示例

### 开箱即用作业示例

下面的作业配置完整、在本机即可直接运行：用 FakeSource 生成示例数据，并把 SensorsData 记录打印到本地日志（`consumer = "console"`），无需 SensorsData 服务端即可验证记录结构。如需真正发送到 SensorsData，将 `consumer` 改为 `"batch"` 并把 `server_url` 指向你的接收地址即可。

1. 在 `${SEATUNNEL_HOME}/config/plugin_config` 中加入连接器并安装：

```plugin_config
--seatunnel-connectors--
connector-fake
connector-sensorsdata
--end--
```

```bash
sh bin/install-plugin.sh
```

2. 将下面的作业保存为 `${SEATUNNEL_HOME}/config/fake-to-sensorsdata.conf`：

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
}

source {
  FakeSource {
    row.num = 5
    tinyint.min = 20
    tinyint.max = 60
    schema = {
      fields {
        c_id = "string"
        c_tinyint = "tinyint"
        c_bigint = "bigint"
      }
    }
  }
}

sink {
  SensorsData {
    consumer = "console"
    server_url = "https://your-sensorsdata-host:8106/sa?project=your_project"

    record_type = users
    schema = users
    distinct_id_column = c_id
    identity_fields = [
      { target = "$identity_login_id", source = c_id }
      { target = "$identity_mobile", source = c_bigint }
    ]
    property_fields = [
      { target = age, source = c_tinyint, type = INT }
      { target = mobile, source = c_bigint, type = BIGINT }
    ]
  }
}
```

3. 运行作业：

```bash
cd "${SEATUNNEL_HOME}"
./bin/seatunnel.sh --config ./config/fake-to-sensorsdata.conf -m local
```

日志会按行打印 SensorsData 用户记录。把 `consumer` 改为 `"batch"` 并配置真实的 `server_url`，即可将记录投递到 SensorsData。

### 基本事件跟踪

```hocon
sink {
  SensorsData {
    server_url = "http://10.1.136.63:8106/sa?project=default"
    time_free = true

    record_type = events
    schema = events
    event_name = "$AppStart"
    time_column = col_date
    distinct_id_column = col_id
    identity_fields = [
      { source = col_id, target = "$identity_login_id" }
      { source = col_id, target = "$identity_distinct_id" }
    ]
    property_fields = [
      { target = prop1, source = col1, type = INT }
      { target = prop2, source = col2, type = BIGINT }
      { target = prop3, source = col3, type = STRING }
      { target = prop4, source = col4, type = BOOLEAN }
    ]
    skip_error_record = true
  }
}
```

### 动态事件名称

```hocon
sink {
  SensorsData {
    server_url = "http://10.1.136.63:8106/sa?project=default"
    time_free = true

    record_type = events
    schema = events
    event_name = "${event_type}"  # 使用来自数据的动态事件名称
    time_column = event_timestamp
    distinct_id_column = user_id
    identity_fields = [
      { source = user_id, target = "$identity_login_id" }
      { source = user_id, target = "$identity_distinct_id" }
    ]
    property_fields = [
      { target = "price", source = amount, type = DECIMAL }
      { target = "category", source = product_category, type = STRING }
      { target = "device", source = device_type, type = STRING }
    ]
    instant_events = ["$AppStart", "$AppEnd"]  # 将特定事件标记为即时事件
  }
}
```

### 配置文件属性更新

```hocon
sink {
  SensorsData {
    server_url = "http://10.1.136.63:8106/sa?project=default"
    time_free = true

    entity_name = users
    record_type = users
    schema = users
    distinct_id_column = user_id
    identity_fields = [
      { source = email, target = "$identity_email" }
      { source = phone, target = "$identity_phone" }
    ]
    property_fields = [
      { target = "name", source = full_name, type = STRING }
      { target = "age", source = user_age, type = INT }
      { target = "gender", source = user_gender, type = STRING }
      { target = "location", source = user_location, type = STRING }
    ]
    null_as_profile_unset = true  # 当为 null 时删除属性
  }
}
```

### 项目跟踪

物品记录必须设置 `entity_name = items`。`entity_name` 的默认值是 `users`，在该默认值下
`record_type = items` 会在写入器启动时以 `UNSUPPORTED_RECORD_TYPE` 报错。物品记录只使用
`item_id_column`、`item_type_column`、`property_fields` 以及可选的 `time_column`；`schema`、
`event_name`、`distinct_id_column`、`identity_fields` 等仅用于用户记录的参数无需配置。

```hocon
sink {
  SensorsData {
    server_url = "http://10.1.136.63:8106/sa?project=default"
    time_free = true

    entity_name = items
    record_type = items
    item_id_column = product_id
    item_type_column = product_type
    time_column = view_time
    property_fields = [
      { target = "view_duration", source = duration, type = INT }
      { target = "referrer", source = referrer_url, type = STRING }
    ]
  }
}
```

### 用户明细（Detail 记录）

用户明细记录（`record_type = "details"`）会为 SensorsData 用户附加一条按记录维度的标识。
`detail_id_column` 提供明细键，`distinct_id_column` 和 `identity_fields` 用于标识所属用户。

```hocon
sink {
  SensorsData {
    consumer = console
    server_url = "http://10.129.27.43:8106/sa?project=sditest"
    time_free = true

    record_type = details
    schema = fund_manager
    distinct_id_column = c_id
    detail_id_column = c_id
    identity_fields = [
      { target = "$identity_distinct_id", source = c_id }
    ]
    property_fields = [
      { target = c_id, source = c_id, type = STRING }
      { target = fund_amount, source = c_int, type = INT }
      { target = "$is_valid", source = c_boolean, type = BOOLEAN }
    ]
  }
}
```

### 多身份与动态事件名称

下面的示例直接从数据行本身构造事件名称（`event_name = "${c_event}"`），并一次性映射多个身份
（`$identity_login_id`、`$identity_distinct_id`）。转换失败的记录会通过 `skip_error_record = true` 跳过。

```hocon
sink {
  SensorsData {
    consumer = console
    server_url = "http://10.1.136.63:8106/sa?project=default"
    time_free = true

    record_type = events
    schema = events
    event_name = "${c_event}"
    time_column = c_date
    distinct_id_column = c_bigint
    identity_fields = [
      { source = c_bigint, target = "$identity_login_id" }
      { source = c_bigint, target = "$identity_distinct_id" }
    ]
    property_fields = [
      { target = c_tinyint, source = c_tinyint, type = INT }
      { target = c_bigint,   source = c_bigint,   type = BIGINT }
      { target = c_int,      source = c_int,      type = INT }
      { target = c_boolean,  source = c_boolean,  type = BOOLEAN }
    ]
    skip_error_record = true
  }
}
```

### 控制台输出（用于测试）

这里 `entity_name` 保持默认值 `users`，因此和其他用户记录示例一样必须配置 `identity_fields`；
缺少该参数时作业会在参数校验阶段失败。

```hocon
sink {
  SensorsData {
    server_url = "http://10.1.136.63:8106/sa?project=default"
    consumer = "console"  # 输出到控制台而不是发送到服务器
    record_type = events
    schema = events
    event_name = "$TestEvent"
    time_column = timestamp
    distinct_id_column = test_id
    identity_fields = [
      { source = test_id, target = "$identity_distinct_id" }
    ]
    property_fields = [
      { target = "test", source = test_field, type = STRING }
    ]
  }
}
```

## 变更日志

<ChangeLog />
