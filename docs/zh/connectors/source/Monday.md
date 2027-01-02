import ChangeLog from '../changelog/connector-http-monday.md';

# Http-Monday

## 描述

以单分片批处理方式读取一个处于活跃状态的 monday.com 看板的事项。连接器向 `https://api.monday.com/v2`
发送 GraphQL 请求，使用 API 版本 `2026-10`，遵循[官方看板事项分页指南](https://developer.monday.com/api-reference/docs/querying-board-items)。
首次请求通过 `boards(ids: ...)` 和 `items_page` 校验看板 ID 并读取第一页。
后续请求将上一页的游标传给顶层查询 `next_items_page`，保持每页大小不变。
所有行都使用第一页校验过的看板 ID。即使当前页没有事项，只要返回有效游标就继续读取。
仅当返回的游标为 `null` 时正常结束。

连接器不会递归展开子事项，不支持增量同步。

## 主要特性

- [x] 批处理
- [ ] 流处理
- [ ] 精确一次
- [ ] 列投影
- [ ] 并行读取

请将源并行度设为 `parallelism = 1`，作业模式设为 `job.mode = BATCH`。

## 配置项

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| token | String | 是 | - | 有权读取该看板的 API 令牌，直接填写原值，无需 Bearer 前缀。 |
| board_id | String | 是 | - | 看板的正整数 ID。 |
| page_size | Integer | 否 | 100 | 每次请求最多读取的事项数，范围为 1 到 500。 |

## 输出

每个事项输出一行，五个字段均为字符串。

| 字段 | 含义 |
| --- | --- |
| board_id | 看板 ID |
| item_id | 事项 ID |
| name | 事项名称 |
| updated_at | API 返回的最后更新时间，可为空 |
| column_values | 包含列 ID、文本和原始值的 JSON 数组，保留空值。空数组输出为 `[]`。 |

## 失败与重启

空看板输出零行。读取器先校验并转换整页数据，再输出该页的第一行。看板不可访问、游标重复或
GraphQL 报错时，读取失败。HTTP 200 响应中的 GraphQL 限流错误也会导致读取失败，
即使响应包含部分数据或建议等待时间。

游标在首次查询 60 分钟后过期。一次扫描最多读取 10,000 页，空页也计入页数。
如果第 10,000 页仍有后续游标，任务在输出该页前失败。

遇到 HTTP 429、500、502、503 或 504，读取器对同一页按指数退避最多重试三次。
对于 HTTP 429，等待时间至少为响应正文中最大的有效 `retry_in_seconds` 值。
没有有效值时仅使用指数退避。建议等待时间超过 60 秒时读取失败。读取器忽略 `Retry-After` 响应头。

重启时从第一页重新读取。例如，下游已写入看板 42 的事项 1 和 2，第二页读取失败。
重启后，下游可能先再次收到事项 1 和 2，再收到事项 3。将下游的更新插入键设为
`(board_id, item_id)`，即可更新 `(42, 1)` 和 `(42, 2)`，并插入 `(42, 3)`。
翻页期间看板内容发生变化可能影响读取结果。

## 示例

```hocon
env {
  parallelism = 1
  job.mode = BATCH
}

source {
  Monday {
    token = "<monday.com API token>"
    board_id = "1234567890"
    page_size = 100
    plugin_output = "board_items"
  }
}

sink {
  Console {
    plugin_input = "board_items"
  }
}
```

<ChangeLog />
