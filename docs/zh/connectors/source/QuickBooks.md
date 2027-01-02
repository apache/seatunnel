import ChangeLog from '../changelog/connector-http-quickbooks.md';

# Http-QuickBooks

> QuickBooks 源连接器

## 描述

通过 [Accounting API](https://developer.intuit.com/app/developer/qbo/docs/api/accounting/all-entities/invoice) 读取一家 QuickBooks Online 公司的发票，每张发票输出一行。连接器只使用一个分片，请设置 `parallelism = 1` 和 `job.mode = "BATCH"`。

## 主要特性

- [x] 批处理
- [ ] 流处理
- [ ] 精确一次
- [ ] 列投影
- [ ] 并行度

## 参数

| 名称 | 类型 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| realm_id | String | 是 | - | 与授权对应的公司数字 ID。 |
| token | String | 是 | - | 具有 `com.intuit.quickbooks.accounting` 权限的 OAuth 2.0 访问令牌，省略 Bearer 前缀。 |
| base_url | String | 是 | - | 沙箱使用 `https://sandbox-quickbooks.api.intuit.com`，生产环境使用 `https://quickbooks.api.intuit.com`。 |
| allow_insecure_http | Boolean | 否 | false | 仅在隔离的本地模拟服务使用虚拟令牌时允许 HTTP。 |
| page_size | Integer | 否 | 100 | 每次查询的发票数，范围为 1 到 1000。 |
| retry | Integer | 否 | 3 | 收到 HTTP 429 或 5xx 后每页的最大重试次数，范围为 0 到 10。 |

Intuit 的访问令牌通常有效 60 分钟。启动前请在连接器外获取或续期令牌，确保剩余有效期覆盖整个扫描及重试。连接器不会自动刷新令牌。收到 HTTP 401 时，读取器立即停止，不重试该请求。请更新 `token` 后重新启动任务，扫描会从第一页开始。

引擎可能在读取器失败后重新执行整个作业。下方示例在 Zeta 中设置 `job.retry.times = 0`，让 401 在首次失败时终止作业。该设置也会禁止其他错误触发整作业重试，不影响连接器对 429 和 5xx 的页内重试。其他引擎请检查各自的重启策略。

请通过密钥管理服务注入令牌。不要将令牌、公司 ID 或发票内容写入公开配置、日志或故障报告。仅在本地模拟服务上使用虚拟凭据进行 HTTP 测试。

## 输出字段

| 列名 | 类型 | 发票字段 |
| --- | --- | --- |
| id | STRING | Id |
| doc_number | STRING | DocNumber |
| customer_id | STRING | CustomerRef.value |
| currency | STRING | CurrencyRef.value |
| txn_date | DATE | TxnDate |
| due_date | DATE | DueDate |
| total_amt | DECIMAL(38,6) | TotalAmt |
| balance | DECIMAL(38,6) | Balance |

只有 `id` 必填。可选字段缺失时输出 null。金额超出声明的精度或小数位数时任务失败，以免发生舍入。

## 分页与恢复

查询使用 `ORDERBY TxnDate ASC, Id ASC`，交易日期相同时按唯一发票 ID 排序。`STARTPOSITION` 从 1 开始，`MAXRESULTS` 由 `page_size` 决定。遇到空页或不足一页时停止。如果最后一页恰好满页，会再请求一次。HTTP 429 和 5xx 会在相同位置重试，默认依次等待 1、2、4 秒，单次等待最长 30 秒。

偏移量分页无法提供一致性快照。在模拟测试中，每页读取两行，读完 A、B 后删除 A，第三个位置就从 C 变成 D，导致漏读 C。在已读范围内插入一行则可能重复读取 B。

连接器不保存页偏移量。恢复时从第一页重新扫描，可能重放已经写出的数据。建议下游按配置中的公司 ID 和输出的发票 `id` 幂等写入。幂等写入不能补回漏读的发票或识别删除，必要时在数据稳定后重新全量核对。

## 示例

以下为源配置片段。请配置有访问控制的目标端，避免将发票输出到控制台。

```hocon
env {
  parallelism = 1
  job.mode = "BATCH"
  job.retry.times = 0
}
source {
  QuickBooks {
    base_url = "https://sandbox-quickbooks.api.intuit.com"
    realm_id = ${QUICKBOOKS_REALM_ID}
    token = ${QUICKBOOKS_ACCESS_TOKEN}
    page_size = 100
  }
}
```

## 变更日志

<ChangeLog />
