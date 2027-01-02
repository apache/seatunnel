# 不向前兼容的更新

本文档记录了各版本之间不兼容的更新内容。在升级到相关版本前，请检查本文档。

## dev

### Tablestore 源的作业结束条件与故障恢复

`BATCH` 现在使用 `BaseData`，并等待 Tablestore 确认全量读取完成后再结束作业。恢复时会重新扫描未读完的表。
`STREAMING` 会从检查点保存的时间戳开始重放增量记录。两种模式都可能产生重复记录。
表的 Stream 日志保留时长至少要覆盖从重放时间戳到恢复时刻的间隔，并额外预留 5 分钟，否则恢复可能失败。

升级前请先完成批作业。如果旧版检查点遗漏了正在读取的分片，请重新启动全量读取并与目标端数据核对。
仅靠全量读取无法还原已更新或删除的行的历史变更。详见 [Tablestore 故障恢复](../../connectors/source/Tablestore.md#故障恢复)。

### 脏数据收集器配置与扩展 SPI

以下变化针对 #10502 引入的开发版脏数据 API。

- `log` 收集器会拒绝未知配置项、null 值、不支持的 `log_level` 或 `log_payload`，以及未配置正数 `threshold` 的 `fail_on_threshold = true`。请删除未知配置项和 null 覆盖值，`log_level` 使用 `ERROR`、`WARN`、`INFO` 或 `DEBUG`，`log_payload` 使用 `false`、`fields` 或 `full`。如需在收集到第一条记录时失败，设置 `threshold = 1`；仅配置收集器不会校验记录。
- `include_stack_trace` 默认值改为 `false`。需要异常诊断时请显式开启；当 `mask_fields` 非空时，自由文本诊断信息会被脱敏，异常仅输出类名，即使开启堆栈也不会输出异常消息。
- 致命阈值异常改为直接抛出 `DirtyRecordThresholdExceededException`，不再使用嵌套的 `RuntimeException`。Flink 将其包装为 `SuppressRestartsException`，避免重启循环；Spark 重试仍由 `spark.task.maxFailures` 控制。请同步调整自定义异常处理。
- 移除 `DirtyRecordCollector.init(Config, CatalogTable)` 和 `checkThreshold()`。请实现 `init(Config)`，在收集方法内执行自定义阈值检查，并使用收集方法接收的 `CatalogTable` 获取记录元数据。
- 移除接收环境配置、Sink 配置和表元数据的六参数 `DefaultSinkWriterContext` 构造方法。请在规划阶段解析收集器，再传入四参数构造方法 `(subtask, parallelism, eventListener, collector)`。策略对象必须可序列化，Worker 资源应延迟创建；规划端和 Worker 的每个实例分别拥有自己的资源，并通过 `close()` 释放。

### IoTDB 与 IoTDBv2：`zone_id` 应用于时间戳转换

- **行为变更**：显式配置的 Sink `zone_id` 现在既设置 IoTDB 客户端会话时区，也决定如何将 SeaTunnel `TIMESTAMP`（`LocalDateTime`）转换为纪元毫秒值。此前，即使客户端配置了其他时区，转换也始终使用 UTC。影响范围包括两个连接器的时间戳键，以及 IoTDBv2 表模型的 TIME 和 TIMESTAMP FIELD 列。两个 Source 现在都支持可选的 `zone_id`，按该时区将纪元毫秒值转换为 `TIMESTAMP`，并设置客户端会话时区。
- **影响**：已有 Sink 如果配置了非 UTC 的 `zone_id`，同一个 `LocalDateTime` 可能写为不同的纪元毫秒值。例如，配置 `zone_id = "Asia/Shanghai"` 时，`1970-01-01T08:00:00` 现在写为 `0`，此前为 `28800000`。未配置 `zone_id` 时，转换仍使用 UTC，客户端保留原有默认时区。Source 的 `BIGINT` 值、`BIGINT` 和数字 `STRING` 类型的时间戳键，以及 IoTDB 中已有的数据均保持不变。
- **夏令时安全处理**：Source 转换为 `TIMESTAMP` 时，如果得到的本地时间存在多个有效偏移量，会报错。Sink 转换时，如果本地时间存在多个有效偏移量（重叠）或没有有效偏移量（空缺），也会报错，不会静默选择偏移量或调整时间。此规则影响两个连接器以及 IoTDBv2 表模型的 TIME 和 TIMESTAMP FIELD 列。例如，`America/New_York` 会将 `2024-11-03T05:30:00Z` 和 `2024-11-03T06:30:00Z` 都映射为本地时间 `2024-11-03T01:30:00`，经过 `LocalDateTime` 后无法区分原始时间点。已有作业遇到这些值时，现在会明确失败，避免写入错误的时间点。
- **迁移指南**：对于无歧义本地时间，请在 Source 和 Sink 两端配置相同的 `zone_id`。需要在夏令时切换期间保留每一个时间点时，请在整个作业中将树模型时间键或表模型 TIME 键保持为 `BIGINT` 纪元毫秒值，或在两端都配置 `zone_id = "UTC"`。如需保留表模型 TIMESTAMP FIELD 列的时间点和目标类型，请在两端使用 UTC；数字时间戳键的支持不适用于这类 FIELD 列。如需保留原有 Sink 时间戳转换结果，请将 Sink 的 `zone_id` 设置为 `"UTC"`；这也会改变原先非 UTC 的客户端会话时区，需要检查会话和查询行为。改用预期的本地时区时，请移除此前为补偿 UTC 转换而添加的时间偏移，例如为 `Asia/Shanghai` 减去八小时。本次变更不会重写已有数据；如需修正此前发生偏移的数据，请另行处理。

### Paimon source：稳定的分片标识

Paimon source 改用已有生成 ID，而非底层 Paimon split 的字符串表示来分配 reader。
这修复了 Spark reader 在不同 JVM 中独立枚举同一固定快照时的分片漏分配和重复分配。
配置项和序列化分片字段不变，但 split ID 与哈希计算出的 reader 归属会改变。
同一作业内不要混用新旧 connector。升级前先完成有界作业；有状态作业应单独验证
checkpoint/savepoint 恢复及扩缩容，再执行升级。此修改仍要求独立枚举的分片计划顺序一致。

### HTTP Source 空响应与多行响应的分页

- 成功的空响应（包括无响应体的 HTTP 200 和 HTTP 204）现在也会更新分页状态，即使 `enable_multi_lines = false`。此前空响应体会跳过分页状态更新，可能导致请求循环持续运行。现在，空响应会结束总页数未知（`pageing.total_page_size = 0`）的 `PageNumber` 分页，也会因缺少下一页游标而结束 `Cursor` 分页。配置正数 `pageing.total_page_size` 时，`PageNumber` 仍会越过中间空页，读取至配置的最后一页。
- 当 `enable_multi_lines = true` 时，分页现在会在完整响应处理后推进一次。总页数未知的 `PageNumber` 分页会将 `pageing.batch_size` 与整份响应经过字段提取后实际输出的行数比较，满页继续，短页或空页结束。游标分页使用最后一个非空白行中的游标，当其缺失、为空或等于请求游标时结束。此前逐行更新进度可能导致分页提前终止。非多行的非空响应仍使用原有的 JSON 大小计算方式。
- 如果 API 会返回中间空页，请在 `PageNumber` 模式下将 `pageing.total_page_size` 配置为已知的正数总页数。对于总页数未知或游标分页的接口，请调整 API，使其在仍有数据时返回非空页，并在 `Cursor` 模式下提供可用的下一页游标。对于多行响应，请将 `pageing.batch_size` 设置为每个完整响应预期输出的行数，包括字段提取展开的行，并在使用 `Cursor` 模式时确保最后一个非空白行包含下一页游标。

### IoTDBv2 写入端启用默认批次大小

省略 `batch_size` 时，IoTDBv2 的树模型和表模型现在都会在每个写入器缓存满 1,024 条记录时写入数据。
如果作业需要沿用仅在 checkpoint 提交前和写入器关闭时刷新数据的行为，请显式设置 `batch_size = 0`。

### IoTDB 数据源拒绝无效的根级时间分区配置

使用根级配置读取单表时，如果 `lower_bound > upper_bound` 或 `num_partitions <= 0`，`IoTDB` 和 `IoTDBv2` 数据源现在会在划分分区时抛出 `IotdbConnectorException`。此前，上下界颠倒或分区数为负数时可能读不到任何数据，分区数为零时会抛出 `ArithmeticException`。

当 `lower_bound` 与 `upper_bound` 相等时，两个数据源现在都会生成一个分区，读取该时间戳的数据。此前，这种配置不会生成分区，也不会返回任何数据。

升级前，请将 `num_partitions` 设为正整数，并确保 `lower_bound <= upper_bound`。

### 补读旧版 IoTDB 时间分区漏掉的数据

升级后，`IoTDB` 和 `IoTDBv2` 数据源在划分新分区时会使用修正后的时间边界。从已有的 checkpoint 或 savepoint 恢复时，先前划分的分区会沿用已保存的查询及其原有边界。要补回旧分区漏读的数据，请新建读取任务，重新读取受影响的时间区间，并将结果与下游已写入的数据核对。

### 文件连接器：ORC ZSTD 输出需要兼容的读取器

- **影响组件**：`connector-file-base` 及使用其 ORC 读写实现的文件连接器。
- **变更说明**：`orc-core:nohive` 从 1.5.6 升级为 1.8.7，共享 ORC sink 配置规则接受 ZSTD，并将 ZSTD 映射为 ORC `CompressionKind.ZSTD`。现在可以读取 ZSTD 压缩的 ORC 文件，且 `compress_codec = "zstd"` 会实际生成 ZSTD 压缩文件，而不是映射为 NONE。此前，文件工厂会在配置校验阶段拒绝 ORC/ZSTD；绕过该规则的调用路径则可能静默生成未压缩文件。
- **兼容性影响**：新生成的 ZSTD 文件要求下游读取器支持 ORC ZSTD。保留 ORC 文件版本 0.12 并不能让旧读取器支持该压缩格式。已有文件不会被重写，默认压缩仍为 NONE。
- **迁移指南**：启用 ORC ZSTD 前先验证或升级下游读取器。分阶段升级期间，可显式保留双方均支持的 SNAPPY 或 ZLIB 等压缩格式。 (#13084)

### HBase sink：DELETE 行删除映射的数据

`DELETE` 行现在会删除本 sink 映射列簇中不晚于该变更时间戳的所有单元格版本。此前这些行会将旧值作为 Put 写入，未映射列簇仍不受影响。仅投影 rowkey 和版本列时，没有映射列簇，sink 会拒绝 DELETE 行。请在投影中包含目标列簇的至少一个数据列。
需要原先仅追加行为的作业应在 sink 前过滤 DELETE 行。`UPDATE_BEFORE` 行现在会被忽略，不再作为 Put 写入。修改 rowkey 时需要上游显式发送旧键 DELETE 和新键 INSERT。
使用 `version_column` 提供正确排序的时间戳：相同或更早时间戳的 Put 无法覆盖删除标记。
关闭 HBase 客户端定时刷新（默认行为）时，checkpoint 刷新会等待 region server 接受数据。依赖 checkpoint 刷新的作业应保持定时刷新关闭。`wal_write = false` 仍不能防止 region server 崩溃导致的数据丢失。
无需迁移配置或 checkpoint 格式。

### MongoDB 和 MongoDB CDC Source 拒绝将无效的 BSON `Double` 值转换为整数

以下两种转换此前会产生错误的整数值，现在都会导致批量和 CDC 作业在源端读取时失败。

| BSON `Double` 值 | 目标类型 | 原转换结果 |
| --- | --- | --- |
| `NaN` | `INT` 或 `BIGINT` | `0` |
| `2^63`（`9223372036854775808`） | `BIGINT` | `9223372036854775807` |

两个 Source 都会将有限小数向零截断。`BIGINT` 的有效范围为 `[-2^63, 2^63)`。

升级前，请检查映射为 `INT` 或 `BIGINT` 的字段。如果作业需要整数，请先在 MongoDB 中修正非有限值和超出目标类型范围的值。要保留原值，请在 Source 的 schema 中将字段映射为 `DOUBLE`，例如 `schema.fields.quantity = "double"`。如果 CDC 作业读取多个集合，请修改 `tables_configs` 中对应集合的 schema。

### MongoDB Sink：未配置的缓冲与重试选项使用文档中的默认值

- **行为变更：未设置 `buffer-flush.*` 或 `retry.*` 选项的非事务 MongoDB Sink 会按批写入，并重试失败的写入**
  - **影响范围**：`transaction = false`（默认值）且未设置 `buffer-flush.max-rows`、`buffer-flush.interval`、`retry.max`、`retry.interval` 中任意一个或多个选项的 MongoDB Sink。`transaction = true` 的 Sink 不受影响：它们会把数据保留到下一次 checkpoint，再由 committer 在一个事务中写入，既不使用缓冲选项，也不使用 `retry.*`。
  - **描述**：`MongodbSinkFactory` 此前只在显式设置时才把这些选项传给 writer，未设置的选项实际为 `0` 而不是声明的默认值，因此每一行都单独执行一次 `bulkWrite`，失败的批量写入也不会重试。现在会使用声明并写入文档的默认值：`buffer-flush.max-rows = 1000`、`buffer-flush.interval = 30000` 毫秒、`retry.max = 3`、`retry.interval = 1000` 毫秒。
  - **影响**：数据按批写入目标端，每批最多 1000 行，而不再逐行写入，写入远端服务器的吞吐量会大幅提升。每个 writer 的第一行仍会立即写入。30 秒间隔只在有新数据到达时检查，因此在没有后续数据时，它不能限制未写满的批次等待多久。未写满的批次会在下一次 checkpoint、writer 关闭时写入；如果在 `env` 中设置了 `sink.flush.interval`，引擎的定时 flush 也会写入（仅 Zeta 支持，默认关闭）。失败的批量写入会在作业失败前最多重试 3 次，依次等待 1、2、3 秒。重试会重新发送整个有序批次，因此在 `upsert-enable = false` 时，如果批次已部分写入，重试可能因主键重复而失败；这与此前显式设置 `retry.max` 时的行为相同。显式设置了这些选项的作业不受影响。
  - **迁移指南**：如需文档中描述的行为，无需修改配置。如需保持此前的行为，请显式设置 `buffer-flush.max-rows = 1` 和 `retry.max = 0`。把 `buffer-flush.max-rows` 调小到大于 1 的值只能减少缓冲的行数，在没有后续数据时，不能限制未写满的批次等待多久。如果流式作业需要缓冲的数据在一定时间内可见，请依赖 checkpoint，或在 `env` 中设置 `sink.flush.interval`（Zeta）。如需每一行立即写入，请设置 `buffer-flush.max-rows = 1`。(#13198)

### Flink schema evolution：checkpoint 协议与按表路由

启用 schema evolution 的 Flink CDC 任务改为使用按表 keyed state 保存 Sink schema 进度和等待行。
源端协议和算子拓扑也不同于此前的本地协调器实现及 broadcast/union state 实现。
这些旧实现生成的 checkpoint 和 savepoint 不支持直接用于升级恢复，当前没有状态迁移适配器。
`--allowNonRestoredState` 不是安全迁移方案：保留源端位点但丢弃 schema 进度或等待行，
可能导致数据丢失或使用错误表结构解释数据。

请保留旧任务构件以及升级前创建的、可恢复的 savepoint 用于回滚。升级到本版本时，仍支持从旧版
keyed 协议生成的 checkpoint（包括 v0 Split 封装与旧版 7 个 `SchemaOperator` 状态）恢复；但本版本
写入的新快照会清空那 7 个旧版状态并仅将按表协议状态写入 `schemaEvolutionProtocolState`，因此本版本
生成的 checkpoint 和 savepoint 只能由本版本或更新版本恢复，回滚到旧版二进制必须使用升级前创建的
savepoint。建议规划受控切换：向独立目标执行新的全量快照，校验表结构和数据后再切换消费者。复用已有目标时
必须显式对账并协调目标结构；不要简单丢弃状态后从最新源端位点继续。

增量读取并行度必须为一，且必须开启 Flink checkpointing（启用 schema evolution 的 Flink 流式作业若关闭
checkpointing，会在启动构图阶段直接报错）。Sink 仍支持表间并行，但每张源表只分配给一个 Flink Sink 子任务。
连接器要求及共享物理目标表的限制见 [Flink 路由与故障恢复](../configuration/schema-evolution.md#flink-路由与故障恢复)。

### Http Sink：`array_mode = true` 时每行作为 JSON 对象发送

- **行为变更：请求体数组的元素是 JSON 对象，而不再是字符串**
  - **描述**：`array_mode = true` 时，Http Sink 此前把每行的序列化结果作为字符串加入请求数组，请求体为 `["{\"id\":1}","{\"id\":2}"]`，而不是文档描述的 JSON 数组。现在发送的是 `[{"id":1},{"id":2}]`。自 2.3.11 起的各版本发送的都是字符串数组。`array_mode = false` 不受影响。
  - **影响**：此前因请求体格式报错的接口现在可以正常接收。专门适配旧格式、把每个元素再按 JSON 字符串解码的接收方，现在收到的是对象，需要修改。
  - **迁移指南**：无需修改配置。如果接收方会把数组的每个元素从字符串解码，请改为直接使用该元素。

### Cassandra：NULL 单元格保持为 NULL

- **影响范围**：使用 Cassandra Source 读取 NULL 单元格，或使用 Cassandra Sink 写入 NULL 值的作业。
- **行为变化**：Source 以前会把 NULL 的 `tinyint`、`smallint`、`int`、`bigint`、`float`、`double`、
  `boolean` 读取为 `0` 或 `false`，把 NULL 的 `list`、`set`、`map` 读取为空集合；NULL 的 `decimal`、
  `varint`、`uuid`、`timeuuid`、`inet`、`blob` 会导致作业失败。现在 Source 对以上类型都输出 NULL。Sink
  现在把 NULL 值写为 NULL，并覆盖目标行该列已有的值；以前大多数类型会导致作业失败，NULL 的 `inet` 会被写为
  `127.0.0.1`。主键列为 NULL 时，作业现在会失败并给出表名和列名；对于 `text`、`ascii`、`time` 或 `date` 主键，以前作业会成功但丢失数据行。为此，Sink 在启动时从驱动的 schema 元数据中读取目标表的主键，读取不到时作业失败。
- **迁移方式**：无需修改配置。依赖 NULL 单元格读取为 `0`、`false` 或空集合的 Transform、Sink 和查询需要
  改为处理 NULL；目标列声明为 `NOT NULL` 时，这些行现在会被拒绝。请在 Cassandra Sink 之前过滤掉主键为 NULL 的行。

### Cassandra Sink：无法写入的行会导致作业失败

- **影响范围**：使用 Cassandra Sink 的作业，`async_write` 取任意值。
- **行为变化**：`async_write = true`（默认值）时，被 Cassandra 拒绝或超时的写入以前只会记录日志，作业会在缺少该行的情况下
  正常结束。`async_write = false` 时，为下一批缓冲的行以前要等下一次 checkpoint 完成后才发送，因此此时的失败会让作业从该
  checkpoint 恢复并跳过这些行。现在 Sink 在每次 checkpoint、每写入 `batch_size` 行以及关闭时，都会写入缓冲的行并等待正在进行的
  写入完成；无法写入的行会使作业失败，错误码为 `CASSANDRA-07`，并给出表名和 Cassandra 返回的错误。
- **迁移方式**：无需修改配置。以前在丢失数据行的情况下仍成功结束的作业，现在会失败；请修正被 Cassandra 拒绝的行或表，例如超过其
  mutation 大小上限的值。恢复后的作业可能会再次写入上次 checkpoint 之后的行。

### RocketMQ Sink：无法发送的消息会导致作业失败

- **影响范围**：使用 RocketMQ Sink 且 `producer.send.sync = false`（默认值）的作业。
- **行为变化**：RocketMQ 未接受的消息以前只会记录日志，作业会在缺少该消息的情况下正常结束。现在 Sink 在每次 checkpoint
  以及关闭时，都会等待此前发送的消息得到响应；发送失败的消息会使作业失败，错误码为 `ROCKETMQ-05`。每个 writer 最多有 1000
  条消息同时等待响应，因此读取较快的 Source 不再触发发送超时。`FLUSH_DISK_TIMEOUT`、`FLUSH_SLAVE_TIMEOUT` 和
  `SLAVE_NOT_AVAILABLE` 响应（仅在 Broker 使用同步刷盘或同步复制时出现）也视为发送失败。
- **迁移方式**：无需修改配置。以前在丢失消息的情况下仍成功结束的作业，现在会失败；请根据 RocketMQ 返回的错误处理原因，例如消息超过
  `max.message.size`。恢复后的作业可能会再次发送上次 checkpoint 之后的消息。

### Doris Source：`case_sensitive = false` 现在会将单表 `database`/`table` 转为小写

- **行为变更：单表 Doris Source 配置 `case_sensitive = false` 时，`database` 与 `table` 名称按小写解析**
  - **描述**：`case_sensitive` 选项自 2.3.11 起就已存在于 Doris Source，但小写转换作用在一个随后被丢弃的中间对象上，该选项从未生效，配置中的原始大小写会原样进入 query-plan 请求。现在转换作用于 Source 实际使用的表配置。该选项只影响通过 `database` 和 `table` 配置的单表；`table_list` 条目与默认值（`true`）行为不变。
  - **影响**：配置 `case_sensitive = false` 且名称含大写的作业，现在会把 `TestDB.TestTable` 解析为 `testdb.testtable`。在名称匹配区分大小写的集群上，这会选中另一个对象，或导致查找失败。早期版本保存的 checkpoint 中也可能持有原始大小写名称的 split：恢复到如今按小写名称索引表的 Source 时，Reader 会报 `the table 'TestDB.TestTable' cannot be found in table_list of job configuration` 而失败，而不是读取该 split。
  - **迁移指南**：要保持历史拼写，请设置 `case_sensitive = true` 或删除该选项（默认值为 `true`）。要继续使用 `case_sensitive = false`，请在升级后从新的 checkpoint 启动作业，而不要恢复旧的 checkpoint；已保存的 split 不会被改写，因此旧的混大小写 checkpoint 无法服务于标识符已变为小写的作业。

### Lance Sink：BIGINT 列创建为 int64

- **行为变更：Lance Sink 创建的数据集中，`BIGINT` 列为 Arrow `int64`**
  - **描述**：Lance Sink 创建数据集时，会把 `BIGINT` 列声明为 Arrow `int32`，并用 `Number.intValue()` 写入每个值，因此超出有符号 32 位范围的值会被静默回绕。例如 `3000000000` 被存为 `-1294967296`，毫秒时间戳 `1739586083123` 被存为 `124328243`。现在 Sink 以及 Catalog 的 `createTable` 都把 `BIGINT` 声明为 `int64`，值按原样存储。
  - **影响**：本版本创建的数据集中该列为 `int64`，而早期版本创建的是 `int32`。已经存在的数据集保留原有的列类型，因为 Sink 会按已有的 schema 写入，所以其中的 `int32` 列仍会回绕较大的值。
  - **迁移指南**：无需修改配置。如果下游按 `int32` 读取这些列，请改为读取 `int64`。若要在早期版本创建的数据集中存储较大的值，请重新创建数据集，并从数据源重新写入数据。

### JDBC Sink：`field_ide` 在任何语言环境下按相同规则转换大小写

- **行为变更：`field_ide` 不再跟随工作节点的默认语言环境**
  - **描述**：JDBC Sink 此前使用 JVM 默认语言环境解析 `field_ide` 并转换标识符大小写。在土耳其语或阿塞拜疆语默认语言环境下，`i` 和 `I` 会转换为带点的 `İ` 和不带点的 `ı`：`UPPERCASE` 会把 `user_id` 转为 `USER_İD`，`LOWERCASE` 会把 `USER_ID` 转为 `user_ıd`，而未设置 `field_ide` 或设置为 `ORIGINAL` 的 Sink 会在创建 writer 时失败，报错 `No enum constant ...FieldIdeEnum.ORİGİNAL`。现在这两处转换都使用 `Locale.ROOT`。
  - **影响**：仅影响默认语言环境为土耳其语或阿塞拜疆语的工作节点。在这些节点上，`UPPERCASE` 和 `LOWERCASE` 现在分别生成 `USER_ID` 和 `user_id`，而此前生成 `USER_İD` 和 `user_ıd`；未设置 `field_ide` 或设置为 `ORIGINAL` 的 Sink 现在可以正常启动。其他默认语言环境的工作节点不受影响。
  - **迁移指南**：无需修改配置。在这类节点上，如果 Sink 因 `field_ide` 创建或写入了名称中含有 `İ` 或 `ı` 的表或列，请在升级前将其重命名为 ASCII 拼写，否则 Sink 会访问不同的名称。

### Databend：BINARY 和 VARBINARY 列按字节读取和写入

- **行为变更：Databend 的 `BINARY` 或 `VARBINARY` 列在作业中的类型为 `BYTES`，Sink 按字节写入 `BYTES` 值**
  - **描述**：`DatabendCatalog` 此前把 `BINARY` 和 `VARBINARY` 列映射为 `TINYINT`，而 Source 传递的是 databend-jdbc 0.3.7 为这些列返回的十六进制文本，例如 `00FF10`。现在该列为 `BYTES`，Source 会把该文本解码为字节。Sink 此前用 `setObject` 绑定 `BYTES` 值，驱动会按原始字节发送，`BINARY` 列再把它当作十六进制解析：除非这些字节恰好是偶数个十六进制字符，否则写入会以 `Illegal hex string` 失败；而在那种情况下会被存为其他字节（文本 `CAFE` 的四个字节变成两个字节 `CA FE`）。现在 Sink 写入该值的十六进制文本。
  - **影响**：读取 Databend `BINARY` 或 `VARBINARY` 列的作业现在输出 `byte[]` 值，而不是 `TINYINT` 字段中的十六进制字符串。SeaTunnel 通过 `schema_save_mode` 从这类数据源创建的 Sink 表会得到字节类型的列（在 Databend 中为 `VARBINARY`），而不是 `TINYINT` 列。Sink 会把空字节数组写为 `NULL`，因为驱动的批量写入会把空值加载为 `NULL`。CDC 模式不受影响。当服务端设置 `binary_output_format` 不是 `hex` 时，读取这类列的作业现在会在读取任何数据行之前报错停止。在非 CDC 模式下，如果 Sink 的 `url` 中 `binary_format` 不是 `hex`，写入 `BYTES` 值的作业现在会在启动时停止。
  - **迁移指南**：服务端设置 `binary_output_format` 为默认值 `hex` 时无需修改配置。如果作业因该设置为其他值而停止，请在 `url` 中加入 `session_settings=binary_output_format=hex`。如果 Sink 作业因 `binary_format` 而停止，请从 `url` 中移除它或将其设置为 `hex`。如果下游步骤需要十六进制文本，请显式转换这些字节。早期运行中已创建为 `TINYINT` 列的 Sink 表会保留原有类型。早期版本从恰好是十六进制字符的字节写入的数据行存储的是其他字节，请从数据源重新写入。

### Databend Source：DECIMAL 列按 DECIMAL 读取，而不再是 STRING

- **行为变更：Databend 的 `DECIMAL(p, s)` 列在作业中的类型为 `DECIMAL(p, s)`**
  - **描述**：Databend Source 的所有列类型都来自 `DatabendCatalog`。Catalog 此前用驱动上报的类型名（例如 `decimal(10, 2)`）与不带参数的 `DECIMAL` 比较，因此所有 decimal 列都回退为 `STRING`，其值按文本读取。现在该列会按其自身的 precision 和 scale 映射为 `DECIMAL`。在默认语言环境为土耳其语或阿塞拜疆语的工作节点上，`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`TIMESTAMP` 和 `BINARY` 列此前也会回退为 `STRING`，现在同样得到对应的映射类型。
  - **影响**：读取 Databend `DECIMAL` 列的作业现在输出 decimal 值。SeaTunnel 通过 `schema_save_mode` 创建的 Sink 表会得到 decimal 列而不是字符串列，原本期望字符串的 Transform 或 Sink 现在会收到 decimal。
  - **迁移指南**：无需修改配置。如果下游步骤需要文本，请显式转换该列，例如在 SQL Transform 中使用 `CAST(price AS STRING)`。早期运行中已创建为字符串列的 Sink 表会保留原有类型。

### Databend Sink：应用主键最新的 CDC 事件

- **影响范围**：CDC 模式（设置了 `conflict_key`）下的 Databend Sink。
- **行为变化**：以前如果 INSERT 事件的主键已存在于目标表，该事件会被忽略，目标行保留旧值。现在它会像更新事件一样覆盖该行。
  这也包括 `enable_delete = false` 丢弃 DELETE 后的重新插入，以及在已有表上重新运行快照。当同一 writer 中同一主键的多个事件进入
  同一次合并时，现在最新事件生效；以前同一毫秒内的事件可能使该行保留旧值，或删除已重新插入的行。合并按 `add_time` 对事件排序，
  writer 从自己的时钟按 JVM 的本地时区取得该值。夏令时结束时，本地时间会重复一个小时，因此在这一小时内，同一主键的事件仍可能
  在同一次合并中输给更早的事件。这个限制并非新引入；使用没有夏令时的 JVM 时区（例如 UTC）时不存在该问题。来自不同 writer 的
  同一主键事件只按各自 worker 的时钟排序。
- **迁移方式**：无需修改配置。依赖 INSERT 不改变已有行的作业，需要在 Sink 之前过滤这些事件。

### JDBC Source：可空的键列不再被选为分片键

- **行为变化：自动选择分片键时跳过可空列**
  - **描述**：未配置 `partition_column` 时，JDBC Source 依次从主键和唯一索引中选择分片键。范围和哈希分片条件都不会匹配 NULL（CockroachDB 的哈希分片除外），而唯一索引可以包含 NULL 值，因此当选中可空的键列并按其分片时，该列为 NULL 的行不会被任何分片读取，作业也不会报错。现在自动选择会跳过可空的主键列和唯一键列，与 CDC Source 的做法一致，并为每个被跳过的列输出一条 WARN 日志。
  - **影响**：之前按可空主键列或唯一键列分片的表，现在会按下一个 NOT NULL 的键列分片；如果没有这样的列，则作为一个分片读取。这样表中的所有行都会被读取，回退为单个分片时并行度会降低。按 NOT NULL 主键或唯一键列分片的表、未配置 `partition_column` 的 `query` 数据源，以及配置了 `partition_column` 的作业不受影响。从 checkpoint 恢复的作业会保留已生成的分片，此变化只作用于恢复后才分片的表。
  - **迁移指南**：无需修改配置。如需重新并行读取这类表，请将该键列声明为 `NOT NULL`，或将 `partition_column` 设置为不含 NULL 值的列。如果下游表由受影响的作业写入，请重新加载以补齐被跳过的行。

### JDBC Source：String 哈希分片数默认限制为插件显式并行度

- **行为变化：String 分片键的哈希分片计划默认按源插件显式设置的 `parallelism` 限制分片数**
  - **影响范围**：`seatunnel-connectors-v2/connector-jdbc` 的 Source，适用于动态分片计划使用哈希分片的 String 分片键。
  - **描述**：动态分片此前只根据预估行数和 `split.size` 计算哈希分片数，因此带 String 分片键的大表可能生成几十个分片。哈希分片条件会对分片列套用哈希函数，任何索引都无法命中，因此每个分片都会全表扫描，总扫描开销随分片数线性增长。新增的 `split.hash-shard-parallelism-cap` 选项默认值为 `true`，会把分片数限制为源插件显式设置的 `parallelism`；各分片仍使用同一模数的 `0..N-1` 余数，因此依然是同一批行的一个划分，每个 Reader 也仍然都有分片可读。
  - **影响**：在 JDBC Source 上设置了 `parallelism` 且按哈希方式对 String 列分片的作业，现在最多生成 `parallelism` 个分片，而不再沿用此前的分片数，因此每个分片读取的行数更多，全表扫描次数被限制在 Reader 数量级。选项、行数据和 checkpoint 中的分片结构均不变。未在源插件上设置 `parallelism` 的作业保持此前的分片数，因为此时实际 Reader 数可能来自 `env` 块，连接器无法感知。
  - **迁移指南**：无需修改配置。如需保持此前的分片数，请设置 `split.hash-shard-parallelism-cap = false`；或为数值列建立索引并将其配置为 `partition_column`，让分片命中索引而不是使用哈希分片。从 checkpoint 恢复的作业会保留已经生成的分片，该上限只作用于恢复之后才分片的表。

### JDBC Sink：未提交数据丢失后拒绝提交

- **影响范围**：开启 checkpoint 且使用手动提交连接的非 XA JDBC Sink（`auto_commit = false`，
  或始终使用手动提交的 Oracle）。
- **行为变化**：如果连接替换或事务回滚丢弃了已 flush 但尚未提交的数据，Sink 会拒绝提交，使作业能够从上一个
  成功的 checkpoint 恢复。存在先前已 flush 的待提交数据时，失败的 flush 不再原地重试。多表行级错误处理中，
  如果回滚同时丢弃了其他表的数据，该共享事务也不允许继续提交。提交异常会禁止失败 writer 再次提交；如果存在已 flush
  的待提交数据，同事务的所有 writer 也会拒绝提交。提交异常即使包含 `22` 或 `23` 类 SQLState 也按系统错误处理，
  因为仅重试提交无法重放已回滚的事务。此前这些路径可能在记录缺失时仍完成 checkpoint。
- **升级说明**：无需迁移配置或 checkpoint 格式。受影响的作业可能由批次原地重试或忽略行级错误继续运行，
  转为失败恢复。自动提交连接、未开启 checkpoint 的作业和 XA Writer 保持原有行为。

### JDBC Sink：行级错误只上报 batch 中出错的行

- **影响范围**：配置了 `sink_error_handler`（或全局 `error_handler`）、使用手动提交连接（`auto_commit = false`，
  或始终使用手动提交的 Oracle）的非 XA JDBC Sink，且 JDBC 驱动支持 savepoint 或未开启 checkpoint。
- **行为变化**：当一个 batch 因行级错误（`22` 或 `23` 类 SQLState）失败时，Sink 会回滚该 batch，并逐条重新写入
  其中的记录。只有单独写入时仍然失败的记录会交给错误处理器，batch 中的其它记录会写入目标表。此前失败 batch 中的
  所有记录都会交给错误处理器，且都不会被写入。开启 checkpoint 时，在已 flush 两个或更多 batch 之后，回滚到最新
  savepoint 现在能够成功；此前可能因 "no such savepoint" 失败（例如 SQLite 和 PostgreSQL），行级错误会导致作业失败。
  在多表 Sink 中，共用一个连接的多张表现在也共用这个 savepoint，因此在另一张表移动 savepoint 或提交事务之后，
  行级错误仍能被正常处理，并且回滚不会再丢弃另一张表已 flush 的 batch。
- **升级说明**：无需修改配置。错误表和日志现在只包含出错的记录，因此此前从错误表中补写失败 batch 合法记录的流程
  不再需要。自动提交连接、开启 checkpoint 但驱动不支持 savepoint 的情况、只有一条记录的 batch，以及未配置错误处理器的
  作业保持原有行为。

### GraphQL 连接器：响应中带有 GraphQL errors 时作业会失败

- **行为变更：服务端报告错误时，GraphQL Sink 和 GraphQL Source 的 HTTP 查询模式会失败**
  - **描述**：GraphQL 服务通常用 HTTP 200 加 `errors` 数组来表示查询或 mutation 被拒绝。Sink 此前只检查状态码，状态码不是 200 时也只记录日志，因此被拒绝的 mutation 会被丢弃，作业照常结束。Source 会把这样的响应当作数据读取，因此被拒绝的查询不会产生任何行。现在两者都会失败，并在错误信息中带上服务端返回的错误；状态码不是 200 时 Sink 也会失败。日期和时间字段现在以 ISO 8601 字符串发送；此前在 Java 11 上会被发送为嵌套的 JSON 对象，在 Java 17 上写入会失败。未配置 `variables` 时，现在发送空对象，而不是服务端会拒绝的字符串 `"{}"`；此前未配置 `variables` 的 Sink 每一行都会失败。
  - **影响**：请求被服务端拒绝的作业现在会失败，而不是在缺少数据的情况下正常结束。这也包括同时带有 `data` 和非空 `errors` 数组的 Source 响应：此前会被读取为数据行，出错的字段为 `null`；现在作业会失败，且没有选项可以恢复以前的行为。在流式 HTTP 查询模式下，只要有一次轮询的响应带有错误，任务现在就会失败；此前这次轮询不产生数据，轮询继续进行。订阅模式不受影响。
  - **迁移指南**：无需修改配置。如果作业开始失败，请根据错误信息查看服务端拒绝的内容，并修正查询、mutation、变量类型或服务端的权限。例如，对于 PostgreSQL 的 `double precision` 列，Hasura 期望的类型是 `float8` 而不是 `Float`。

### GraphQL Sink 保留 mutation 变量中的显式空值

此前，Sink 会省略值为 `null` 的变量和嵌套输入字段。现在，Sink 会将这些值作为 JSON `null` 发送。设置 `valueCover = true` 时，已配置的变量值仍优先于输入行中的同名字段。

例如，mutation 声明了 `$name: String = "guest"`，输入行中 `name = null` 时，服务端此前会使用默认值 `"guest"`，现在解析器会收到 `null`。如果变量声明为非空类型，如 `$name: String! = "guest"`，服务端会拒绝显式传入的 `null`，导致作业失败。

要使用服务端默认值，请保留 mutation 中的变量声明，同时从 Sink 输入列和 `variables` 配置中移除 `name`。例如，输入包含 `id` 和 `name` 时，在 Sink 前添加 `Filter { exclude_fields = ["name"] }`，即可让每行都使用默认值。

### Lance Sink：TIMESTAMP 值保留微秒

- **行为变更：Lance Sink 写入的 `TIMESTAMP` 保留毫秒以下的数字**
  - **描述**：Lance Sink 按文档以微秒精度声明 `TIMESTAMP` 列，但 `BaseTypeWriter.convertToEpochMicro` 会先把 `LocalDateTime` 和 `java.sql.Timestamp` 值转换为毫秒，因此写入的每个值最后三位微秒都是 `000`。现在直接由时间点（Instant）转换。
  - **影响**：对同一输入，新写入的值可能与早期版本写入的值在最后三位微秒上不同。数据集中已有的行不会被重写，因此同一个数据集中可能同时存在两种值。毫秒精度的列，以及没有毫秒以下数字的值，不受影响。
  - **迁移指南**：无需修改配置。如果下游需要把新写入的行与早期版本写入的行进行比较或去重，请按毫秒精度比较，或从数据源重新写入旧数据。

### JDBC MySQL：DATETIME 写入保留本地日期和时间字段

MySQL JDBC Sink 现在直接绑定 SeaTunnel `TIMESTAMP`（`LocalDateTime`），不再通过 `java.sql.Timestamp` 转换。当 Worker JVM 与 JDBC 连接的时区不同时，受影响的版本可能导致 `DATETIME` 值偏移，或拒绝合法的边界值。现在写入会保留本地字段及目标列支持的小数秒精度。`DATETIME` 的源端映射和 `TIMESTAMP_TZ` 的处理保持不变。

请移除为补偿此缺陷而设置的手动偏移。已经存储的数据不会自动修改；修正或重新加载之前，请先与原始数据核对。无需新增配置。

### Doris 与 StarRocks Source：MAP 或 ROW 列为空值时不再读成空 Map 或导致作业失败

- **行为变更：Arrow 流中为空的复杂类型单元格现在读为 `null`**
  - **描述**：Doris 和 StarRocks Source 使用的 `ArrowToSeatunnelRowReader` 会把 MAP 列交给 `MapConverter`、ROW 列交给 `StructConverter`。这两个转换器在处理元素类型的分支中没有检查 Arrow 的有效性位，因此为空的 MAP 单元格被返回为空 Map，为空的 ROW 单元格则以 `NullPointerException: Cannot invoke "java.util.Map.entrySet()" because "valueMap" is null` 结束整个读取。现在两者都返回 `null`，与自 Arrow Reader 引入起就有此判断的 `ListConverter`、`LargeListConverter` 和 `FixedSizeListConverter` 保持一致。
  - **影响**：可空的 MAP 列在该行没有 Map 时现在返回 `null`，此前返回空 Map。确实存放空 Map 的行仍然返回空 Map，因此“不存在”和“为空”不再是同一个值。可空的 ROW 列现在可以正常读取，而不会使整个分片失败。
  - **迁移指南**：此前把空 Map 当作“无值”处理的下游无需改动。如果下游假定每行都有非空的 Map，则需要处理该列为 `null` 的情况。

### Zeta SQL：FORMATDATETIME 固定使用英文语言环境

- **行为变更：`FORMATDATETIME` 的输出不再跟随工作节点的默认语言环境**
  - **描述**：`FORMATDATETIME` 之前使用 `DateTimeFormatter.ofPattern(format)` 创建格式化器，该方法会捕获 JVM 的默认语言环境。因此，任何输出文本而非数字的格式字符（`MMM`、`MMMM`、`LLLL`、`EEE`、`EEEE`、`ccc`、`a`、`G`、`QQQ`、`QQQQ`）都会被翻译成运行该转换的工作节点的语言，同一个作业在一个节点上写出 `23 Oct 2026`，在另一个节点上却写出 `23 Eki 2026`。`DAYNAME` 和 `MONTHNAME` 不受影响，因为它们固定使用英文，于是两者在同一行上产生了不一致。现在它与 `FROM_UNIXTIME` 使用同一个 `Locale.ENGLISH` 格式化器，`FROM_UNIXTIME` 的变化见下方“FROM_UNIXTIME 与 UNIX_TIMESTAMP 文本 pattern 使用英语 locale”条目。
  - **对文本的影响**：如果工作节点的默认语言环境为英文，文本输出不变。如果为非英文，这些名称将从本地语言改为英文，并且在不同节点和环境之间保持一致。
  - **对本地化周字段的影响**：格式化器的语言环境还会通过 `WeekFields.of(locale)` 决定周规则，因此基于周的年份 `Y`、一年中的第几周 `w`、一月中的第几周 `W`，以及数字形式的星期 `e` 和 `c`，现在在所有节点上都遵循英文规则：一周从星期日开始，且第一周只需包含 1 天。这些格式输出的是数字，所以“结果是数字”本身并不能证明该格式不受影响。英语的地区变体同样不能等同于 `Locale.ENGLISH`，因为 `en-GB` 的一周从星期一开始且要求 4 天。`FROM_UNIXTIME` 使用同一个格式化器，同样遵循这些周规则。以 `2021-01-01`（星期五）实测：

    | 格式 | 原 `en-US` | 原 `en-GB` | 原 `de-DE` | 原 `tr-TR` | 原 `ja-JP` | 现在（所有节点） |
    | --- | --- | --- | --- | --- | --- | --- |
    | `YYYY` | `2021` | `2020` | `2020` | `2021` | `2021` | `2021` |
    | `ww` | `01` | `53` | `53` | `01` | `01` | `01` |
    | `W` | `1` | `0` | `0` | `1` | `1` | `1` |
    | `e` | `6` | `5` | `5` | `5` | `6` | `6` |

  - **不受影响的部分**：仅由非本地化字段构成的格式在所有节点上输出不变，包括 `y`、`M`、`d`、`H`、`m`、`s`、`S` 以及一年中的第几天 `D`，因此 `yyyy-MM-dd HH:mm:ss` 这类常见格式不变。`ZetaDateTimeFormat` 中的每个格式都只由这类字段构成，同样不变。
  - **迁移指南**：无需修改任何配置。如果下游消费者依赖非英文节点输出的本地化月份或星期文本，请在下游自行翻译，因为该文本原本在不同节点之间就是不可复现的。如果作业使用 `Y`、`w`、`W`、`e` 或 `c` 作为数据的键，并且需要保留此前从“以星期一为一周起始”的节点上得到的 ISO 周编号，请在该 transform 之前计算好周值并作为独立列传入，因为 `FORMATDATETIME` 和 `FROM_UNIXTIME` 不再从节点获取周规则。

### ORC sink：无法放入目标列的 decimal 现在会失败，而不再被写成 NULL

- **行为变更：超出范围的 `DECIMAL` 会导致写入失败，而不再静默变成 `NULL`**
  - **受影响组件**：`seatunnel-connectors-v2`，`connector-file-base`，`OrcWriteStrategy`
  - **说明**：ORC sink 此前通过 `decimalColumnVector.set(row, HiveDecimal.create(value))` 转换
    `BigDecimal`。这两步都是返回 `null` 而不是报错：当精度超过 ORC 的最大精度 38 时，
    `HiveDecimal.create` 返回 `null`；而 `DecimalColumnVector.set` 内部会调用
    `enforcePrecisionScale`，当值无法放入列实际声明的 precision/scale 时同样返回 `null`。
    两者的结果都没有被检查，因此该行会被写入，而值被替换为 `NULL`，既没有异常，也没有告警或日志。
    现在该转换会失败，并在消息中给出该值与目标列。
  - **影响**：此前静默丢弃数据的作业，现在会在出问题的那一行失败。可达的场景是值只是比其声明的列更宽，
    这会出现在 JDBC 精度偏窄或由系统推断、按采样推断模式、无模式来源，或 SQL transform 对 decimal
    做乘法等情况下。范围内的值不受影响，写入结果与此前完全一致。
  - **与 Parquet sink 保持一致**：同一模块中的 Parquet sink 本来就会对同样的溢出明确报错
    （`AvroTypeException: Cannot encode decimal with precision 39 as max precision 38`）。
    两个 sink 不再对“丢数据是否可接受”给出相互矛盾的行为。
  - **未改变的部分**：声明的 precision 超过 38 在构建模式时本来就会被拒绝，因此本条目针对的是“值”，
    而不是“声明”。不涉及任何配置项、模式或文件格式的变化。
  - **仍然舍入而不是失败**：`enforcePrecisionScale` 会对超出声明 scale 的小数位做舍入，而不是拒绝，
    因此写入 `decimal(10,2)` 列的 `1.239` 仍会存成 `1.24`（HALF_UP），与本次变更之前一致。
    只有整数部分放不下声明的 precision，或值超过 ORC 的最大精度 38，才会失败。
  - **迁移指南**：请扩大声明的 precision 或 scale 以容纳该值，或在数据进入 sink 之前先做舍入。
    升级前如需排查受影响的数据，可将已写入的 ORC 数据与来源对比，查找非预期的 `NULL` decimal。

### Doris Sink：`TIMESTAMP_TZ` 按 Doris 会话时区转换后写入

- **行为变更：Doris Sink 将 `TIMESTAMP_TZ` 转换为会话时区下的 wall-clock `DATETIME` 后存储**
  - **影响范围**：`seatunnel-connectors-v2/connector-doris`
  - **变更说明**：`TIMESTAMP_TZ` 会先转换到 Doris 的目标时区，再以 `DATETIME` 存储。可通过 `sink.datetime-timezone` 显式指定目标时区；未配置时，SeaTunnel 使用 JVM 默认时区。例如，配置 `sink.datetime-timezone = "Asia/Shanghai"` 时，`2024-01-01T03:00:00+09:00` 将存储为 `2024-01-01 02:00:00`。
  - **影响**：在此变更之前，Doris Sink 遵循 v3.0.0 的写入约定，仅丢弃时区偏移并保留原 wall-clock 数字。升级后，当 JVM 默认时区与 Doris 会话时区不同，或显式配置了 `sink.datetime-timezone` 时，同一 `TIMESTAMP_TZ` 输入写入的 `DATETIME` 可能不同。未配置该选项且表中有 `TIMESTAMP_TZ` 列时，writer 会输出警告日志。
  - **迁移指南**：将 `sink.datetime-timezone` 设置为 Doris 会话时区。若 JVM 默认时区与 Doris 会话时区曾不一致，请核对已存储数据。(#11524)

### Socket 连接器：连接默认使用 10 秒连接超时

- **行为变更：`connect_timeout_ms` 默认为 10000，不再把等待交给操作系统**
  - **描述**：Socket source 与 sink 此前建立 TCP 连接时没有应用层超时（source 使用 `connect(address, 0)`，sink 使用 `new Socket(host, port)`）。当对端不可达、停止响应或静默丢弃 SYN 时，连接器线程会阻塞到操作系统 TCP 超时为止。现在两端的连接等待默认限制为 10 秒。
  - **影响**：若目标主机建立连接所需时间超过 10 秒，此前能够成功建立连接、现在会在启动或重连时失败。这会影响未设置该选项的既有配置。source 的阻塞读取行为不变：`read_timeout_ms` 默认为 `0`，空闲的数据流不会被判定为失败。
  - **迁移指南**：在 source 或 sink 上设置 `connect_timeout_ms = 0` 可恢复此前由操作系统决定的行为；若对端确实较慢，可将该值调大至 10000 以上。`read_timeout_ms` 仅适用于 source，对 sink 无效（sink 不从 socket 读取数据）。

### Zeta：管道故障转移恢复后运行时计数器从零重新计数

- **行为变更：运行时计数器不再累计失败管道执行的数值**
  - **描述**：Zeta 引擎在 worker 故障转移后恢复管道（或失败后重试）时，新一次执行的运行时计数器（`SourceReceivedCount`、`SinkWriteCount`、队列指标）从零开始计数。此前由于任务位置在多次重试之间保持不变，新执行的计数器会从共享指标存储中继承失败执行的数值继续累加，导致已完成作业的指标可能包含早已被取消的执行所完成的工作量。
  - **影响**：对批作业，这消除了已完成作业指标多计的问题。对流作业，故障转移恢复后上报的总量会从新一次执行的数值重新开始，而不是延续故障前的累计值；外部聚合这些计数器的看板或告警不应将这种清零解读为数据丢失。该清零是尽力而为的：恢复期间恰好在途的 worker 上报，最多可能在毫秒级窗口内携带一次旧数值。
  - **迁移指南**：正确性上无需任何操作。如果需要跨故障转移的生命周期总量，请在运行中的作业之外自行累计，例如从作业历史中已完成作业存储的指标获取。

### Zeta：槽位分配策略状态按作业隔离

- **行为变更：`SlotRatioStrategy` 与 `SystemLoadStrategy` 中已废弃的 `getWorkerAssignedSlots()` / `setWorkerAssignedSlots()` 不再暴露引擎实时的分配计数**
  - **描述**：此前每个策略只有一份共享的槽位计数 Map，并且每个作业开始申请资源时都会替换它，因此一个作业的分配轮次会丢弃其他所有作业正在使用的计数。现在每个策略按作业 ID 保存一份计数 Map，重置时只丢弃指定作业的计数。为保持二进制兼容，已废弃的访问器仍然保留，但它们只描述旧的非作业级记账：getter 返回 setter 安装的同一个 Map 实例（首次直接调用 `selectWorker(List)` 会安装一个空 Map，在此之前 getter 返回 `null`），非作业级的 `selectWorker(List)` 入口仍然读写该 Map。引擎自身的分配记在按作业划分的 Map 中，而不是该 Map 中。setter 仍然安装调用方传入的 Map 引用而不是副本，因此调用方通过该引用所做的更新仍然会影响非作业级选择路径。
  - **影响**：通过 `getWorkerAssignedSlots()` 观察 master 实时槽位分配的扩展或诊断代码将不再看到这些数据：该值只包含调用方安装的内容，或直接调用 `selectWorker(List)` 记录的内容，既不能替换也不能查看正在运行的作业状态。管道恢复仍然会重置整个作业的计数，包括该作业其他管道临时记录的计数；这一“整个作业”的契约是有意保留且未改变的。
  - **迁移指南**：现有作业无需修改源码或配置；`SlotAllocationStrategy` 的实现类也不需要修改，因为面向作业的方法都是默认方法。需要按作业进行分配决策的代码应使用 `selectWorker(List, long jobId)` 传入作业 ID，并通过 `resetJobState(long)`（或 `ResourceManager.resetSlotAllocationState(long)`）丢弃该作业的计数。本版本不提供按作业查看内部计数的 API，请勿使用已废弃的访问器观察引擎分配状态。无需迁移任何网络传输格式或 checkpoint 格式。

### Kafka 与 Doris Sink 改为通过聚合提交器提交

- **行为变更：恢复时会再次提交所恢复 checkpoint 的事务，否则恢复失败**
  - **影响组件**：Kafka Sink（`semantics = EXACTLY_ONCE`）与 Doris Sink（`sink.enable-2pc = true`）。两个 Sink 现在通过 `createAggregatedCommitter()` 而不是 `createCommitter()` 返回提交器，聚合提交信息分别为 `KafkaAggregatedCommitInfo` 和新增的 `DorisAggregatedCommitInfo`。`DorisSink` 的第四个类型参数由 `DorisCommitInfo` 改为 `DorisAggregatedCommitInfo`。在 Flink 和 Spark 上，提交现在也通过聚合提交器执行。
  - **描述**：这些 Sink 以前从任务内存中提交 checkpoint 的事务。当该提交失败，或任务在提交前停止时，恢复后的作业从该 checkpoint 之后继续运行，这些事务永远不会被提交，其数据因此丢失。现在每个 checkpoint 都会保存提交信息，Zeta 引擎从该 checkpoint 恢复时（自动恢复或使用 `-r`）会再次提交这些事务。
  - **影响**：外部系统已经提交过的事务视为已提交，数据仍保持精确一次。已中止、已超时（Kafka）或已取消（Doris）的事务现在会导致恢复失败，而不是在缺少这些数据的情况下继续运行。外部系统已不再识别的事务（Kafka：transactional id 已过期；Doris：not found）同样会导致恢复失败，因为外部系统已无法判断该事务是已提交还是已中止，所以从更早的 checkpoint 恢复会失败。在 Zeta 上，本变更之前写入的 checkpoint 恢复时没有需要再次提交的事务，3.1.0 保存的作业计划仍可加载。
  - **Flink**：在 Flink 1.13 至 1.18 上，两个 Sink 仍在每个 Sink 子任务中提交，算子与 3.1.0 相同。在并行度不变的情况下，Kafka 作业可以直接从使用 3.1.0 在 Flink 1.13 或 1.15 上生成的 savepoint 恢复。如果该 savepoint 的事务仍待提交，恢复后的作业会提交它们。
  - **迁移指南**：无需修改配置。对于 Kafka，请让 `transaction.timeout.ms` 长于一次恢复或升级可能花费的时间，以便再次提交时所恢复 checkpoint 的事务仍处于打开状态。如果恢复因事务已不再被识别而失败，请先在 Kafka 或 Doris 中核对数据，再不从该 checkpoint 恢复而直接启动作业。

### JSON 格式：`ARRAY` 与 `MAP` 字段拒绝容器类型不匹配的值

当字段声明为 `ARRAY` 时，此前若 JSON 值不是数组（字符串、数字、布尔值或对象），会静默得到空数组 `[]`，若是对象则得到每个成员都为 `null` 的数组；当字段声明为 `MAP` 时，非对象的 JSON 值会静默得到空 Map `{}`。无论 `ignore-parse-errors` 关闭还是开启，行为都是如此。

现在这类值会报告解析错误，指出字段名和预期的容器类型；配置 `ignore-parse-errors = true` 时只把该容器值置为 `null`，同一行的其余值仍然保留。嵌套在数组或 Map 中的类似值同样如此：只有出错的那个嵌套值变为 `null`，其兄弟值和外层容器仍然保留；与声明类型匹配的空数组、空对象，以及 `null` 与缺失值，以及元素和键的转换行为保持不变。如需迁移，请为 `ARRAY` 字段提供真正的 JSON 数组、为 `MAP` 字段提供真正的 JSON 对象，或开启 `ignore-parse-errors = true`，使格式不合法的容器值变成 `null`而不是让作业失败。

同样的严格校验也适用于未忽略解析错误而使用共享 JSON 转行转换的地方：`JsonPath` 转换（列的 `dest_type`）、`Python` 转换（声明的输出列及其声明类型），以及 Assert 的 `equals_to` 对 `ARRAY`、`MAP` 值的比较。这些调用方不会读取 JSON 格式的 `ignore-parse-errors` 选项，因此该开关对它们不生效：与声明的 `ARRAY` 或 `MAP` 类型不匹配的值在那里仍会失败，而这些转换插件自身的错误处理行为保持不变。

### JDBC 达梦：NVARCHAR 和 NVARCHAR2 按声明长度上报

- **模式变更：达梦 Catalog 现在按声明长度 n 上报 `NVARCHAR(n)` 和 `NVARCHAR2(n)`，不再使用字节长度**
  - **描述**：`NVARCHAR(n)` 和 `NVARCHAR2(n)` 可容纳 n 个字符，但 Catalog 此前从 `ALL_TAB_COLUMNS.DATA_LENGTH` 读取长度，该字段是字节数：GB18030 库上是 2n，UTF-8 库上是 4n，与 `LENGTH_IN_CHAR` 的取值无关。因此 `NVARCHAR(10)` 会被上报为 `NVARCHAR(20)` 或 `NVARCHAR(40)`。现在长度取自 `SYS.SYSCOLUMNS.LENGTH$`，即声明长度。
  - **影响**：这类列的源类型会变化，例如从 `NVARCHAR(20)` 变为 `NVARCHAR(10)`；Sink 自动建表使用的列长度变为原来的 1/2（GB18030）或 1/4（UTF-8），例如 `NVARCHAR(10)` 写入 MySQL Sink 时建为 `VARCHAR(40)`，而不是 `VARCHAR(80)`。由于长度按字符计算，新列仍能容纳源列的所有值。下游已存在的表不会被修改。`CHAR`、`VARCHAR`、`VARCHAR2` 和 `NCHAR` 列不受影响。
  - **迁移指南**：无需修改。如果作业依赖原来较宽的自动建表列（例如还要从其他数据源向同一张表写入更长的值），请自行创建 Sink 表。

### Iceberg Sink：有序发布与检查点重放

- **描述**：格式版本 2 和 3 的 upsert 或 CDC 作业中，schema 变更或 `flush_row_size` 触发写入器轮换时，同一 checkpoint 可能按顺序提交为多个快照，使后续的 equality delete 能作用于先前写入代。普通提交和恢复提交都会在配置的分支上检查文件发布情况。没有指纹的旧快照通过匹配的 manifest 验证文件标识，检查点号和分组序号本身不能证明文件已发布。
- **影响**：读取端可能只看到拆分 checkpoint 的一个前缀。纯追加仍只使用一个快照。检查点号被重复使用时，新提交也可能读取旧 manifest。仅部分文件匹配或读取 manifest 出错时，提交失败，并报告表、分支和检查点。
- **迁移指南**：在不再需要从该检查点恢复之前，保留相关快照、manifest 和待提交的数据及删除文件。出现部分匹配错误时，重试前先核对报告分支和检查点上的快照与待提交文件。请从发布证据完整的检查点恢复，或在重启前完成目标表的数据核对。不要通过删除匹配的快照或手工重放部分文件绕过检查。Zeta 和 Flink 1.20 可将恢复的 committable 传给发布检查，Flink 1.13 和 1.15 会丢弃它们。详见 Iceberg Sink 重放说明。

### File Sink：XML 应用 `date_format`、`datetime_format` 和 `time_format`

- **行为变更：文件类 Sink 的 XML 写入器按配置的格式输出 DATE、TIME 和 TIMESTAMP**
  - **描述**：使用 `file_format_type = "xml"` 时，此前 DATE、TIME 和 TIMESTAMP 直接用 Java `toString()` 写出，忽略 `date_format`、`datetime_format` 和 `time_format`。时间戳会写成 `2026-01-02T10:13:45.123`，秒为 0 时写成 `2026-01-02T10:13`，同一个文件里可能混有多种格式，无法用同一个 `datetime_format` 读回。现在会按配置的格式输出，与 CSV、Text、Excel 写入器一致。
  - **影响**：使用默认配置时，时间戳写成 `yyyy-MM-dd HH:mm:ss`（`T` 改为空格，丢弃小数秒），时间写成 `HH:mm:ss`。依赖原 ISO 格式的下游需要调整。
  - **迁移指南**：如需保留 ISO 格式，请在 Sink 上配置 `datetime_format`，例如 `YYYY_MM_DD_HH_MM_SS_ISO8601`（`yyyy-MM-dd'T'HH:mm:ss`），或使用 `YYYY_MM_DD_HH_MM_SS_SSS_ISO8601`（`yyyy-MM-dd'T'HH:mm:ss.SSS`）保留毫秒，并在读取时为 Source 配置对应的 `datetime_format`。

### CSV 文件 Sink 为 ARRAY、MAP 和 ROW 列加引号

- **影响范围**：`file_format_type = "csv"` 的文件 Sink。
- **变更说明**：ARRAY、MAP 或 ROW 的值包含字段分隔符、引号或换行符时，现在会加引号，值中的引号会写成两个。此前这些值按原样写出，读取文件时其后的列会错位。其他值以及 `csv_string_quote_mode = "NONE"` 不变。
- **迁移建议**：无需修改配置。直接按分隔符拆分行而不解析引号的工具，需要改用 CSV 解析器读取这些列。升级前写出的文件读取行为不变；如需修正受影响的行，请重新写出。

### 条件选项规则按 AND 优先于 OR 的顺序求值

SeaTunnel 使用 `Condition` 校验条件选项规则，并通过 Zeta REST API 和元数据导出 CLI 描述这些规则。3.1.0 中已废弃的 `Expression` 类及相关公共构造器、工厂方法、getter 和校验方法仍可供已有插件 jar 调用。

升级后，运行时会将旧表达式展开为一条条件链，按 AND 优先于 OR 的顺序求值。这个变化也适用于已编译的插件。例如，3.1.0 将 `A.and(B).or(C)` 求值为 `A && (B || C)`，现在则是 `(A && B) || C`。当 A、B 为假且 C 为真时，现在会触发必填校验。多个旧表达式节点内部的分组边界也会被展开。如果规则依赖原有分组，请明确改写，例如将 `A && (B || C)` 写成 `(A && B) || (A && C)`。

新规则可使用 `conditional(trigger, requiredOptions...)` 添加条件必填项，或使用 `conditionalRule(trigger, nestedRule)` 添加嵌套规则。先声明触发条件引用的选项，再通过 `getCondition()` 读取触发条件。旧的 `getExpression()` 返回独立副本。每个 OR 分支对应一个外层节点，分支内的 AND 条件保存在该节点中。如需修改规则，请使用新的触发条件重新构建。

```java
Condition<?> trigger = Condition.of(MODE, "snapshot").or(REPLAY, true);
OptionRule rule = OptionRule.builder()
        .optional(MODE, REPLAY)
        .conditional(trigger, START_TIME)
        .conditionalRule(trigger, OptionRule.builder().bundled(USERNAME, PASSWORD).build())
        .build();
```

依赖校验报错或导出元数据的工具，请按 AND 优先于 OR 的规则解读表达式文本。遍历条件规则导出的触发条件树时，请读取表达式节点上的 `operator` 和 `next`。每个节点的 `condition` 描述一个谓词。

`Condition.equals` 和 `hashCode` 会计入每个节点的 `ConditionExtension`。如果工厂要求等价规则比较相等，可以复用扩展实例，或为扩展实现按值比较的 `equals` 和 `hashCode`。

### 原生 CLI 帮助退出码

`seatunnel.sh -h` 现在以 `0` 而非 `234` 退出。
依赖退出码 `234` 识别原生帮助的脚本需要调整。Spark/Flink Java 启动器仍使用 `234` 协议，
对应包装脚本仍将帮助请求转换为退出码 `0`。

### CDC：可空列不再用作快照分片列

- **行为变更：基于 JDBC 的 CDC 源（MySQL、PostgreSQL、Oracle、SQL Server、DB2）不再使用可空列切分快照**
  - **描述**：对于没有主键的表，此前即使唯一键列可空，也会将其作为快照分片列。该列为 NULL 的行不会匹配任何快照分片，会被静默跳过。现在会跳过可空列，无论它来自唯一键、`snapshotSplitColumn`，还是 `table-names-config.primaryKeys` 中配置的主键；如果没有可用的非空键列，则整张表作为单个分片读取。可空性从数据库元数据中读取。
  - **影响**：这类表现在会被完整读取，但快照只有一个分片而不是多个。开启 `exactly_once = true` 时，若表唯一的键是可空唯一键，或 `table-names-config.primaryKeys` 中配置的是可空列，作业会在启动时报错 `Exactly once is enabled, but not found non-nullable primary key or unique key for table ...`，而不是继续运行并丢失数据。对于已有作业，即使配置的 `primaryKeys` 列中实际没有 NULL，只要该列在数据库中可空，也会如此。
  - **迁移指南**：如需保持快照并行读取，请声明一个 NOT NULL 的唯一列，或通过 `table-names-config.primaryKeys` / `snapshotSplitColumn` 配置非空列。对于 `exactly_once = true`，请为表添加主键或非空唯一键，或将配置的 `primaryKeys` 列在数据库中改为 NOT NULL。

### PostgreSQL CDC pgoutput 表结构

- **行为变更**：使用 `decoding.plugin.name = "pgoutput"` 的流式作业会从源表结构中排除 PostgreSQL 发布未发布的列，包括 PostgreSQL 18 之前的生成列、虚拟生成列以及发布列列表中省略的列。仅快照作业和其他解码插件不受影响。
- **影响**：下次启动或恢复作业时，快照和自动创建的目标表将不再包含未发布的非主键列。依赖这些列的现有目标表和下游使用方可能需要调整表结构或字段映射；此前流式更新可能将这些列写为 NULL，或因表结构不匹配而失败。如果必需的主键未发布（包括仅发布 INSERT 的发布），作业现在会在启动时失败，而不是保留该列并在流式同步中输出 NULL 主键。
- **迁移指南**：升级前检查发布配置及下游表结构。在 PostgreSQL 18 中，设置 `publish_generated_columns = stored` 的发布可以保留存储生成列；虚拟生成列仍不会发布。使用发布列列表时，请加入所有必需主键列（包括 `table-names-config.primaryKeys` 配置的主键）和其他必需列。发布 UPDATE/DELETE 时，PostgreSQL 还要求包含副本标识列。请调整目标表结构和下游映射，移除其他未发布的列；没有显式列列表的发布仍遵循生成列规则。

### PostgreSQL CDC：新增用户自定义枚举和范围类型列

- **行为变更**：使用 `decoding.plugin.name = "pgoutput"` 并开启 Schema 变更时，用户自定义枚举、范围或多范围类型的新增列，类型名改为 `format_type(oid, NULL)` 的结果：需要时加引号，类型所在 schema 不在源连接 `search_path` 中时带上 schema。此前下游收到的是不带引号和 schema 的 `pg_type.typname`。
- **影响**：PostgreSQL JDBC Sink 现在执行的是类似 `ALTER TABLE ... ADD c inv.mood` 的语句，而不是 `ADD c mood`。如果 Sink 此前把不带 schema 的类型名解析为另一个 schema 中的同名类型，现在会在 Sink 端失败。如果无法从源端 `pg_type` 读取列类型名，作业会以 `POSTGRES-05` 失败。
- **迁移指南**：升级前，请在 Sink 数据库中按源端相同的 schema 创建新增列用到的用户自定义类型。

### Markdown File Source 的 `child_ids` 数组

Markdown File Source 现在将 `child_ids` 声明为 `ARRAY<STRING>`，每行输出 `String[]`。此前该字段声明为 `STRING`，父元素输出逗号分隔的 ID，叶子元素输出 `null`。请将下游 schema 和消费逻辑改为读取数组；叶子元素现在输出空数组。元素 ID、类型、页码和位置索引保持原有格式。

### FTP 连接器：控制连接应答现在受 60 秒超时约束

- **行为变更：FTP source 和 sink 在等待控制连接应答超过 60 秒后不再继续等待**
  - **描述**：FTP 文件系统创建客户端后直接调用 `connect(host, port)`，没有设置读超时。底层客户端的读超时默认值是 `0`，即无限等待。因此当服务端接受了 TCP 连接却永不回复时——例如服务端卡死，或连接被防火墙、负载均衡接受后静默丢包——调用线程会永久阻塞。新增的 `control_timeout` 选项约束控制连接上的每一次应答读取，包括 greeting、登录交互以及传输前各条命令的应答，默认 60000 毫秒，source 和 sink 均生效。
  - **影响**：对于可以连通但不回复控制通道的服务端，作业现在会以超时失败，而不是挂死。此前会一直停留在 `RUNNING`、既无进展也无错误的作业，现在会抛出底层客户端给出的 `SocketTimeoutException`，该异常指明超时的那次读取，但**不包含** FTP 主机与端口。60 秒内能应答的连接不受影响。该选项只约束控制通道的应答：TCP 连接建立本身不受它约束，数据连接也不受它约束，因此初始 SYN 被静默丢弃的主机、以及传输开始后停滞的数据连接，都不会因本选项而有界。
  - **升级指南**：无需操作。若某个服务端确实需要超过 60 秒才能应答某条控制命令（例如在慢速链路上），调大连接器上的 `control_timeout`。将其设为 `0` 可恢复此前无限等待的行为。注意该上限是按单次应答计算的，因此 sink 上传大文件时，如果服务端会在接收后做后处理，最后那条 `226 Transfer complete` 可能超过 60 秒，这类服务端需要调大 `control_timeout`。

### 运行环境要求

- **破坏性变更：最低 Java 运行时从 Java 8 提升到 Java 11**
  - **影响范围**：所有模块——整个发行包、Zeta 引擎、全部连接器，以及发布的 Docker 镜像
  - **变更说明**：构建目标改为 Java 11（`maven.compiler.source` 与 `maven.compiler.target` 均为 `11`），因此发布的每个 jar 的 class 文件版本都是 55。GitHub CI 基于该 Java 11 基线在 JDK 17 上编译和测试，发布的 Docker 镜像也从 `seatunnelhub/openjdk:8u342` 改为 `eclipse-temurin:11-jdk`——仍保留完整 JDK 而非 JRE，以便 `jps`/`jstack`/`jmap` 继续可用于诊断运行中的节点。
  - **影响**：
    - Java 8 JVM 无法再加载 SeaTunnel 的类，启动时会抛出 `java.lang.UnsupportedClassVersionError: ... has been compiled by a more recent version of the Java Runtime (class file version 55.0)`。客户端、Zeta master 与 worker 节点，以及任何会加载连接器 jar 的进程都受此影响。
    - **Flink**：JobManager 和 TaskManager 的 JVM 会加载 SeaTunnel 连接器类，因此整个 Flink 集群都必须运行 Java 11 及以上，而不只是提交作业的客户端。Flink 从 1.13 起支持 Java 11，官方 Flink 镜像提供 `-java11` 标签。
    - **Spark**：Driver 和 Executor 的 JVM 会加载 SeaTunnel 连接器类，因此整个 Spark 集群都必须运行 Java 11 及以上。Spark 从 3.0 起才正式支持 Java 11（SPARK-24417）。Spark 2.4 在 Java 11 上仍可启动，但会打印非法反射访问告警，并且会把较老的 commons-lang3 放进 classpath，部分连接器会因此初始化失败，因此强烈建议使用 Spark 3.x。
    - 已按 Java 8 编译的第三方连接器仍可正常使用。Java 11 JVM 可以直接加载更低版本的 class 文件，所以只有 JVM 版本有要求，对您自己 jar 的字节码级别没有要求。
  - **迁移指南**：
    1. 将所有运行 SeaTunnel 代码的节点的 JVM 升级到 Java 11 或 Java 17：客户端、Zeta master 与 worker，以及作业提交到的 Flink 或 Spark 集群。
    2. 如果提交到 Flink，请将集群切换到运行 Java 11 及以上的镜像或部署。
    3. 如果提交到 Spark 2.4，请升级到运行在 Java 11 及以上的 Spark 3.x。Spark 2.x 没有任何版本支持 Java 11。
    4. 如果您修改过 `${SEATUNNEL_HOME}/config/jvm_options`（以及 client、master、worker 对应的变体），请检查自己添加的参数中是否包含 Java 11 已移除的选项，例如 `-XX:+UseConcMarkSweepGC` 或 `-XX:MaxPermSize`，JVM 遇到无法识别的参数会直接拒绝启动。发行包默认提供的参数已经兼容 Java 11。
    5. 无需把新增的 JDK 模块参数手工复制到保留下来的配置目录中。`seatunnel.sh` 和 `seatunnel-cluster.sh` 会自行追加必需的 `--add-opens`/`--add-exports` 参数（`java.base/java.lang`、`java.net`、`java.nio`、`java.util`、`sun.nio.ch`，以及 `java.security.jgss/sun.security.krb5`），并跳过您的 `jvm_*_options` 中已有的同名参数，因此原地升级并保留旧的 `config/` 目录（挂载的 Docker 卷或 Kubernetes ConfigMap）时，这些参数依然生效。当检测到的 JVM 版本低于 11 时，同样的脚本会直接以明确的 `SeaTunnel requires Java 11 or newer` 提示退出，而不是让 Java 8 启动器输出原始的 `Unrecognized option` 错误。

### Application Mode 内部 API 变更

- `ResourceManagerFactory` 现在是单一具体类：无参构造器选择 standalone 资源管理器，四参构造器为
  Application Mode 创建 `ApplicationResourceManager`。平台专属的资源管理器子类和工厂 SPI 已移除。
- `ResourceManagerDriver` 初始化时接收 `ResourceEventHandler`、主线程执行器、IO 执行器和 Master 地址
  提供函数，不再接收 `ResourceManagerContext`。Driver 现在通过 `finish(...)` 发布终态，并在 `close()` 中释放平台客户端。
- `AbstractResourceManager.close()` 现在是 `final` 的幂等生命周期入口，子类不再能重写。部署相关的清理
  逻辑需下移到 `closeResourceManager()`，由 `close()` 保证只调用一次；此前重写 `close()` 的子类将无法
  编译，需要迁移。

### 用户变量(`-i` 参数)

- **`-i` 参数值在 `System.getProperties()`中不可见**

  - 以前参数值通过 `-i` 注入到 `System.getProperties()` 并通过 `System.getProperty()`访问。从这个版本开始,`-i` 参数通过 `Config.resolveWith()` 解析，并且不能通过 `System.getProperties()` 访问。

- **`-i` 参数不再允许重复key**
  - `-i` 参数如果有重复key会直接报错，之前重复的key对应的参数值会静默覆盖已有的key,会导致因复制粘贴等问题造成的重复key产生非预期的数据同步错误。
  - 如有代码生成或者cli输入产生的重复key,请检查后移除不需要的参数配置。

- **双引号包裹的 `-i` 值会被解包**
  - 例如 `-i k="v"` 现在等价于 `-i k=v`（引号被剥掉）。双引号主要针对包含逗号(`,`),花括号(`{}`)和方括号(`[]`)等包含结构化定界符的字符串参数值使用，其他普通字符可不用双引号。

- **不平衡的`{}`或`[]`会被部分解析成map和list**
  - `-i k=[a,b],c]` 中`[a,b]`会当成数组解析，`c]` 因为没有 `=` 会被忽略（不会作为字符串保留）
  - 以 `{` 或 `[` 开头、括号平衡但不是合法 HOCON/JSON 的参数值，现在会在解析阶段抛出 BadValue 错误。之前能正常工作的未加引号的值（如 `-i pattern={a,b} `）会因此失败。如需保留为普通字符串，请用转义双引号包裹：
    `-i pattern=\"{a,b}\"`

- **`-i` key 和 value 现在会 trim，空 key 会被拒绝**
  - `-i 'k1= , k2=v2'` 现在会明确将空格去掉，k1的会变为空字符串，第二个键值对的key会变为`k2`而不是带空格的` k2`。
  - `-i ' =v1 , k2=v2'` 现在会报错，因为v1的key在trim后为空。
  - 有意义的首尾空白会被静默去除。

### SQL TINYINT 数组模式

Zeta SQL ARRAY 函数现在将 TINYINT 元素声明为 `ARRAY<TINYINT>`，与实际输出的 Byte 值一致。此前错误的 `ARRAY<STRING>` 声明会导致依赖模式的行处理失败。请更新假定元素为 STRING 的下游声明；需要字符串模式时，在 SQL 中显式将值转换为 STRING。受影响的作业应使用修正后的模式重新启动，不要恢复依赖旧声明的状态。

### SQL Transform：DECIMAL 舍入、精度校验与指数上限

- **行为变更：DECIMAL/STRING 舍入与所有 CAST 来源类型的精度校验**
  - **影响组件**：`Sql` Transform（`engine = ZETA` 或 `INTERNAL`）
  - **描述**：此前 DECIMAL 或 STRING 来源按 `CEILING` 舍入到目标小数位数 `s`，被舍弃的位会让正数向上取、负数向零取：将值为 `1.21` 的 DECIMAL 或 STRING 列转换为 `DECIMAL(10,1)` 得到 `1.3`，值为 `-1.25` 时得到 `-1.2`。而 FLOAT 或 DOUBLE 来源已经按四舍五入（远离零方向）处理，得到 `1.2` 和 `-1.3`，同一个值会因来源类型不同而得到不同的 DECIMAL。数值型 SQL 字面量（如 `CAST(1.21 AS DECIMAL(10,1))`）属于 DOUBLE 来源，此前就得到 `1.2`；带引号的字面量（如 `CAST('1.21' AS DECIMAL(10,1))`）属于 STRING 来源。现在所有来源类型都按四舍五入（远离零方向）舍入。FLOAT 或 DOUBLE 来源仍先按其精确的二进制值转换，因此在舍入边界附近，结果可能与相同数字的 STRING 或 DECIMAL 来源不同，也可能与数据库中的 `CAST` 不同：值为 `1.15` 的 STRING 或 DECIMAL 列在小数位数为 1 时得到 `1.2`，而值为 `1.15` 的 DOUBLE 列，或数值字面量 `CAST(1.15 AS DECIMAL(10,1))`，得到 `1.1`，因为其精确值是 `1.149999999999999911...`。`COALESCE` 或 `IFNULL` 将结果转换为由第一个参数推断出的 DECIMAL 类型时，也按同样的方式舍入：当 `dec2_col` 为 `DECIMAL(20,2)` 且为 NULL 时，`COALESCE(dec2_col, dec4_col)` 对 `1.2345` 此前得到 `1.24`，现在得到 `1.23`。`IF`、`CASE` 也使用同一转换，但其结果类型取各分支中最大的小数位数，因此只有当某个分支的值的小数位数多于推断出的结果类型时才会舍弃位数，例如 DOUBLE 分支，或 `MOD(a, b)` 这类实际值的小数位数多于其推断类型的函数结果；这些值现在同样按四舍五入（远离零方向）舍入：当 `a` 为 `DECIMAL(3,2)` 且值为 `1.21`、`b` 为 `DECIMAL(2,1)` 且值为 `2.0` 时，`CASE WHEN 1=1 THEN MOD(a, b) ELSE b END` 此前得到 `1.3`，现在得到 `1.2`。
  - **影响**：将 DECIMAL 或 STRING 列转换为更小小数位数的作业（无论是通过 `CAST` 显式转换，还是通过 `COALESCE` 或 `IFNULL` 隐式转换）可能得到不同的值：被舍弃部分小于一半的正数现在向下舍入，被舍弃部分大于等于一半的负数现在向远离零的方向舍入。不舍弃位数的转换仅在结果符合目标精度时保持不变；例如 `CAST(10 AS DECIMAL(2,1))` 不舍弃位数，但会失败，因为 `10.0` 需要三位精度。
  - **迁移指南**：请检查减少小数位数的 DECIMAL/STRING 转换，包括 `IF`、`CASE`、`COALESCE`、`IFNULL` 的隐式转换。同时检查所有显式 DECIMAL CAST（包括整型、FLOAT、DOUBLE 来源）：即使不舍弃位数，超出目标精度也会失败。如需保留原值，请扩大声明的目标类型；如需转换失败时返回 NULL，请使用 `TRY_CAST`。请核对升级前已写入的舍入结果。
  - **范围校验**：舍入后的值必须符合精度 `p`。例如，`CAST('-9.95' AS DECIMAL(2,1))` 会失败，因为 `-10.0` 需要三位精度；`TRY_CAST` 返回 `NULL`，而 `CAST('-9.94' AS DECIMAL(2,1))` 返回 `-9.9`。`IF`、`CASE`、`COALESCE`、`IFNULL` 的隐式 DECIMAL 转换保留原有行为：按推断的小数位数舍入，但不校验推断精度，因为类型推断可能低估算术进位或更宽的备用值。参数内的显式 CAST 仍校验声明的目标类型。例如，两个值为 `999.99` 的 `DECIMAL(5,2)` 字段执行 `IFNULL(a + b, 0)` 返回 `1999.98`；值为 NULL 的 `DECIMAL(3,2)` 字段执行 `COALESCE(rate, 100)` 返回 `100.00`。输出类型推断保持不变；下游 Sink 仍可能拒绝超过该 Schema 精度的值。若 Sink 要求精度匹配，请显式 CAST 为足够宽的类型。如需保留舍入后的值，请增大目标精度。

  - **资源上限**：为限制指数展开的资源消耗，DECIMAL 转换拒绝需要调整超过 10,000 位小数位数的非零值；此限制也适用于 `IF`、`CASE`、`COALESCE`、`IFNULL` 的隐式转换。这是资源上限，不是声明精度的上限。零和足够小、可以直接舍入为零的值无需展开。例如，DECIMAL 值 `1E+500000000` 会在展开前失败。请在上游规范化此类指数；外层 `TRY_CAST` 无法捕获其参数求值时的错误。

### Zeta SQL Transform：数值来源转换为 INT 时拒绝超出范围的值

- **行为变更：数值来源转换为 `INT` 时不再静默回绕，而是直接失败**
  - **受影响组件**：`seatunnel-transforms-v2`，`SystemFunction.castAs`（Zeta SQL transform）
  - **说明**：将数值转换为 `INT` | `INTEGER` 时会经由 `Number.intValue()`，它只保留低 32 位，
    因此 `CAST(bigint_col AS INT)` 对 `3000000000` 返回 `-1294967296`，略小于 `Integer.MIN_VALUE`
    的值会变成 `2147483647`，符号发生翻转。而字符串来源已经经由 `Integer.parseInt` 报告溢出，
    所以同一个表达式究竟是失败还是损坏数据，仅取决于来源列的类型。现在数值路径也会报告该情况。
    `TINYINT`、`SMALLINT` 与 `BYTE` 不受影响，因为它们使用 `Byte.parseByte` 与 `Short.parseShort`
    转换，本来就会拒绝超出范围的值。规划阶段的接受范围保持不变：每个目标类型允许的来源类型与此前完全一致。
  - **影响**：如果作业（有意或无意地）依赖了回绕行为，现在会在溢出的那一行失败，而不是写入错误的数字。
    范围内的值、扩宽转换和同类型转换均不受影响。本次变更不涉及 `FLOAT` 与 `DOUBLE`，它们对无法表示的值
    仍返回 `Infinity`。
  - **同样影响 `COALESCE` 与 `IFNULL`**：它们会走到同一个转换边界，且其结果类型是按第一个非空参数推断的，
    而不是按最宽的类型推断。因此 `COALESCE(int_col, bigint_col)` 的目标类型是 `INT`，取自 `BIGINT`
    参数的超范围值此前同样会被静默截断，现在也会失败。`CASE` 表达式不受影响，因为它的类型按最宽的分支推断，
    不会发生收窄。
  - **覆盖宽类型与非有限数值来源**：范围检查按数值族分别进行，而不是先统一加宽再检查，因为
    `Number.longValue()` 本身对部分类型是有损的。超过 64 位的 `DECIMAL`（可通过
    `COALESCE(int_col, decimal_col)` 到达）、`BigInteger`，以及来自 `DOUBLE` 的 `NaN` 或无穷，
    现在都会被拒绝，而不是以截断后的值通过。
  - **小数来源的行为不变**：通过 `COALESCE` 或 `IFNULL` 到达时，例如 `5.7` 仍然向零截断，而不是被拒绝，
    这是该转换一直以来的行为，本次只改变范围相关的行为。而显式写成 `CAST` 到整型目标的浮点来源，在语句准备
    阶段就会被拒绝，本次变更前后都是如此。注意截断这条路径与字符串来源仍然不同，`Integer.parseInt("5.7")`
    会失败；是否统一两者是另一个决定。
  - **`BIGINT` 由另一处变更覆盖**：撰写本条目时它仍保持原有转换方式；针对它的范围检查见下方条目，原记录于 #12612。
  - **迁移指南**：若希望在目标类型无法容纳该值时得到 `NULL` 而不是报错，请使用 `TRY_CAST`；或将目标类型
    扩宽到足以容纳该值。如果确实需要截断语义，请显式计算，而不要依赖 `CAST`。

### Zeta SQL Transform：数值来源转换为 BIGINT 时拒绝超出范围的值

- **行为变更：数值来源转换为 `BIGINT` 时不再静默回绕，而是直接失败**
  - **受影响组件**：`seatunnel-transforms-v2`，`SystemFunction.castAs`（Zeta SQL transform）
  - **说明**：`BIGINT` | `LONG` 的数值分支使用 `Number.longValue()` 转换，它只保留 `DECIMAL` 或
    `BigInteger` 的低 64 位，把 `NaN` 映射为 `0`，并把超出范围的 `DOUBLE` 饱和到 `Long.MAX_VALUE`。
    在 `dev` 上实测：`18446744073709551621`（2^64+5）得到 `5`，`18446744073709551616`（2^64）得到
    `0`，`NaN` 得到 `0`，`1e30` 得到 `9223372036854775807`。这些都不会被报告，因此该行会写入错误的
    数字。现在该转换会按 `Long.MIN_VALUE`..`Long.MAX_VALUE` 做范围检查，并复用为 `INT` 添加的同一套
    按数值族检查的逻辑。
  - **影响**：如果作业（有意或无意地）依赖了回绕行为，现在会在溢出的那一行失败，而不是写入错误的数字。
    范围内的值、精确的整型包装类型、扩宽转换和同类型转换均不受影响。
  - **可达路径是 `COALESCE` 与 `IFNULL`，而不是 `CAST`**：显式的 `CAST(... AS BIGINT)` 不可能产生该问题，
    因为规划阶段对 `BIGINT` 目标只接受 `TINYINT`、`SMALLINT`、`INT`、`BIGINT` 与 `STRING` 作为来源；
    四种整型族都能无损加宽为 long，而 `STRING` 本来就会通过 `Long.parseLong` 报告自身的溢出。
    `DECIMAL` 或 `DOUBLE` 是通过 `COALESCE` 与 `IFNULL` 到达该目标的，这两者的结果类型按第一个非空参数
    推断，而不是按最宽的类型推断，因此 `COALESCE(bigint_col, decimal_col)` 的目标类型是 `BIGINT`，
    并会静默收窄其中的 decimal。
  - **`TRY_CAST` 无法把这些情况转成 `NULL`**：原因同上。`TRY_CAST(decimal_col AS BIGINT)` 与
    `TRY_CAST(double_col AS BIGINT)` 在语句准备阶段就会以
    `Unsupported CAST FROM ... AS type: BIGINT` 被拒绝，因此永远不会走到 `TRY_CAST` 捕获失败的逐行路径。
    对于超出范围的 `STRING` 来源，`TRY_CAST` 仍会返回 `NULL`，这是唯一以 cast 形式到达该转换的路径。
  - **小数来源的行为不变**：通过 `COALESCE` 或 `IFNULL` 到达 `BIGINT` 的 `5.7` 这类值仍然向零截断，
    而不是被拒绝。本次只改变范围相关的行为。
  - **迁移指南**：来源为字符串时，若希望得到 `NULL` 而不是报错，请使用 `TRY_CAST`；或将目标类型扩宽到
    足以容纳该值；如果确实需要截断语义，请显式计算，而不要依赖 `COALESCE` 与 `IFNULL` 推断出的收窄。
    如果希望结果使用最宽的类型，而不是第一个参数的类型，请自己写出转换：
    `COALESCE(CAST(int_col AS BIGINT), bigint_col)`。
    该写法仅适用于整型来源：`DECIMAL` 或 `DOUBLE` 没有到 `BIGINT` 的转换，请改为把它放在第一个参数，
    例如 `COALESCE(decimal_col, bigint_col)`。但重排并非等价替换：当两个参数都非空时，
    返回哪一个也会随之改变。

### DuckDB 时间戳 Source 值

DuckDB 的 `TIMESTAMP_S`、`TIMESTAMP_MS` 和 `TIMESTAMP_NS` Source 值现在映射为 SeaTunnel `TIMESTAMP`，不再回退为 `STRING`。四种时间戳类型均上报其原生小数秒精度（`TIMESTAMP` 6、`TIMESTAMP_S` 0、`TIMESTAMP_MS` 3、`TIMESTAMP_NS` 9）。MySQL 自动建表会使用该精度，最多保留 6 位小数，因此 `TIMESTAMP_NS` 源列会生成 `DATETIME(6)`，无法保留源值的全部 9 位小数。升级时请检查下游 schema，并移除此前为这些值额外应用的时区补偿。

DuckDB Sink 自动建表时，精度为 0、3、6、9 的 SeaTunnel `TIMESTAMP` 列分别生成 `TIMESTAMP_S`、`TIMESTAMP_MS`、`TIMESTAMP`、`TIMESTAMP_NS`。中间的正数精度使用下一个更宽的原生精度；未指定精度时保留默认的 `TIMESTAMP` 映射。显式精度 0 表示整秒：这类列此前自动生成为微秒精度的 `TIMESTAMP`，现在改为 `TIMESTAMP_S`。已有目标表不会自动迁移；依赖小数秒之前，请检查源列声明的精度和目标列类型。

写入器将本地 `TIMESTAMP` 值按时间戳文本绑定，保留 `LocalDateTime` 的原始时刻及目标列支持的小数位数。这避免了测试所用 DuckDB JDBC 驱动（1.3.1.0）的类型化时间戳绑定对夏令时缺失区间、公历切换日期产生偏移，以及丢失微秒以下小数位的问题。SQL `NULL` 仍写为 `NULL`，其他数据类型保留原有 JDBC 绑定方式。

标准 DuckDB `TIMESTAMP` Source 现在上报精度 6，因此自动建表语句可显式声明小数秒精度，例如 MySQL `DATETIME(6)`、PostgreSQL `timestamp(6)`、SQL Server `DATETIME2(6)` 和 Oracle `TIMESTAMP(6)`，而不再依赖目标数据库的默认精度。对于精度 0，当前 MySQL、PostgreSQL、SQL Server 和 Oracle 转换器会省略精度参数；这是连接器的映射策略，并非这些数据库不支持精度 0。已有目标表不会自动调整，升级时请检查生成的 DDL 和现有列定义。

标准 `TIMESTAMP` 以 `LocalDateTime` 读取，避免 JVM 时区和公历切换日期的规范化。对于 SeaTunnel 测试使用的 DuckDB JDBC 版本（1.3.1.0），三种时间戳别名会协调 UTC Calendar 与普通时间戳接口的读取结果，以保留夏令时切换前后的原始时刻；仅当 UTC 结果落在 JVM 默认时区春季跳时产生的缺失时刻内时，才优先采用该结果。1970-01-01 之前的别名值保留原有时间戳接口的行为：落在 JVM 默认时区春季跳时缺失区间内的 1970 年之前时刻仍会被顺移，公历切换之前的日期仍会偏移。这部分 1970 年之前的别名值属于延后处理项，不在上面的写入器改动范围内，该改动只影响写入。`table_path`、`table_list` 和 `query` 三种读取方式均适用。标准 `TIMESTAMP` 的读取错误会被报出，不再静默降级为有损的读取。

历史别名日期、1970 年之前带小数秒的值和 `infinity` 仍受驱动限制，类型化读取也不能保证这些边界值无损。在测试使用的驱动中，`getString` 返回的是 `java.sql.Timestamp` 渲染的文本，因此读取文本再解析也无法恢复原始值。

如果在 Source 查询中将时间戳投影为字符串，并在下游保持 `STRING` 类型，请先验证该转换在所用 DuckDB 版本上的结果。测试使用的引擎 v1.3.1 对 `TIMESTAMP_NS` 执行 `CAST(... AS VARCHAR)` 时，可能将小数部分的前导零输出为 NUL 字节；例如 `2024-06-15 12:34:56.000000001` 会在 `001` 前输出 6 个 NUL 字节。不能假定该转换无损。

### DuckDB BIT 和 ENUM 自动建表

- Catalog 未提供长度时，标量 `BIT` 和 `ENUM` 列现在保留未指定的 STRING 长度，不再使用原来的 1/255 回退值。
  正长度保持不变。自动生成的列将使用 MySQL `LONGTEXT` 或 PostgreSQL `text`，不再使用原来的有界字符串类型。
- 已有目标表不会自动扩容。传输超出原有限制的值前，请检查列定义并手动扩容。
- 使用 `create_index = true`（默认值）时，如果这些列属于主键，MySQL 自动建表会失败：`LONGTEXT` 无法作为
  使用完整列值的主键。请提前创建目标表，为主键显式选择能够容纳源数据且符合 MySQL 索引限制的有界类型，
  并使用 `schema_save_mode = "ERROR_WHEN_SCHEMA_NOT_EXIST"` 保留该表结构。不要对手动定义的目标表使用
  `RECREATE_SCHEMA`。任意指定索引前缀长度可能拒绝前缀相同但完整值不同的源主键，因此无法保持原有主键语义。

### Helm Chart：默认关闭 Zeta REST API v1

- **行为变更：Kubernetes Helm chart 不再默认开启未鉴权的 Zeta REST API v1**
  - **影响组件**：Helm chart `deploy/kubernetes/seatunnel`（`conf/hazelcast-master.yaml`、
    `conf/hazelcast-worker.yaml`、`values.yaml`）
  - **描述**：此前 chart 将 `hazelcast.network.rest-api.enabled` 设为 `true`，在 Hazelcast 成员端口（5801）上
    无鉴权地暴露了已废弃的 Zeta REST API v1（包括 `submit-job`、`stop-job`、`encrypt-config`、日志和线程
    dump）。现在该项为 `false`，与独立部署的 `config/hazelcast.yaml` 默认值和 v1 文档保持一致。默认的
    Prometheus Pod 注解也从 `5801`（`/hazelcast/rest/instance/metrics`）改为指向 `8080` 上的 REST API v2 /
    Jetty 监听（`/metrics`），两者返回相同的采样数据。
  - **影响**：通过 5801 端口调用 REST API v1 的部署必须切换到 8080 端口的 REST API v2。直接抓取
    `5801/hazelcast/rest/instance/metrics`（而非通过 Pod 注解）的 Prometheus 配置必须把目标改为
    `8080/metrics`。通过 Hazelcast 客户端协议提交作业以及 8080 上的 REST API v2 不受影响。由于 ConfigMap 使用
    `subPath` 挂载且 Deployment 没有配置校验和注解，运行中的 Pod 在重启前会继续使用旧设置，因此在
    `helm upgrade` 之后请重启 master/worker Pod。
  - **迁移指南**：使用 8080 端口上的 REST API v2（chart 文档中的接口）。如果确实需要 Zeta REST API v1，请在自定义
    ConfigMap（`existingConfigMap`）中设置 `rest-api.enabled: true`，并通过 `NetworkPolicy` 限制成员端口
    （5801）的访问。升级后重启 Pod 以应用新配置。

### 作业事件 HTTP 上报

- **行为变更：不再跟随 HTTP 重定向**
  - **影响范围**：Zeta 作业事件 HTTP 上报（`JobEventHttpReportHandler`）。
  - **变更说明**：重定向响应被视为上报失败，不再将请求转发到其他地址，避免转发配置的请求头，也避免重定向将事件 POST 请求改为 GET 请求。
  - **升级指南**：直接配置最终的事件上报 URL，确保该地址接受 POST 请求并返回成功的 2xx 响应。配置项名称不变。

- **行为变更：HTTPS 事件上报要求 TLS 1.2 或更高版本**
  - **影响范围**：Zeta 作业事件 HTTP 上报（`JobEventHttpReportHandler`）。
  - **变更说明**：升级后的 HTTP 客户端保留更强的默认 TLS 策略，支持 TLS 1.2 和 TLS 1.3，不再兼容旧客户端支持的 TLS 1.0/1.1。仅支持 TLS 1.0 或 TLS 1.1 的端点将无法接收 HTTPS 事件上报。普通 HTTP 端点不受此 TLS 变更影响。
  - **升级指南**：升级 HTTPS 收集器或网关以支持 TLS 1.2 或 TLS 1.3，并使用 SeaTunnel JVM 支持的协议和密码套件。不要依赖旧版 TLS 回退；配置项名称不变。

### JsonPath 转换

- 已识别的目标类型转换失败现在遵循现有的列级和行级错误策略。列级 `SKIP` 产生 null
  字段；列级 `SKIP_ROW` 或未被列级策略覆盖的行级 `SKIP` 丢弃整行。显式列级 `FAIL`
  仍优先，默认策略仍为 `FAIL`。
- 在 `FAIL` 策略下，已识别的转换错误现在以 `ErrorDataTransformException` 和
  `JSONPATH_ERROR_CODE-07` 报告，不再直接报告原始转换器异常或其 `COMMON-*` 错误码。
  这些诊断及跳过日志会有意省略源记录、提取值和原始异常原因。请更新依赖旧异常文本或错误码
  的告警和运维手册。不支持的转换和意外失败保留现有行为；本变更不增加
  `ROUTE_TO_TABLE` 支持，也不改变检查点格式。
- 路径读取错误的处理策略不变。`ErrorDataTransformException` 现在附加经过净化的
  `JsonPathException` cause，而不是原始异常，因为原始消息或堆栈可能包含源数据或私有路径字面量；
  此前该异常没有 cause。诊断仅保留安全的字段标识符和原始异常类型，不包含源 JSON、配置路径或
  原始异常文本。cause 链仍存在，但不保留原始 cause 的子类型和堆栈细节。请更新原先假设不存在
  嵌套 cause 或依赖旧异常文本的堆栈解析器和告警。

### Replace 转换的模式刷新

- **行为变更**：模式变更或检查点恢复后，Replace 会根据刷新的输入模式重新解析 `replace_fields`。此前，列位置变化后，缓存的位置可能导致替换无关列或漏掉配置的字段。
- **影响和迁移**：如果配置的字段已被删除或重命名，模式刷新现在会报出现有的字段不存在错误，而不是使用过期位置继续处理数据行。重新启动作业之前，请更新 `replace_fields`，使其与源表模式一致。此更改不涉及选项、默认值、API 或检查点格式变更。

### SQL 和 Calcite 向量运算

- **行为修正**：`VECTOR_NORM`、`INNER_PRODUCT`、`COSINE_DISTANCE`、`L1_DISTANCE`、
  `L2_DISTANCE` 和 `VECTOR_NORMALIZE` 在中间乘法或减法之前将 float 元素提升为 double。
  有限输入不再仅因中间 float 运算溢出或下溢而得到错误的无穷大、NaN 或零，
  结果的低位数字也可能发生变化。
- **迁移建议**：重放数据前，请检查阈值以及此前计算的向量指标或归一化向量。
  配置项、类型、模式和状态格式均不变。空输入和实际零向量的处理方式不变。
  未增加非有限输入的校验或清理策略；修正有限中间结果也可能影响与非有限元素混合时的结果。
  归一化输出元素仍为 float，随机投影运算不受影响。

### SQL ARRAY_MAX 和 ARRAY_MIN 精度

- **行为修正：整数和 DECIMAL 数组极值的精确比较**
  - **影响范围**：`seatunnel-transforms-v2`，使用 `engine = ZETA`（默认值）或
    `INTERNAL` 的 `Sql` 转换，适用于 Zeta、Flink 和 Spark 执行引擎。
  - **变更说明**：仅包含 Byte、Short、Integer、Long 和 BigDecimal 值的数组采用精确比较，
    包括整数和 DECIMAL 值混合的情况。例如，对 BIGINT 值
    `[9007199254740992, 9007199254740993]` 使用 `ARRAY_MAX`，现在选择 `9007199254740993`。
    Long 值 `1` 与 BigDecimal 值 `1.00000000000000000001` 不再被视为相等。
    只要包含 Float、Double 或其他 Number 子类型（包括 BigInteger），整个数组仍采用
    原有的 double 排序，可能损失精度。
  - **影响**：依赖舍入比较结果的作业可能选择不同的值。结果保留所选原始元素的类型和
    DECIMAL 小数位数，因此不同的结果也可能具有不同的原始小数位数。值相等时保留第一个
    元素。声明的输出类型、输入类型转换、null 处理和浮点排序规则保持不变。
  - **迁移指南**：不需要迁移配置或状态。请检查依赖旧舍入结果的下游预期值。

### Redis 认证

- Redis Source 和 Sink 现在会在 `SINGLE` 和 `CLUSTER` 模式下以非空白的 `user` 指定的用户认证。
  此前，`SINGLE` 模式先使用仅密码认证，再执行 `ACL SETUSER`；`CLUSTER` 模式忽略 `user`。
  连接初始化不再创建或修改 ACL 用户。
- 升级前，请创建目标 ACL 用户并授予所需的命令和键权限，包括初始化连接器所需的 `INFO`，
  `SINGLE` 模式所需的 `SELECT`，以及 `CLUSTER` 模式下拓扑发现所需的 `CLUSTER SLOTS`。
  将 `auth` 设置为该用户的密码。当 `user` 非空白时，省略密码或使用空字符串将发送空密码。
- 如需继续使用默认用户，请移除 `user`，并在需要密码时保留 `auth`。
  命名用户需要 Redis 6 或更新版本；未配置用户名的旧配置行为保持不变。

### Zeta SQL Transform：内置 AES_ENCRYPT / AES_DECRYPT

- **行为变更：AES_ENCRYPT / AES_DECRYPT 现为内置函数**
  - **影响范围**：`seatunnel-transforms-v2`（Zeta SQL transform）。
  - **变更说明**：`AES_ENCRYPT(value, key[, iv])` 与 `AES_DECRYPT(value, key[, iv])` 现为内置 Zeta SQL 函数，且分发顺序在用户注册的 `ZetaUDF` 之前。使用 `AES/CBC/PKCS5Padding`，输出 Base64；未显式提供 IV 时生成随机 IV 并拼接到密文头部，故 `AES_DECRYPT` 无需显式 IV 即可恢复。
  - **影响**：若作业此前注册了名为 `AES_ENCRYPT` 或 `AES_DECRYPT` 的自定义 `ZetaUDF`（此前缺少内置函数时的变通做法），升级后将静默改用此内置实现而非 UDF。若该 UDF 使用了不同的密钥派生、IV 处理或输出编码，则已由 UDF 写入的密文可能无法解密（或在 CBC 填充校验以约 1/256 概率碰巧通过时解出垃圾）。
  - **迁移指南**：重命名已有 UDF，或迁移到内置函数。如需与 `FieldEncrypt` 的 `AesCbcEncryptor` 保持线兼容，请使用带 `base64:` 前缀的密钥（裸密钥会按口令经 SHA-256 派生，**不**与 `FieldEncrypt` 互通）。完整契约见 [SQL 函数](../../transforms/sql-functions.md)。

### Zeta SQL Transform：内置 UNIX_TIMESTAMP

- **行为变更：UNIX_TIMESTAMP 现为内置函数**
  - **影响范围**：`seatunnel-transforms-v2`（Zeta SQL transform）。
  - **变更说明**：`UNIX_TIMESTAMP()` / `UNIX_TIMESTAMP(string[, pattern])` / `UNIX_TIMESTAMP(dateTime)` 现为内置 Zeta SQL 函数，分发顺序在用户注册的 `ZetaUDF` 之前，输出类型解析为 `BIGINT`（`BasicType.LONG_TYPE`）。
  - **影响**：若作业此前注册了名为 `UNIX_TIMESTAMP` 的自定义 `ZetaUDF`（此前缺少内置函数时的变通做法），升级后将静默改用此内置实现而非 UDF。声明的输出类型现在被强制为 `BIGINT`，无视该 UDF 的 `resultType` 返回值，若 UDF 返回不同类型，可能破坏下游 sink 的 schema。
  - **迁移指南**：重命名已有 UDF，或迁移到内置函数。完整契约见 [SQL 函数](../../transforms/sql-functions.md)。

### Zeta SQL Transform：FROM_UNIXTIME 与 UNIX_TIMESTAMP 文本 pattern 使用英语 locale

- **行为变更：文本 pattern 字母现在按英语解释，不受 worker JVM locale 影响**
  - **影响范围**：`seatunnel-transforms-v2`（Zeta SQL transform）。
  - **变更说明**：`getFormatter` 是 `FROM_UNIXTIME`（格式化路径）和 `UNIX_TIMESTAMP`（解析路径）共用的 `DateTimeFormatter` 工厂，现在向 `DateTimeFormatter.ofPattern` 传入 `Locale.ENGLISH`。此前捕获的是 JVM 默认 FORMAT locale，导致文本 pattern 字母（如 `MMM` 月份名、`EEE` 星期、`a` 上下午）按 worker 语言渲染或解析。
  - **影响**：在非英语 worker 上（如 `de-DE`），`FROM_UNIXTIME(epoch, 'dd MMM yyyy')` 此前输出 `23 Okt 2026`，现在输出 `23 Oct 2026`；`UNIX_TIMESTAMP('23 Oct 2026', 'dd MMM yyyy')` 此前返回 `NULL`（解析失败），现在返回正确的 epoch 值。英语 locale 的 worker 不受影响。此变更与 `DAYNAME` 和 `MONTHNAME` 一致，后者已通过 `DateFormatSymbols.getInstance(Locale.ENGLISH)` 固定英语。
  - **迁移指南**：无需操作即可保证正确性——文本 pattern 按英语解释始终是预期行为。若下游消费方依赖 `FROM_UNIXTIME` 输出中的本地化月份或星期名称，需更新为预期英语名称。完整 pattern 参考见 [SQL 函数](../../transforms/sql-functions.md)。

### RabbitMQ Connector

- **破坏性变更：`amqps://` 连接现在会校验 Broker 证书**
  - **影响范围**：`seatunnel-connectors-v2/connector-rabbitmq`
  - **变更说明**：此前使用 `amqps://` 的 `url`/`uri` 建立连接时，会隐式启用“信任所有证书”的
    TrustManager 且不校验主机名。现在 `amqps://` 连接会强制校验证书，与 `ssl = true` 的
    host/port 路径行为保持一致。
  - **影响**：使用自签名或私有 CA 证书的 Broker，升级后通过 `amqps://` 建立的连接将失败。
  - **迁移指南**：将 Broker 证书（或私有 CA 证书链）导入 SeaTunnel 运行时的 JVM 信任库，或改用
    `host`/`port` + `ssl = true` 配置并正确设置信任库。

### FakeSource (connector-fake)

- 声明式选项约束现在在工厂校验阶段即强制生效，而不再静默放行、直到运行时才失败。受影响选项：`split.num`、
  `vector.dimension` 和 `binary.vector.dimension` 必须 > 0；`row.num`、`split.read-interval`、`map.size`、
  `array.size`、`bytes.length` 和 `string.length` 必须 >= 0；`tinyint.min/max`、`smallint.min/max`、
  `int.min/max`、`bigint.min/max`、`float.min/max`、`double.min/max` 和 `vector.float.min/max`
  必须满足 `min <= max`。注意 `row.num = 0`（空 Source）仍然有效。此前设置了无效值且成功运行的现有作业，
  将在启动时快速抛出校验错误并失败。
- FakeSource 现在会在生成数据前拒绝 `tinyint.template`（`[-128, 127]`）和 `smallint.template`（`[-32768, 32767]`）中的 `null` 或越界值。
  在 `template` 模式下，空列表 `[]` 也会触发校验异常。显式指定或默认使用 `range` 模式时，空列表仍按配置的范围生成数据。
  升级时，请移除模板并使用 `range` 模式，或提供非空整数列表，确保每个值都在对应的闭区间内。

### SQL 数值条件的精度

- **行为变更：精确数值操作数不再通过 `double` 进行比较**
  - **影响范围**：`seatunnel-transforms-v2`，`Sql` 转换（`ZETA` 和 `INTERNAL`）。
  - **变更说明**：当求值后的两个操作数均为整型或 `DECIMAL` 时，比较及 `IN`/`NOT IN` 判断保留精度，
    包括搜索式和简单式 `CASE` 表达式中的比较。例如，`BIGINT` 值 `9007199254740993`
    不再等于整数字面量 `9007199254740992`。
  - **影响**：过滤条件可能选择不同的行，`CASE` 表达式也可能选择不同的分支。
    涉及 `FLOAT` 或 `DOUBLE` 的比较保持原有行为。包含小数点的字面量仍求值为 `DOUBLE`，
    一元负号会保留 `DECIMAL` 精度，`-decimal_col` 和 `-CAST('...' AS DECIMAL(p, s))` 均如此。
    每个 `IN` 元素独立选择精确或浮点比较，
    因此混用精确类型和浮点类型时，仍可能匹配不同的大数值，且等号不保证传递性。
  - **迁移指南**：请检查相关条件和 `CASE` 表达式，并核对、修正依赖此前舍入比较结果的已写入数据。
    如需精确的小数常量，请使用带引号的字符串并保留足够的小数位，例如
    `CAST('-123456789012345678.99' AS DECIMAL(38, 2))` 或
    `-CAST('123456789012345678.99' AS DECIMAL(38, 2))`。
    CAST 减少小数位时，所有来源类型都按四舍五入（远离零方向）舍入（见上文
    “SQL Transform：DECIMAL 舍入、精度校验与指数上限”），
    因此在 CAST 之前或之后取负结果相同；`FLOAT`/`DOUBLE` 输入无法恢复浮点求值时已丢失的精度。
    示例与限制见[数值比较](../../transforms/sql.md#数值比较)。无需更改配置、输出结构或状态格式。

### SQL Transform：涉及 NULL 的条件遵循标准 SQL

- **影响范围**：`seatunnel-transforms-v2`，`Sql` 转换（`ZETA` 和 `INTERNAL`）。
- **变更说明**：只有一侧为 NULL 时，`<>` 和 `!=` 不再保留该行。列表中包含 NULL 时，`NOT IN` 不再保留该行，`IN` 也不再将 NULL 与列表中的 NULL 视为匹配。这些比较在标准 SQL 中的结果是未知。
- **影响**：`WHERE` 保留的行可能减少，`CASE WHEN`、`IF` 和 `MULTI_IF` 可能选择另一个分支。例如，`WHERE status <> 'deleted'` 不再返回 `status` 为 NULL 的行。
- **迁移指南**：如需保留这些行，请添加 `OR status IS NULL`。请从 `NOT IN` 列表中移除 NULL。参见[条件中的 NULL](../../transforms/sql.md#条件中的-null)。无需修改配置。

### DataValidator 数组长度

`LENGTH` 规则现在计算数组元素个数，而非数组的 Java 标识字符串长度。
因此，包含数组的行可能得到与此前不同的验证结果。请检查曾为适应旧行为而调整的数组长度限制，
并在重放数据前核对此前被跳过或路由到错误表的数据。
字符串、集合、二进制值和空值的处理保持不变，无需迁移配置或状态格式。

### Zeta REST 分页参数校验

- **行为变更：分页接口开始校验 `page` 与 `rows`**
  - **影响范围**：`seatunnel-engine-server`，REST 接口 `GET /finished-jobs/:state`、`GET /running-jobs` 与 `GET /running-jobs/summary`。后两者由同一个 `RunningJobsServlet` 实例提供服务，因此都会受到该校验。
  - **变更说明**：这些接口现在会拒绝非整数或不大于 0 的 `page` 与 `rows`，并拒绝起始偏移量会超出 32 位整数范围的分页请求。此前 `rows=0` 会被接受并返回空页，负数 `rows` 会引发内部错误，而足够大的 `page` 与 `rows` 组合可能溢出为一个较小的正偏移量，从而静默返回错误的页。
  - **影响**：依赖 `rows=0` 返回空页的请求现在会收到 `400`，错误信息中会指明具体参数。传入合法正整数的调用方不受影响。响应结构、`{"data": [...], "total": n}` 包装格式，以及起始位置恰好等于 `total` 时仍返回空页的行为，均保持不变。

### MySQL-CDC：可空唯一键列中的 NULL 按 NULL 输出

- **行为变更：对于没有主键的表，MySQL-CDC 对可空唯一键列输出 NULL，而不是类型默认值**
  - **影响组件**：`seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql`
  - **描述**：对于没有主键的表，MySQL DDL 解析器（Debezium 1.9.8）会把第一个唯一键提升为主键，并把其中的列标记为 NOT NULL，尽管数据库允许这些列为 NULL。这些列中的 NULL 值在快照阶段和 binlog 阶段会被输出为类型默认值（例如 `0`、`''` 或纪元时间），在 binlog 中出现 `ALTER TABLE ... ADD UNIQUE KEY` 或 `CREATE UNIQUE INDEX` 等 DDL 之后也是如此。现在这些列保持声明时的可空性，NULL 按 NULL 输出。真正的主键列不受影响。这一变更依赖于可空列不再被用作快照分片列（见“CDC：可空列不再用作快照分片列”）：否则在 `exactly_once = true` 时，分片列中的 NULL 会导致分片范围检查失败。
  - **影响**：Sink 现在会在原来收到类型默认值的位置收到 NULL。如果 Sink 列声明为 `NOT NULL`，或 Sink 的 `primary_keys` 包含这样的列，这些行可能会被拒绝。
  - **迁移指南**：将受影响的 Sink 列改为可空，并且不要使用可空列作为 Sink 主键。如果作业从一个已经保存了此类表结构的 checkpoint 恢复（该表在 binlog 中出现过 DDL 之后保存），该表会保持旧行为，直到作业不使用该 checkpoint 重新启动。

### 连接器变更

- **破坏性变更：Doris Source 选项 `doris.request.retriesdoris.deserialize.queue.size` 更名为 `doris.deserialize.queue.size`**
  - **影响范围**：`seatunnel-connectors-v2/connector-doris`（`DorisSourceOptions.DORIS_DESERIALIZE_QUEUE_SIZE`）
  - **变更说明**：异步 Arrow 反序列化队列大小选项的 key 自 #7895 引入时就带有笔误：key 被意外拼接成了 `doris.request.retriesdoris.deserialize.queue.size`，把前一个选项的名称（`doris.request.retries`）粘到了本意使用的 key（`doris.deserialize.queue.size`）上。现在该选项 key 修正为 `doris.deserialize.queue.size`。默认值（`64`）和选项行为均无变化。
  - **影响**：显式配置了旧的错误 key `doris.request.retriesdoris.deserialize.queue.size` 的作业将不再读取到该配置，连接器会回退为默认队列大小 `64`。旧 key 是拼接笔误，基本只能从文档复制得到，因此绝大多数用户不受影响。
  - **迁移指南**：如果您曾显式调优过该选项，请把 source 配置中的 key 重命名为 `doris.deserialize.queue.size`。

- **行为变更：HTTP Sink 写入失败现在会使任务失败，而不再被静默丢弃**
  - **影响范围**：`seatunnel-connectors-v2/connector-http/connector-http-base`
  - **变更说明**：此前 `HttpSinkWriter.doHttpRequest` 对非 200 的 HTTP 响应和任何请求异常（网络错误、超时、序列化错误）都只记录 `error` 日志后正常返回，导致失败的行/批次被静默丢弃，而作业继续运行、checkpoint 正常完成。现在这两种情况都会抛出 `HttpConnectorException`（`REQUEST_FAILED`），失败会传播到引擎并使任务/作业失败。
  - **影响**：下游 HTTP 端点偶发返回非 200 或偶发不可达的作业，此前会带着静默丢数据继续运行；升级后会在第一次写入失败时大声失败。该连接器仍没有内置重试或死信机制，重新提交失败的作业可能重复投递失败前已成功的行——请确保接收端能够容忍重试/重启时的重复投递。
  - **迁移指南**：无需更改配置。如果您的端点在正常业务中就会返回非 200 响应，请在 Sink 之前的环节处理这些响应，或在升级前引入外部重试机制。

### 转换变更

- **行为变更：每个 `table_transform` 条目都会在提交时校验**
  - **影响范围**：所有支持 `table_transform` 的转换：`Copy`、`Calcite`、`DataValidator`、`DefineSinkType`、`DynamicCompile`、`FieldEncrypt`、`FieldMapper`、`Filter`、`FilterRowKind`、`JsonPath`、`Metadata`、`Python`、`RegexExtract`、`Replace`、`Sql`、`Split`、`TableMerge` 和 `TextChunk`。
  - **变更说明**：此前缺少 `table_path` 或 `table_path` 为空的条目会被静默过滤掉，条目被忽略但作业仍会运行；条目也不会在提交时按其单表规则校验，问题要到处理数据时才暴露。现在提交作业前就会校验：每个条目都必须用非空的 `table_path` 选中目标表，并且是该转换的完整单表规则；转换级规则要么不配置，要么配置完整。
  - **影响**：带残留条目的配置（例如 `table_transform = [{ field_rules = [...] }]` 缺少 `table_path`）以前可以提交，现在会在提交时报错 `Each 'table_transform' entry must select its table with a non-blank 'table_path'`；条目缺少必填选项时报错 `Invalid 'table_transform' entry for table [...]`。单表作业（没有 `table_transform`）不受影响。
  - **迁移指南**：为每个条目补上 `table_path`，并按该转换的单表配置补全条目。不再使用的条目也可以直接删除，因为只配置 `table_transform` 的写法是合法的。
- **[BREAKING]** Assert Sink：`column_rule` 里的 `sink_type` 现在会和实际列类型比较。此前会被忽略，所以声明不一致的作业会失败，不声明则仍不校验；升级时删掉该字段或改成实际类型。

### 格式变更

- **CSV Source 对缺失字段和已配置的 null 值应用默认值**：配置了 `schema.columns[].defaultValue` 时，
  如果文件表头缺少该列，或字段值与 `null_format` 匹配，读取结果现在使用默认值而不是 null。
  未配置默认值的作业保持不变；空字段仍为 null，除非它与 `null_format` 匹配。
  如果下游逻辑原本依赖“配置了默认值但仍输出 null”的行为，升级前请移除 Source Schema 中的该默认值。
  配置的默认值现在会在创建 CSV 读取器时转换为列类型。无法转换的默认值（例如 TIMESTAMP 列的
  `CURRENT_TIMESTAMP`）现在会在创建读取器时导致作业失败，而不是被忽略，即使没有字段需要使用该默认值。
  默认值必须是字面量，不能是 SQL 表达式。升级前请修正或移除无效的默认值。

- **破坏性变更：JSON 数值字段的序列化改为按运行时实际类型处理**
  - **影响范围**：`seatunnel-formats/seatunnel-format-json`（`RowToJsonConverters`）--影响所有以 JSON 格式序列化行的连接器（例如 Kafka、RabbitMQ、Pulsar 及文件 JSON Sink）。
  - **变更说明**：以前，目录 Schema 中声明为数值类型（`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`FLOAT`、`DOUBLE`、`DECIMAL`）的字段，序列化时会把运行时值强制转换为声明类型对应的 Java 类型（例如 `BIGINT` 直接 `(long) value`）。在多表作业（例如多表 CDC 作业写 JSON 到 RabbitMQ/Kafka）中，多张表共享同一份目录 Schema 但物理列类型不一致时，`String` 或 `BigDecimal` 运行时值会抛出原始 `ClassCastException` 并导致作业失败。现在数值字段按运行时实际类型序列化：任意数值包装类型（`Byte`、`Short`、`Integer`、`Long`、`Float`、`Double`、`BigInteger`、`BigDecimal`）输出为对应的 JSON 数字；可解析为数字的字符串会解析成 JSON 数字，无法解析的文本则输出为 JSON 字符串；声明为 `DECIMAL` 的字段遇到 `Float`/`Double` 运行时值时，通过 `BigDecimal.valueOf` 序列化以避免浮点表示误差。
  - **影响**：以前因 `ClassCastException` 崩溃的异构数值现在可以正常序列化，输出的 JSON 数值形态跟随运行时值而非声明的列类型（`BIGINT` 列中的 `String` 或 `BigDecimal` 值会保留其精确数值）。既不能表示为数字、也无法从文本解析的运行时值（例如 `byte[]`、`Map`、`LocalDateTime`）将以类型化的 `SeaTunnelJsonFormatException`（`UNSUPPORTED_DATA_TYPE`）快速失败，替代原来的原始 `ClassCastException`。假定 JSON 数值形态始终与声明列类型一致的下游消费方需要重新评估。(#11415)

- **行为变更：JSON 反序列化保留嵌套在数组中的 `DECIMAL` 精度**
  - **影响范围**：`seatunnel-formats/seatunnel-format-json`（`JsonDeserializationSchema`）--影响所有以 JSON 格式读取行的连接器（例如 Kafka、RabbitMQ、Pulsar 及文件 JSON Source）。
  - **变更说明**：判断是否需要把文档中的数字按 `BigDecimal` 解析时，此前不会发现声明在 `ARRAY` 中的 `DECIMAL`（例如 `ARRAY<DECIMAL>`、`ARRAY<ARRAY<DECIMAL>>` 或 `ARRAY<ROW<DECIMAL>>`），因为数组不是复合类型。其元素会先按 `double` 解析，随后才转换为 `DECIMAL`，因此会丢失 `double` 精度之外的各位数字，而同一 Schema 中的标量 `DECIMAL` 列却能保留。现在嵌套在数组中的 `DECIMAL` 与标量 `DECIMAL` 一样保留数值精度。选项、默认值和行结构均未变化。
  - **影响**：声明为 `DECIMAL` 的数组元素不再被舍入到约 17 位有效数字。由于底层的 mapper 设置作用于整个文档，在声明了数组内 `DECIMAL` 的 Schema 中，赋给 `STRING` 字段的裸数字现在会保留全部数位（`3.14159265358979323846`，此前为 `3.141592653589793`）。作为文本赋给 `STRING` 字段的 JSON 对象或数组同理：容器会按十进制值重新生成文本，其中的浮点数可能保留更多位数或改用指数表示（`1e-10` 会变为 `1E-10`），而同一对象或数组内以引号包裹的数字仍保持原始文本。带引号的 JSON 字符串以及不含任何 `DECIMAL` 的 Schema 不受影响。 (#12871)
  - **迁移指南**：如果下游环节会比较这类数值的文本，请按精确数位重新评估这些比较逻辑，或让来源为承载裸数字的 `STRING` 列提供带引号的 JSON 字符串。存放在 `STRING` 列中的 JSON 对象或数组也属于同一类：请先核对它们序列化后的文本（数位与指数写法）再依赖该文本，或让来源以带引号的 JSON 字符串提供这些值。`DECIMAL` 列无需修改配置即可保留声明的数值精度。

### 引擎行为变更

- **行为变更：来源作业尚未结束时，REST 恢复请求会被拒绝**
  - **受影响组件**：`seatunnel-engine-server`，REST v2 `POST /submit-job`、`POST /submit-job/upload` 和
    `POST /submit-jobs`，包括显式 `restoreMode=CHECKPOINT|SAVEPOINT` 和旧版
    `isStartWithSavePoint=true` 的 savepoint 恢复请求。
  - **说明**：提交时会在 Master 上查询来源作业状态。已知来源仍处于 `RUNNING`、`DOING_SAVEPOINT`、
    `CANCELING` 等未结束状态时，返回 HTTP `400`。未知来源 ID 仍按原流程查找 checkpoint，非数字来源 ID
    则返回 HTTP `400`。原有请求格式继续支持：savepoint 恢复省略 `restoreSourceJobId` 时仍可使用
    `jobId` 作为来源，包括使用旧版参数的请求。
  - **影响**：针对仍在运行的作业提交恢复请求的脚本或客户端，现在会收到 `400` 而不是一个新作业。从已完成、
    失败、已取消或 savepoint 停止的作业恢复的行为与之前一致。
  - **迁移指南**：先停止来源作业，例如通过 `POST /stop-job`（savepoint 恢复使用 `isStopWithSavePoint: true`，
    checkpoint 恢复使用普通停止），等待作业进入结束状态后再重试恢复请求。(#13008)

- **文件型 IMap 存储：启动时自动重映射 WAL 文件中的旧版作业模型类名**
  - **受影响组件**：`seatunnel-engine/seatunnel-engine-storage/imap-storage-plugins/imap-storage-file`
  - **描述**：SeaTunnel 3.0 将作业状态模型类（`JobStatus`、`JobResult`、`JobStatusData`）从 `org.apache.seatunnel.engine.core.job.*` 迁移到了 `org.apache.seatunnel.engine.common.job.*`（#9689）。迁移之前版本写入的 WAL 文件仍记录旧的完整类名，在当前发行版上回放会抛出 `ClassNotFoundException`。文件型 IMap 存储现在在读取 WAL 条目时会自动将这三个旧类名重写到当前位置，无需任何配置变更。
  - **影响**：使用文件型 IMap 持久化的集群可以跨 #9689 迁移直接升级重启，无需手工修改 WAL 数据。写入不受影响：新的 WAL 条目始终记录当前类名。注意该重写是单向的：当前发行版写出的 WAL 文件中的类名无法被旧版本解析，因此在写出新 WAL 条目后回滚降级集群时，需要删除或手工改写已持久化的 WAL 数据。(#11781)

- **行为变更：REST 日志内容接口默认最多返回 64 MB**
  - **受影响组件**：`seatunnel-engine-server`，REST v2 接口 `GET /logs/:file`、`GET /log/:file`，
    以及对应的 REST v1 接口 `GET /hazelcast/rest/maps/logs/:file`、`GET /hazelcast/rest/maps/log/:file`。
  - **说明**：这些接口原本会把整个日志文件读入内存，且会在堆上生成两份副本，因此对长时间运行的流作业
    发起一次日志请求就可能耗尽节点内存。新增的 `seatunnel.engine.http.log-response-max-size-mb`
    选项限制单次读取的大小，默认值为 `64`。超过该限制的文件只返回末尾 `log-response-max-size-mb`
    的 UTF-8 内容，尽量从完整行开始；超长单行则保留部分末尾内容。响应开头的提示写明实际保留的字节数和文件大小快照。
  - **影响**：升级后未修改 `seatunnel.yaml` 的集群，对超过 64 MB 的日志文件将只得到末尾内容，
    HTTP 状态码仍为 `200`。所有通过这些接口归档日志的用法——例如
    `curl .../logs/<job-id> > job.log`，或 `docs/zh/engines/zeta/log-analysis-with-ai.md`
    中的日志分析流程——在不调高限制的情况下都只会保存到部分内容。第一行的截断提示可以用来识别
    响应是否完整。
  - **迁移指南**：在 `seatunnel.engine.http` 下设置
    `log-response-max-size-mb: 0` 可恢复此前的不限制读取，也可以把它调高到
    足以覆盖需要收集的日志大小。建议保留默认值，因为不限制读取意味着多 GB 的日志需要完整放进节点堆内存。

- **行为变化：引擎启动阶段的部分日志输出发生变化**
  - **影响组件**：`seatunnel-engine-server`（`SeaTunnelServer`、`AbstractResourceManager`、
    `StandaloneResourceManager`）；仅影响基于日志的监控。
  - **描述**：`SeaTunnel server start...`、`Init ResourceManager` 和 `initWorker... ` 这三行日志不再
    输出；Worker 同步改为 `Synchronizing existing worker profiles`，standalone 资源管理器输出
    `Init standalone ResourceManager`。
  - **影响**：按旧文案匹配的告警或日志解析不再命中；运行时行为和集群生命周期不变。
  - **迁移指南**：改为匹配新文案，或按前后生命周期事件判断，而不要匹配具体字符串。

### 依赖升级

### HTTP Source：二进制 POST 请求参数

- 当 `format = binary`、`method = POST` 且 `keep_params_as_form = false` 时，`params` 现在会作为 URL 查询参数发送，与 text/JSON 请求保持一致。此前，设置 `body` 时这些参数会丢失，未设置 `body` 时则会被作为表单字段发送。
- 如果接口依赖原先的表单提交行为，请显式设置 `keep_params_as_form = true`。配置项名称和默认值均未改变。
- 当 `keep_params_as_form = true` 且表单 `Content-Type` 带有参数（例如 `application/x-www-form-urlencoded; charset=UTF-8`）时，合并后的请求体 map 此前被序列化为 JSON，现在改为使用声明的字符集发送 URL 编码的表单字段，未声明字符集时使用 UTF-8。该变化影响返回 text/JSON 和 binary 响应的 POST 请求。
- 如果接口需要原始 JSON 请求体，请设置 `Content-Type = application/json` 和 `keep_params_as_form = false`，并在 `body` 中提供预期的 JSON。此前从 `params` 合并的字段需要直接写入该 JSON 请求体，因为此时 `params` 会作为 URL 查询参数发送。

### HTTP 二进制分片大小校验

`format = binary` 的 `Http` Source 要求 `binary_chunk_size` 在 `1` 到
`2147483647` 字节之间。此前非正数或溢出值可能被接收，随后读取失败或静默输出零字节；
现在会在初始化时明确报错。请改为适合 Worker 堆内存的正数，或删除该配置以使用保持不变的
10 MiB 默认值。此校验不影响 text/JSON Source 或缓冲式二进制收集器 API。


## 3.0.0

### MySQL CDC Schema-Change 解析

- **行为变更：向上传播 DDL 解析监听器错误**
  - **影响范围**：`connector-cdc-mysql`
  - **变更说明**：处理已解析 DDL 时发生的错误不再被吞掉并当作无操作处理，而是作为解析失败向上抛出，避免 CDC 作业静默跳过 schema 变更。
  - **影响**：某些过去在内部解析器或监听器出错后被忽略的 DDL，升级后可能导致作业失败。请检查源端 DDL，修改为连接器支持的语法后再重启作业。本变更不修改 checkpoint 或 savepoint 格式。

### JDBC Connector

- **破坏性变更：JDBC XA restore 改为基于 recovery 顺序证据并对缺口 fail-closed**
  - **影响范围**：`seatunnel-connectors-v2/connector-jdbc` sink 的 exactly-once XA 路径
  - **变更说明**：SeaTunnel 现在会在单次 aggregated-commit 或 restore 调用内消耗完 `max_commit_attempts`。恢复时，只会从 XA recovery scan 中第一个仍然存在的 checkpoint XID 开始，严格回放其后的 prepared 事务后缀。位于该边界之前、且在 recovery scan 中缺失的 XID，只有在后缀严格提交成功之后才会被视为已经完成；如果 recovery scan 中一个 checkpoint XID 都不存在，SeaTunnel 会把整个批次视为已经完成并跳过回放；只有在第一个 recovered checkpoint XID 之后又出现缺失 XID 时，restore 才会直接 fail-closed，而不是仅凭 `XAER_NOTA` 这类“事务不存在”结果去推断已经提交成功。
  - **影响**：以前依赖“XA 分支缺失即视为成功”的任务，在升级后如果 recovery scan 里仍然能看到后续 checkpoint XID、但中间出现缺口，可能会在恢复阶段收到明确的 XA restore 错误。另外，`max_commit_attempts` 现在会在一次 restore/commit 调用内耗尽，而不是分散到多次任务重启中。
  - **迁移指南**：升级前请先检查资源管理器中是否还残留 prepared XA 事务，例如 MySQL 可使用 `XA RECOVER`，PostgreSQL 可检查 `pg_prepared_xacts`。如果升级后 restore 因为“后面仍有 checkpoint XID，但中间出现缺失 XID”而进入 fail-closed，请重点确认缺失 XID 是否被回滚、超时过期，或被外部清理，再决定后续恢复操作。XA recovery 无法区分 SeaTunnel 已提交的 XID 与被外部清理者回滚或删除的 XID。因此，位于 recovered 后缀之前的缺失 XID，或全部 XID 缺失的批次，会被推断为已经完成；在相关作业可能恢复时，不要对 SeaTunnel 所属的 prepared XA 分支执行外部清理，任何清理操作都应与作业恢复流程协调。

- **破坏性变更：带时区的时间戳列映射为 `TIMESTAMP_TZ` 类型**
  - **影响范围**：`seatunnel-connectors-v2/connector-jdbc`、`seatunnel-connectors-v2/connector-iceberg`、`seatunnel-connectors-v2/connector-cdc-base`、`seatunnel-connectors-v2/connector-cdc-tidb`、`seatunnel-connectors-v2/connector-starrocks`、`seatunnel-connectors-v2/connector-hudi`、`seatunnel-connectors-v2/connector-snowflake`（通过 JDBC 方言）
  - **变更说明**：以前，JDBC Source 将无时区（如 MySQL `DATETIME`）和带时区（如 MySQL `TIMESTAMP`）的时间戳列都映射为 SeaTunnel 内部的 `TIMESTAMP` 类型。现在，带时区的列（如 MySQL `TIMESTAMP`、PostgreSQL `timestamptz`、Oracle `TIMESTAMP WITH LOCAL TIME ZONE`、SQL Server `datetimeoffset`、Snowflake `TIMESTAMP_LTZ/TZ` 等）被显式映射为 `TIMESTAMP_TZ`。这确保了在写入 Iceberg 等格式时，时区语义得到准确保留（在 Iceberg 中 `TIMESTAMP` 存为无时区的 `timestamp`，`TIMESTAMP_TZ` 存为带时区的 `timestamptz`）。
  - **影响**：如果您的下游 Sink 依赖接收 `TIMESTAMP` 类型且不支持 `TIMESTAMP_TZ`，您可能会遇到类型不匹配错误。对于 Iceberg 用户，这意味着以前作为 `timestamp`（无时区）写入的列现在可能会作为 `timestamptz`（带时区）写入，从而改变表结构。您可能需要在 SQL Transform 中转换该列或更新您的 Sink 配置。(#10685)
  - **各连接器具体行为变更**：
    - **Snowflake**：`TIMESTAMP_LTZ` 和 `TIMESTAMP_TZ` 列现在映射为 `OFFSET_DATE_TIME_TYPE`（`TIMESTAMP_TZ`），而不是原来的 `LOCAL_DATE_TIME_TYPE`。这同时影响 Snowflake 的 Source 和 Sink 路径。
    - **StarRocks**：写入 StarRocks Sink 的 `TIMESTAMP_TZ` 值以 `DATETIME`（仅保留时钟时间，时区偏移量丢失）形式存储，这是由于 StarRocks 不支持原生带时区的日期时间类型。
    - **Hudi**：`TIMESTAMP_TZ` 现在映射为 Avro `timestampMillis`（UTC 纪元时间）。如果 Hudi 表不支持 Schema Evolution，以旧 Schema 写入的现有表可能需要重新创建。
    - **CDC（基于 Debezium，TiDB）**：CDC 连接器现在可以正确处理 Debezium 反序列化层中的 `TIMESTAMP_TZ` 类型。以前，`TIMESTAMP_TZ` 不受支持，会抛出 `UnsupportedOperationException`。现在，在 CDC 管道中使用带时区列的用户可以正常使用。
    - **Iceberg（已有表）**：在本 PR 之前，SeaTunnel 的 `TIMESTAMP` 类型错误地以带时区（`withZone()`）的形式写入 Iceberg。本 PR 之后，`TIMESTAMP` 写为不带时区（`withoutZone()`），而 Iceberg `withZone()` 列读取时返回 `TIMESTAMP_TZ`。**升级影响**：如果您的 Iceberg 表是由旧版 SeaTunnel 创建的，其时间戳列以 `withZone()` 形式存储。升级后，SeaTunnel 会将其读取为 `TIMESTAMP_TZ` 而非 `TIMESTAMP`，下游 Sink 或 Transform 若期望 `TIMESTAMP` 类型可能遇到类型不匹配错误。**迁移方案**：重新创建受影响的 Iceberg 表，或在管道配置中使用 SQL Transform 将 `TIMESTAMP_TZ` 转换回 `TIMESTAMP`。
    - **TIMESTAMP_TZ 写入约定**：SeaTunnel 根据 Sink 格式的表达能力，对 `TIMESTAMP_TZ` 采用两级序列化约定：
      - **不支持原生时区类型的 DB 列类型 Sink（Doris、StarRocks、Xugu）**：丢弃时区偏移，保留时钟时间（wall-clock）。例如，`2024-01-01T03:00:00+09:00` 将存储为 `2024-01-01 03:00:00`。这是有损操作——仅凭存储值无法还原原始 UTC 时刻。
      - **基于字符串/文本的 Sink（Text 文件、Kafka、Pulsar、RocketMQ、RabbitMQ、Redis 等）**：保留完整的 ISO 8601 偏移（例如 `"2024-01-01T03:00:00+09:00"`）。这些格式可以用字符串表示时区偏移，不会丢失信息。如果需要在这类 Sink 中使用 wall-clock 行为，请在写入前通过 SQL Transform 将 `TIMESTAMP_TZ` 转换为 `TIMESTAMP`。
    - **Xugu TIMESTAMP_TZ（有损写入）**：Xugu `TIMESTAMP WITH TIME ZONE` 列在类型层面暴露为 `TIMESTAMP_TZ`，但由于 Xugu JDBC 驱动批量执行缺陷（[E19138]），实际写入时会丢弃时区偏移，仅存储时钟时间。首次写入时会输出 WARN 日志。

### API 变更

- **破坏性变更：运行期日志级别接口拒绝无法识别的级别**
  - **影响范围**：SeaTunnel Engine REST API — `POST /hazelcast/rest/maps/log-level`
  - **变更说明**：该接口此前对任何请求都返回 `200` 和 `{"status":"SUCCESS"}`，包括无法识别的级别名（`DEBUGG`、`verbose`、不存在的级别、空值）。这类请求实际上什么都没有生效，并且无法识别的级别会以 `null` 传给 log4j2，而 `null` 并不是"保持不变"：它会清除该 logger 上显式设置的级别，于是 logger 静默回退到父级别，root logger 则回退到 `ERROR`。现在无法识别的级别、空级别以及缺少 `level` 参数都会返回 `400`，并在响应中列出有效级别；级别名仍然不区分大小写。
  - **影响**：只检查 HTTP 状态码的脚本和自动化流程，对于原本就没有生效的请求，会从 `200` 变为 `400`。能够正确识别级别的请求行为不变。
  - **升级指南**：请传入 log4j2 能识别的级别（`OFF`、`FATAL`、`ERROR`、`WARN`、`INFO`、`DEBUG`、`TRACE`、`ALL`，或配置中注册的自定义级别）。被拒绝请求的响应体会列出该节点接受的级别。

- **破坏性变更：`Condition.of(option, null)` 不再允许**
  - **影响范围**：`seatunnel-api` — `org.apache.seatunnel.api.configuration.util.Condition`
  - **变更说明**：`Condition` 构造器新增校验：二元字面量操作符（如 `EQUAL`、`NOT_EQUAL`、`GREATER_THAN` 等）的 `expectValue` 不能为 null。此前 `Condition.of(option, null)` 会被静默接受，现在会在构造时抛出 `IllegalArgumentException`。
  - **影响**：主仓库中没有任何生产代码使用 `Condition.of(option, null)`，实际影响为零。但如果自定义或第三方连接器代码依赖了这一用法，则需要修改。
  - **迁移指南**：如需检测某个 option 是否缺省或未配置，请使用 `Conditions.notBlank(option)`（针对字符串类型）或在 `OptionRule.Builder` 层面使用 `optional(...)` 来处理缺失情况，而不是将 `null` 作为期望值传入。

- **破坏性变更：`OptionValidationException` 消息格式变为结构化聚合**
  - **影响范围**：`seatunnel-api` — `org.apache.seatunnel.api.configuration.util.ConfigValidator`
  - **变更说明**：`ConfigValidator.validate(OptionRule)` 现在会收集所有结构性错误和值约束错误，一次性抛出包含结构化多行消息的 `OptionValidationException`，而非遇到第一个错误就失败。

  **变更前（快速失败，单条错误）**
  ```
  ErrorCode:[API-02], ErrorDescription:[Option item validate failed] - There are unconfigured options, the options('host') are required.
  ```

  **变更后（聚合、结构化）**
  ```
  ErrorCode:[API-02], ErrorDescription:[Option item validate failed] - Option validation failed (2 errors):
    [1] option: 'host'
        type: required
        constraint: required option is not configured
    [2] option: 'port'
        type: value
        constraint: 'port' >= 1
  ```
  - **影响**：通过子字符串匹配（如 `"are required"`）解析异常消息，或假定单行错误格式的代码需要更新。错误码（`API-02`）和代码前缀与消息体之间的 `" - "` 分隔符保持不变。
  - **迁移指南**：更新对 `OptionValidationException.getMessage()` 的字符串匹配逻辑以适配新的多行编号格式。可使用 `getRawMessage()` 获取不含 `ErrorCode` 前缀的消息体。

### 配置变更

- **破坏性变更：正式发布版本的连接器默认改为通过 HTTPS 直接下载**
  - **影响范围**：Linux 和 macOS 上的 `bin/install-plugin.sh`
  - **变更说明**：对于固定的正式发布版本，脚本现在默认从 Maven Central 通过 HTTPS 直接下载连接器，并使用仓库发布的 SHA-512 或 SHA-1 校验文件验证完整性。此前所有连接器都通过发行包内置的 Maven Wrapper 解析。
  - **影响**：如果现有环境依赖 Maven `settings.xml` 中配置的镜像、认证仓库、代理或自定义 TLS 策略，升级后使用默认命令安装正式版本连接器可能失败。
  - **迁移指南**：运行 `install-plugin.sh` 时设置 `SEATUNNEL_PLUGIN_DOWNLOAD_METHOD=maven`，即可保留原有的 Maven 解析行为。也可以通过 `SEATUNNEL_MAVEN_REPOSITORY` 指定一个发布连接器校验文件的 HTTPS Maven 兼容镜像。

- **破坏性变更：CatalogFactory 创建路径现在会校验 `optionRule()`**
  - **影响范围**：`seatunnel-api` — `FactoryUtil.createOptionalCatalog()`
  - **变更说明**：`FactoryUtil.createOptionalCatalog()` 方法现在在创建 catalog 实例之前会调用 `ConfigValidator.validate(catalogFactory.optionRule())` 进行校验。此前，catalog 创建路径不会对 catalog factory 的 option rules 执行任何校验。
  - **影响**：如果 catalog factory 的 `optionRule()` 将某些选项声明为 `required`，而传入 `createOptionalCatalog()` 的配置中这些选项并不总是存在，则会抛出 `OptionValidationException`。这主要影响通过 `JdbcCatalogUtils.findCatalog()` 触发的 JDBC 连接器路径。
  - **迁移指南**：如果您有自定义的 `CatalogFactory` 实现，请确保其 `optionRule()` 准确反映在运行时到达它的配置中，哪些选项是真正必填的，哪些是可选的。

### 连接器变更

- **破坏性变更：ORC 文件 Sink 保留嵌套 Struct 字段名的大小写**
  - **影响范围**：`seatunnel-connectors-v2/connector-file/connector-file-base`（所有共享 `OrcWriteStrategy` 的 File/HDFS/S3/OSS ORC Sink）
  - **变更说明**：此前，`OrcWriteStrategy.buildFieldWithRowType(...)` 在构建 ORC Schema 时，会将每个嵌套 `ROW`（struct）字段名强制转为小写，因此声明为 `MD5` 的嵌套字段在文件 footer 中被持久化为 `md5`。下游消费者按原始大小写名称读取该列时会得到 null/缺失值。本次移除了递归嵌套字段分支上的 `.toLowerCase()` 调用，嵌套 struct 字段名将按原始大小写写入文件 Schema。
  - **影响**：升级后由 SeaTunnel 写入的 ORC 文件，其 Schema footer 中的嵌套字段名保留原始大小写。已经适配旧行为的用户（例如使用 `orc.schema.evolution.case.sensitive=true` 的 ORC Reader、设置 `spark.sql.caseSensitive=true` 的 Spark、或预期读到 `md5` 而非 `MD5` 的下游管道）将面临相反的问题：读取新文件时出现空值或 Schema 不匹配。同一目录下混合旧版本（小写嵌套字段名）和新版本（原始大小写）的文件时，相同逻辑列对应的嵌套 Schema 形态不一致，大小写敏感的 Schema 合并无法调和。
  - **迁移指南**：
    - **混合版本目录**：将目录重新物化，使所有文件都由新版本写入；或将旧版本与新版本文件分别写入不同目录，独立读取。
    - **大小写敏感的下游**：在支持的情况下将 Reader 配置为大小写不敏感的 Schema Evolution，或在读取时重映射该列。
    - **仅大小写不同的同名兄弟字段**（例如同一 struct 中同时存在 `MD5` 和 `md5`）：现在可被表达；大小写不敏感的下游（如 Hive）可能将其视为歧义字段，如需保留请在源头消歧。

- **破坏性变更：Google Bigtable Source 的 `scan_row_limit` 变为每个 split 的上限**
  - **影响范围**：`seatunnel-connectors-v2/connector-google-bigtable`
  - **变更说明**：Enumerator 现在通过 `sampleRowKeys` 按 tablet 边界把表（或配置的 `start_rowkey` / `end_rowkey` 区间）切成多个 split。Reader 仍对每个 split 调用一次 `query.limit(...)`。此前 Source 始终只产生 1 个 split，因此 `scan_row_limit` 等价于整表行数上限。升级后，只要表有多个 tablet，即使 `parallelism = 1`（唯一 reader 会拿到全部 split），作业级上限约为 `scan_row_limit × split 数`。详见 [Google Bigtable Source](../../connectors/source/GoogleBigtable.md#scan_row_limit-int)。
  - **影响**：依赖 `scan_row_limit` 限制总输出量的存量作业（抽样、测试、成本控制、下游容量）在升级后、配置不变的情况下，可能读出远超以前的行数。
  - **迁移指南**：若仍需要整表级上限，请用 `start_rowkey` / `end_rowkey` 收窄扫描范围，或下调 `scan_row_limit`，使 `scan_row_limit × 预期 split 数` 不超过原预算。采样失败、无采样点或求交为空时仍会回退为单个 split，但这不是用来锁定旧语义的受支持方式。(#11876)
- **CDC Connector：已从捕获集合移除的表不再复用恢复状态**
  - **影响范围**：`seatunnel-connectors-v2/connector-cdc/connector-cdc-base` 及其构建的 CDC 连接器。
  - **变更说明**：CDC 任务从 checkpoint 或 savepoint 恢复时，SeaTunnel 现在会在分配恢复后的 split 前，按照当前捕获表集合过滤表级增量状态。已从任务捕获配置中移除的表，其状态不会再被复用；如果表发现不可用或返回空集合，为避免源数据库短暂异常时丢弃 checkpoint 元数据，SeaTunnel 会保持恢复状态不变。
  - **影响**：任务移除捕获表后再从旧 checkpoint 恢复时，不再尝试恢复这些已移除表的增量状态，从而避免陈旧表元数据导致恢复失败。该行为仅作用于 checkpoint/savepoint 恢复；新启动的任务不受影响。
  - **迁移指南**：无需修改配置。变更捕获表集合后恢复现有 CDC 任务前，请确认被移除的表确实不应继续参与该任务。

- **破坏性变更：Iceberg 连接器 — 不再自动继承源表主键**
  - **影响范围**：`seatunnel-connectors-v2/connector-iceberg`
  - **变更说明**：当未显式配置 `iceberg.table.primary-keys` 时，`SchemaUtils.toIcebergSchema()`
    以前会回退使用 CDC 源表的主键。这会静默地将 `identifier-field-ids` 设置到自动创建的 Iceberg
    表上，激活等值删除语义，导致 append-only CDC 管道中的 INSERT 数据静默丢失
    （详见 [#10747](https://github.com/apache/seatunnel/issues/10747)）。该回退行为已被移除。
  - **影响**：使用 `iceberg.table.upsert-mode-enabled=true` 但未显式配置
    `iceberg.table.primary-keys` 的任务，启动时将抛出 `IllegalArgumentException` 并快速失败。
    依赖隐式 PK 继承来实现 upsert 语义的任务，需要显式设置 `iceberg.table.primary-keys`。
  - **迁移指南**：
    - **Upsert 模式任务**：在 Iceberg sink 配置中添加
      `iceberg.table.primary-keys = "<主键列名>"`。
    - **Append-only CDC 任务**：无需任何操作 — 不配置 `iceberg.table.primary-keys`
      现在会正确使用纯 append writer，不会产生等值删除文件。
    - **已存在的 Iceberg 表**（Glue/Hive 元数据中已有 `identifier-field-ids`）在运行时不受影响；
      只有 sink 新建的表会改变行为。

- **破坏性变更：File 源连接器拒绝大于 `poi_excel_max_file_size`（默认 50 MB）的 POI 引擎 Excel 文件**
  - **影响范围**：`seatunnel-connectors-v2/connector-file`（LocalFile、HdfsFile、S3File、FtpFile、SftpFile、OssFile、OssJindoFile、ObsFile、CosFile）
  - **变更说明**：Apache POI 在读取任何行之前会将整个 Excel 工作簿完全加载到内存，对于较大的 `.xls`/`.xlsx` 文件可能导致 Zeta worker 严重 GC 压力甚至 OOM。新增 `poi_excel_max_file_size` 选项（默认 50 MB），POI 在构建工作簿之前会拒绝超过该限制的 Excel 文件。该校验同时覆盖普通 Excel 文件和归档（ZIP/TAR/TAR_GZ/GZ）中的 Excel 条目，且仅在 `excel_engine = POI`（默认值）时生效；流式读取的 `excel_engine = EasyExcel` 路径不受此限制。
  - **影响**：此前以 POI 引擎读取大于 50 MB Excel 文件的任务（虽然成功但伴随严重内存压力）现在会以 `FileConnectorException` 快速失败，而不再可能导致 worker OOM。
  - **迁移指南**：对于必须读取大 Excel 文件且 worker 内存充足的 POI 任务，可通过 `poi_excel_max_file_size = <字节数>` 调高限制；否则切换为 `excel_engine = EasyExcel`，该引擎惰性流式读取行，不受此限制约束。

- **破坏性变更：移除 Prometheus Sink 的 `flush_interval` 选项**
  - **受影响组件**：`seatunnel-connectors-v2/connector-prometheus`
  - **变更说明**：Prometheus Sink 不再启动自己的后台刷新线程，连接器级的 `flush_interval` 选项已被移除。定时刷新改为由引擎通过作业 `env` 中的 `sink.flush.interval` 驱动，**仅 Zeta 引擎支持**。
  - **影响**：
    - **Spark 和 Flink 会失去检查点之间的定时刷新。** 被移除的 `flush_interval` 调度器是连接器自己的线程，在所有引擎上都能工作；其替代者 `sink.flush.interval` 是 Zeta 引擎的能力，Spark 和 Flink 的 Sink 写入器上下文并未实现它，因此这两个引擎上没有周期性定时刷新。在 Spark 和 Flink 上，缓存会在达到 `batch_size`、检查点时（Sink 在 `prepareCommit()` 中刷新）以及写入器关闭时被刷新。因此缓存的采样点最多保留一个检查点间隔，而不会一直保存到作业停止；如需降低检查点之间的延迟，请相应调整 `batch_size`。
    - 只有在使用 `--check` / `--dry-run=static` / `--dry-run=connect` 校验配置时（会执行 `validateUnknownKeys`），`Prometheus` sink 中残留的 `flush_interval` 键才会被拒绝。直接提交的作业会静默忽略该残留键；连接器会在每个 Sink 写入器启动时各打印一次告警作为替代提示（因此并行度为 N、多表或多副本的作业会多次打印）。
  - **迁移指南**：从 `Prometheus` sink 中移除 `flush_interval`。如需在 Zeta 上继续使用定时刷新，请在作业 `env` 中设置 `sink.flush.interval`（毫秒）。在 Spark 和 Flink 上，缓存会在每个检查点被刷新；如需降低检查点之间的延迟，请调整 `batch_size`。`batch_size` 触发和写入器关闭时的最后一次刷新在所有引擎上保持不变。

- **破坏性变更：File 连接器拒绝 XML 输入中的 `DOCTYPE` 声明（XXE 加固）**
  - **影响范围**：`seatunnel-connectors-v2/connector-file/connector-file-base`（`XmlReadStrategy`），以及所有基于该模块构建的 File Source：LocalFile、HdfsFile、S3File、OssFile、OssJindoFile、CosFile、FtpFile、SftpFile（`file_format_type = xml`）
  - **变更说明**：此前 XML 读取器使用默认的 dom4j `SAXReader` 解析用户提供的文件，DTD 处理和外部实体解析均保持 JAXP 默认行为。精心构造的 `DOCTYPE`/外部实体载荷可能导致 worker 节点本地文件泄露、SSRF 式请求，或通过实体展开（"billion laughs"）耗尽内存。现在 `XmlReadStrategy` 的所有解析都会经过加固后的 reader：启用 JAXP 安全处理特性、彻底拒绝任何 `<!DOCTYPE ...>` 声明、禁用外部通用/参数实体及外部 DTD 加载，并额外安装一个拒绝一切解析请求的 `EntityResolver` 作为与具体解析器实现无关的兜底防护。
  - **影响**：此前仅因携带 `<!DOCTYPE ...>` 声明才能被解析的 XML 文件——即使该声明是不引用任何外部 `SYSTEM`/`PUBLIC` 资源的良性声明——现在会以 `FileConnectorException(FILE_READ_FAILED)` 失败。该行为没有配置项可以恢复为旧版本的处理方式。
  - **迁移指南**：在使用 SeaTunnel 读取前，移除 XML 文件中的 `DOCTYPE` 声明，或对文件做预处理/重新导出。不带 `DOCTYPE` 声明的合法 XML 文件不受影响。(#11250)

### CDC 连接器变更

- **弃用说明：兼容窗口结束后将拒绝继承的 CDC Sink schema change no-op**
  - **影响范围**：`schema-changes.enabled = true` 且 Sink writer 未实现 `SupportSchemaEvolutionSinkWriter` 的 CDC 作业
  - **变更说明**：在 `evolve` 模式下，两个受支持的 Flink sink 路径优先使用 `SupportSchemaEvolutionSinkWriter`，并在调用显式覆写的 deprecated `SinkWriter.applySchemaChange` 时记录告警。在一个版本的兼容窗口内，继承默认 no-op 的 writer 也会记录告警并丢弃事件；该兜底将在下一个版本移除。(#11162)
  - **影响**：仅继承 deprecated no-op 的现有 CDC 作业在兼容窗口内仍能运行，但 Sink schema 不会演进；兼容兜底移除后此类作业会失败。
  - **迁移指南**：实现幂等的 `SupportSchemaEvolutionSinkWriter` 以完成端到端 schema evolution。也可以关闭 `schema-changes.enabled`，或排除 Sink 不应接收的事件类型。`schema-changes.behavior = ignore` 只适用于纯注释变更，不能屏蔽行结构变更。

### 转换变更

- **行为变更：AMAZON 向量化遵循重试选项**
  - **影响范围**：配置 `model_provider = AMAZON` 的 `Embedding` 转换。
  - **变更说明**：配置的 SeaTunnel 重试和退避选项现在会传递到 Bedrock 运行时。此前 Transform 忽略这些设置，只执行一次 SeaTunnel 尝试。
  - **影响及迁移**：大于 1 的 `model_retry_max_attempts` 现在会启用 SeaTunnel 重试，可能产生额外模型费用；设置为 1 可保留单次 SeaTunnel 尝试，默认值仍为 1。SDK 自身的重试和超时行为保持不变；`model_request_timeout_ms` 目前不应用于 Bedrock 调用。

- **[BREAKING]** SQL Transform 的 `PARSEDATETIME`、`TO_DATE` 和 `IS_DATE` 函数现在只接受白名单中的日期时间格式模式。以前接受的自定义格式模式现在将在运行时失败。支持的模式有：
  - DateTime: `yyyy-MM-dd HH:mm:ss`, `yyyy-MM-dd HH:mm:ss.SSS`, `yyyy-MM-dd'T'HH:mm:ss`, `yyyy-MM-dd'T'HH:mm:ss.SSS`, `yyyy/MM/dd HH:mm:ss`, `yyyy/MM/dd HH:mm:ss.SSS`, `yyyyMMddHHmmss`
  - Date: `yyyy-MM-dd`, `yyyy/MM/dd`, `yyyyMMdd`
  - Time: `HH:mm:ss`, `HH:mm:ss.SSS`, `HHmmss`

  **异常类型变更**: 无效的日期时间格式模式现在会抛出 `SeaTunnelRuntimeException` 而不是 `TransformException`。如果您的错误处理或监控系统捕获 `TransformException` 来处理日期时间解析错误，您需要更新它们以处理 `SeaTunnelRuntimeException`。

  **迁移指南**: 如果您在 `PARSEDATETIME`、`TO_DATE` 或 `IS_DATE` 函数中使用自定义日期时间格式模式，您必须更新查询以使用上述支持的模式之一。如果您的数据使用不同的格式，您可能需要预处理输入数据以匹配支持的格式，或使用字符串操作函数在解析之前转换格式。

- **[BREAKING]** 多个转换插件现在通过声明式 `OptionRule` 在提交时执行更严格的配置校验。以前在提交时能通过但运行时失败的配置，现在会在提交时被拒绝，并抛出描述清晰的 `OptionValidationException`：

  | 转换插件 | 新增拒绝的配置 | 以前的行为 | 迁移方式 |
  |---------|--------------|-----------|---------|
  | `DefineSinkType` | `columns` 条目中 `column` 或 `type` 为空 | 运行时 NPE 或未定义行为 | 确保每个条目都有非空的 `column` 和 `type` 字段 |
  | `DefineSinkType` | `columns` 中存在重复列名 | 静默覆盖或运行时冲突 | 移除重复的列条目 |
  | `FieldEncrypt` | `max_field_length` 设置为 ≤ 0 | 被忽略或产生意外截断 | 设置为正整数，或移除该选项以使用默认值 |
  | `DynamicCompile` | `compile_pattern = SOURCE_CODE` 但 `source_code` 为空 | 运行时编译失败 | 使用 `SOURCE_CODE` 模式时提供 `source_code` |
  | `DynamicCompile` | `compile_pattern = ABSOLUTE_PATH` 但 `absolute_path` 为空 | 运行时文件读取失败 | 使用 `ABSOLUTE_PATH` 模式时提供 `absolute_path` |

  **迁移指南**：升级前请对照上表检查您的转换配置。如果现有配置匹配了"新增拒绝的配置"中的情况，请在升级前修改。提交时的错误消息会清楚标明哪个选项无效及原因。
- **[BREAKING]** SQL 转换的 `CEIL` / `CEILING`、`FLOOR` 与 `TRUNC` / `TRUNCATE` 现在返回与参数相同的数据类型，
  这与文档中一直声明的行为一致。此前无论输入类型如何，`CEIL` 和 `FLOOR` 都声明为 `INT`、`TRUNC` 声明为 `DOUBLE`，
  从而静默产生错误的值：

  | 表达式 | 输入 | 以前的结果 | 现在的结果 |
  |-------|------|-----------|-----------|
  | `CEIL(bigint_col)` | `9007199254740993` | `1` | `9007199254740993` |
  | `FLOOR(double_col)` | `1.0E18` | `2147483647` | `1.0E18` |
  | `TRUNC(bigint_col)` | `9007199254740993` | 声明为 `DOUBLE`，实际返回 `Long` | `9007199254740993` |

  **迁移指南**：如果下游 Sink 的列是按旧的 `INT` / `DOUBLE` 输出类型创建的，请将其放宽为与源列一致的类型
  （例如 `CEIL(bigint_col)` 对应 `BIGINT`），或使用显式的 `CAST(... AS INT)` 保持原有 schema。
  对 `INT` 列的表达式不受影响。
- **[BREAKING]** SQL 转换的 `ROUND`、`TRUNC` / `TRUNCATE` 和 `MOD` 不再将参数经由 `double` 中转，
  因此 `DECIMAL` 和大 `BIGINT` 值可以保留完整精度。例如
  `ROUND(CAST('12345678901234567890.987654321' AS DECIMAL(38,9)), 2)` 以前返回
  `12345678901234567000.00`，现在返回 `12345678901234567890.99`；`MOD(9007199254740993, 2)` 以前返回 `0`，
  现在返回 `1`。依赖旧的精度丢失结果的作业，其输出会发生变化（现在是正确的）。
- **[BREAKING]** SQL Transform 对 `DECIMAL` 列的算术运算现在保持精确，并且除法改为四舍五入：
  - `+`、`-`、`*`、`/` 的操作数之前通过 `BigDecimal.valueOf(value.doubleValue())` 转换，会先退化为 `double`，丢弃约 17 位有效数字之后的全部内容。现在会保留完整精度——例如在 `DECIMAL(38,2)` 列上，`123456789012345678.99 + 0.01` 返回 `123456789012345679.00`，而不是 `123456789012345680.01`。
  - 除法现在使用 `RoundingMode.HALF_UP` 而不是 `RoundingMode.UP`。`UP` 总是向远离零的方向进位，因此在 scale 为 2 时，`10 / 3` 返回 `3.34` 而不是 `3.33`，`1 / 1000` 返回 `0.01` 而不是 `0.00`。
  - `%`（`MOD`）不受影响，它本来就委托给 `MOD` 函数，没有自行转换操作数。
  - `*` 现在会将结果舍入到输出列声明的 scale（`HALF_UP`），与 `/` 的既有行为一致。精确乘法得到的结果 scale 等于两个操作数 scale 之和，而该列声明的类型是 `DECIMAL(max(precision), max(scale))`；若直接输出更宽的值，会导致按声明 schema 编码的 Sink 写入失败。在 `DECIMAL(38,2)` 列上，`10.25 * 3.75` 返回 `38.44`，而旧的有损转换对这组特定的值恰好返回 `38.4375`。
  - 除数为零的 `DECIMAL` 除法现在抛出标明该运算的 `TransformException`，而此前底层原因是 `java.lang.ArithmeticException("/ by zero")`。两种情况下出错的表达式本来就会被报告（SQL 引擎会包装表达式求值过程中抛出的任何异常），变化的只是 cause 的类型。这与 `MOD` 除零一直以来的报错方式保持一致。

  **迁移指南**：之前被旧舍入模式抬高、或被 `double` 转换截断的结果都会发生变化。乘法结果的小数位数可能比以前*更少*：旧的转换有时会输出比列声明 scale 更宽的值，现在该值会被舍入到声明的 scale，因此原先从 `DECIMAL(38,2)` 列读到 `38.4375` 的作业，升级后会读到 `38.44`。如果下游系统已按旧值对账，升级后需要重新校准。任何为兼容旧行为而做的补偿（例如在除法后减去一个修正值）都应当移除。如果有代码检查除法失败的 cause 并匹配 `ArithmeticException`，需要改为 `TransformException`。
- **[BREAKING]** SQL 转换的 `ABS`，以及使用负数位数的 `ROUND` / `CEIL` / `CEILING` / `FLOOR`，现在当结果无法用参数自身的数据类型表示时，
  会抛出 `TransformException`，而不再静默回绕成一个错误的（通常为负数的）值：

  | 表达式 | 参数类型 | 之前的结果 | 当前的结果 |
  |--------|----------|------------|------------|
  | `ABS(-2147483648)` | `INT` | `-2147483648` | `TransformException` |
  | `ABS(-9223372036854775808)` | `BIGINT` | `-9223372036854775808` | `TransformException` |
  | `ROUND(2147483647, -1)` | `INT` | `-2147483646` | `TransformException` |
  | `ROUND(9223372036854775807, -1)` | `BIGINT` | `-9223372036854775806` | `TransformException` |
  | `CEIL(32767, -1)` | `SMALLINT` | `-32766` | `TransformException` |
  | `FLOOR(-2147483648, -1)` | `INT` | `2147483646` | `TransformException` |

  `ABS` 的文档一直是这样描述的——“ABS(-2147483648) 应该是 2147483648，但是这个值对于这个数据类型是不允许的。这会导致异常”——只是实现从未真正这么做。
  `TRUNC` / `TRUNCATE` 向零舍入，绝不会把值撑出自身的取值范围，因此不受影响；`FLOAT`、`DOUBLE` 和 `DECIMAL` 参数同样不受影响。

  **迁移指南**：之前会输出这些回绕值的作业，现在会在发生溢出的那一行失败。可以把参数转换为更宽的类型以保持作业运行——例如
  `ABS(CAST(int_col AS BIGINT))` 或 `ROUND(CAST(int_col AS BIGINT), -1)`——或者在上游过滤掉这些行。如果下游系统已按旧的回绕值对账，
  升级后需要重新校准。

- **[BREAKING]** SQL 转换现在能正确处理数值函数中此前被遗漏的 `TINYINT` 和 `SMALLINT` 参数。
  `ROUND` / `CEIL` / `CEILING` / `FLOOR` / `TRUNC` / `TRUNCATE` 缺少 `TINYINT` 分支，因此 `TINYINT` 参数会直接穿过类型
  switch 并被原样返回，既不舍入，也没有异常和日志。`ABS` 和 `SIGN` 缺少 `TINYINT` 与 `SMALLINT` 分支，会直接拒绝这些列：

  | 表达式 | 参数类型 | 之前的结果 | 当前的结果 |
  |--------|----------|------------|------------|
  | `ROUND(44, -1)` | `TINYINT` | `44`，静默未舍入 | `40` |
  | `CEIL(44, -1)` | `TINYINT` | `44`，静默未舍入 | `50` |
  | `ROUND(127, -1)` | `TINYINT` | `127`，静默未舍入 | `TransformException`，`130` 超出 `TINYINT` |
  | `ABS(-44)` | `TINYINT` | `TransformException`，“Unsupported arg type” | `44` |
  | `ABS(-300)` | `SMALLINT` | `TransformException`，“Unsupported arg type” | `300` |
  | `SIGN(-44)` | `TINYINT` | `TransformException`，“Unsupported arg type” | `-1` |

  该类型 switch 同时补上了 `default` 分支，因此任何未被处理的数值类型现在会抛出 `TransformException`，而不再被原样返回。
  `SIGN` 处理 `DECIMAL` 参数时改用 `BigDecimal.signum()` 而非 `double` 转换，因此小于 `Double.MIN_VALUE` 的值会返回真实
  符号，而不是 `0`。

  **迁移指南**：之前 `TINYINT` 列静默跳过舍入的作业，现在会得到真正舍入后的值；如果下游系统已按旧的未舍入结果对账，
  升级后需要重新校准。如果舍入后的 `TINYINT` 超出自身类型范围，可以把参数转换为更宽的类型——例如
  `ROUND(CAST(tiny_col AS INT), -1)`——或者在上游过滤掉这些行。此前为绕开 `ABS` / `SIGN` 拒绝而使用的强制转换
  （`ABS(CAST(tiny_col AS INT))`）仍然可以正常工作，可以在方便时再简化。

## 2.3.13

### API 变更

- **破坏性变更：Engine REST 表级指标 key 格式变化**
  - **影响范围**：SeaTunnel Engine REST API（`/job-info` 返回的 job metrics 中的表级指标）
  - **变更说明**：为支持多个 Source/Sink/Transform 同时处理同一张表，表级指标的 key 格式从 `{tableName}` 变更为 `{VertexIdentifier}.{tableName}`（例如 `Sink[0].fake.user_table`）。
  - **影响**：依赖旧 key 的 Grafana 仪表盘、Prometheus 告警规则以及自定义监控解析逻辑需要同步修改，否则升级后会出现指标查询/告警静默失效。

  **变更前**
  ```json
  {
    "TableSinkWriteCount": {
      "fake.user_table": "15"
    }
  }
  ```

  **变更后**
  ```json
  {
    "TableSinkWriteCount": {
      "Sink[0].fake.user_table": "10",
      "Sink[1].fake.user_table": "5"
    }
  }
  ```

### 转换变更

- DataValidator 转换：当 `row_error_handle_way = ROUTE_TO_TABLE` 时，路由到错误表的行 `table_id` 现在会携带上游的 database/schema 前缀（例如从 `ffp` 变为 `db1.ffp` / `db1.schema1.ffp`）。
