# 实验性 Source 进度契约

Source 可以通过 `org.apache.seatunnel.api.source` 中的两个实验性快照类型描述自己的运行进度。
Reader 报告它读到了什么，Enumerator 报告它规划和分配了什么，两者互不推断对方的状态。批处理和
CDC Source 使用相同的两个结构，区别只在于填入的值。

该契约只用于观测，不改变 checkpoint 或恢复行为，目前也不是稳定的 Connector API。

这些类型承载阶段、位置等结构化状态。数值型的计数器和速率指标仍然通过 `MetricsContext` 上报。

## 公共接口

| 类型 | 形式 | 职责 |
| --- | --- | --- |
| `SourceReader#getReaderMetrics()` | 默认方法，返回 `null` | Reader 拥有的事实 |
| `SourceSplitEnumerator#getEnumeratorMetrics()` | 默认方法，返回 `null` | Enumerator 拥有的事实 |
| `SourceReaderMetrics` | 不可变类 | 阶段、当前 split、位置、时间戳、明细 |
| `SourceEnumeratorMetrics` | 不可变类 | 阶段、split 计数、明细 |
| `MetricValue<T>` 和 `MetricAccuracy` | 不可变类和枚举 | 一个值及其可信程度 |
| `SourcePosition` | 不可变类 | 归属于某个位置类型的 Connector 原生坐标 |

没有能力标记接口，也没有 provider 接口。未重写方法的 Reader 或 Enumerator 返回 `null`，不会被观测。

## 实现规则

这两个方法由引擎线程调用，调用时机不限，并且会与组件的其他方法并发执行。

- **非阻塞。** 返回组件已经维护的快照，通常来自一个 `volatile` 字段。不执行数据源访问、网络访问、
  checkpoint 或其他阻塞 I/O，不获取记录处理或 split 分配持有的锁，也不遍历正在变化的集合。
- **读取路径开销低。** 读取路径只更新本地状态并替换快照。Reader 可以按有限频率替换快照，而不是
  每条记录替换一次；此时它还必须在切换 split 或阶段、空闲以及完成时替换快照，避免最后发出的记录
  一直没有被报告。
- **不可变。** 快照及其内容在构造后不再变化，Map 会被复制。
- **真实。** 只有组件自身状态能够证明时才使用 `EXACT`。缺失的值按缺失报告，不用零或猜测代替。
- **不含敏感信息。** split id、坐标和明细不得包含凭证、连接 URL、带签名的查询串或其他认证信息。
  引擎会在集群成员之间传输并保存快照。
- **不抛异常。** 这两个方法不抛出异常。返回 `null` 表示尚无报告。
- **不能让作业失败。** 构造函数会校验输入并可能抛出异常。该异常不得进入记录处理或 split 分配：
  组件保留上一个快照。
- **单一写入者。** 同一时刻只由一个线程替换快照，并持有保护其来源状态的锁。

## 值的精度

每个计数以及位置都是一个 `MetricValue<T>`：

| 精度 | Payload | 含义 |
| --- | --- | --- |
| `EXACT` | 非空 | 当前运行时状态可以证明该值。 |
| `BEST_EFFORT` | 非空 | 可用于诊断，但不保证精确。 |
| `UNSUPPORTED` | 无 | 该 Source 无法提供该值。 |
| `UNAVAILABLE` | 无 | 支持该值，但本次观测时不可用。 |

## Reader 指标

| 字段 | 含义 |
| --- | --- |
| `phase` | `UNKNOWN`、`READING`、`COMPLETED`，或 Source 对 `READING` 的细化阶段。 |
| `position` | Reader 最近发出的一条记录的位置。 |
| `activeSplitId` | 产生 `position` 的 split。未报告位置时：正在读取的 split，或 `null`。 |
| `lastPositionChangeAt` | 位置最近一次变化的 epoch 毫秒；尚未变化时为 `0`。 |
| `lastSourceEventAt` | 最近发出的记录的源端事件时间；该记录没有事件时间时为 `null`。 |
| `details` | Connector 自定义条目，引擎不解析。 |

阶段：

| 阶段 | 含义 |
| --- | --- |
| `UNKNOWN` | Reader 尚未持有任何 split。 |
| `READING` | Reader 持有 split 并正在读取。读完一个 split 而另一个仍在等待时，仍然是 `READING`。 |
| `COMPLETED` | Reader 已被告知不会再有 split，并且已读完持有的全部 split。 |

Source 可以用更细的阶段代替 `READING`。消费者把不认识的阶段当作 `READING`。

位置规则：

- 位置和 `activeSplitId` 始终描述同一条记录。Reader 切换到另一个 split 后，两者继续描述最近发出
  的记录，直到新 split 的第一条记录被发出。
- 只有发出的记录才会推进位置。心跳和被过滤的事件不会。
- `lastPositionChangeAt` 只在位置变化时变化。空闲或完成时再次发布同一位置会保留原来的时间，因此
  空闲的 Source 显示的是一个较早的时间戳。
- 尚未发出任何记录的 Reader 可以把 split 的起始位置报告为 `BEST_EFFORT`，也可以不报告位置。
- `SourcePosition` 和 `MetricValue` 按值比较，Reader 可以据此判断位置是否变化。
- 位置是 Reader 观测到的位置，不是已完成 checkpoint 的位置；恢复位置仍然只由 checkpoint 状态决定。

## Enumerator 指标

每个 split 按 split id 只计数一次：

| 计数 | 含义 |
| --- | --- |
| `unsplitUnitCount` | 已发现但尚未切分为 split 的单元（表、文件、分区）。 |
| `pendingSplitCount` | 等待 Reader 的 split。 |
| `assignedSplitCount` | 当前已分配给 Reader 的 split，无论是否完成。 |
| `completedSplitCount` | Enumerator 被告知已完成的已分配 split。从不被告知时为 `UNSUPPORTED`。 |
| `inFlightSplitCount` | Enumerator 尚未被告知已完成的已分配 split。 |

- 通过 `addSplitsBack()` 归还的 split 会离开 `assigned` 和 `inFlight`，重新成为 pending。再次分配
  不会重复计数。如果 Enumerator 丢弃归还的 split 并为下一个 Reader 重新创建，这条规则同样适用。
- 计数描述 Enumerator 当前跟踪的 split，不是作业的累计值：当 Enumerator 不再跟踪某一组 split 时，
  这些 split 会从所有计数中移除。
- 存在的计数不为负。在 `EXACT` 计数之间，`inFlight` 和 `completed` 不超过 `assigned`；三者都为
  `EXACT` 时，`assigned == inFlight + completed`。构造函数拒绝其他情况。
- 把 `completed` 报告为 `UNSUPPORTED` 的 Enumerator 从不被告知 split 已完成，因此它的 `EXACT`
  `inFlight` 等于 `EXACT` `assigned`。构造函数拒绝其他情况。
- 只有在保护 split 状态的锁内一起读取的计数才是 `EXACT`。未在该锁内读取的计数为 `BEST_EFFORT`，
  构造函数不对其做交叉校验。

阶段：

| 阶段 | 含义 |
| --- | --- |
| `DISCOVERING` | 仍在发现单元或将其切分为 split。 |
| `ASSIGNING` | 有 split 在等待 Reader。 |
| `COMPLETED` | 发现和分配已完成。它不说明 Reader 的状态，`inFlight` 才说明。有 split 归还时回到 `ASSIGNING`。 |

消费者不得把不认识的阶段当作 `COMPLETED`。

## 位置

`SourcePosition` 在某个位置类型（例如 `MYSQL_BINLOG` 或 `FILE`）和 schema 版本下保留 Connector
自己的坐标。位置只能在同一类型内比较。同一类型下 `BEST_EFFORT` 与 `EXACT` 值的字段可以不同：
以时间戳配置的起始位置只包含该时间戳，直到第一条记录把它替换为完整坐标。

坐标值不为 `null`。数据源没有值的坐标不放入位置；没有任何坐标的位置按 `UNAVAILABLE` 报告。

## 限制值

| 项 | 限制 |
| --- | --- |
| `phase` | 1 到 64 个字符 |
| `activeSplitId` | 有值时为 1 到 1024 个 UTF-16 代码单元 |
| `details` | 32 个条目，键和值最长 256 个字符，均不允许包含 ISO 控制字符。 |
| `SourcePosition` 坐标 | 1 到 32 个条目；类型名和键最长 256 个字符 |

阶段、类型名、键和 split id 均不能为空白或包含控制字符。如果原生 id 超长，请使用可稳定区分不同 split 的不透明标识。截断 id 可能混淆不同的 split。

API 不限制坐标值的长度，因为有些值本身就很长，例如 GTID 集合。引擎在传输快照时可以
对其设限。此时引擎把无法携带的位置报告为 `UNAVAILABLE`，而不是截断它，因为被截断的位置是错误的
位置。

## 示例：文件 Source

Enumerator 在 split 状态变化的位置替换快照，因此 getter 不会读取正在变化的集合。没有 Reader 告诉
它某个文件已读完，所以它把完成数报告为 `UNSUPPORTED`，而不是猜测。

```java
private volatile SourceEnumeratorMetrics metrics;      // 规划出 split 之前为 null

// 在 open()、分配和 addSplitsBack() 之后调用，并持有保护这两个集合的锁。
private void publishMetrics() {
    int pending = pendingSplits.size();                // currentUnassignedSplitSize() 的返回值
    int assigned = assignedSplits.size();
    metrics = new SourceEnumeratorMetrics(
            pending == 0 ? SourceEnumeratorMetrics.PHASE_COMPLETED
                         : SourceEnumeratorMetrics.PHASE_ASSIGNING,
            MetricValue.exact(pending),
            MetricValue.exact(assigned),
            MetricValue.exact(assigned),               // inFlight：完成情况从不上报
            MetricValue.unsupported(),                 // completed
            MetricValue.exact(0),                      // 一个文件就是一个 split
            Collections.emptyMap());
}

@Override
public SourceEnumeratorMetrics getEnumeratorMetrics() {
    return metrics;
}
```

Reader 保存最近发出的行并发布它：

```java
private volatile SourceReaderMetrics metrics;

// 只在读取路径上调用：发出记录之后、打开文件时、空闲时以及完成时。
private void publishMetrics(String phase) {
    MetricValue<SourcePosition> position = MetricValue.unavailable();
    String activeSplitId = currentSplitId;             // 尚未发出记录：正在读取的文件
    if (lastEmittedSplitId != null) {
        Map<String, String> coordinates = new LinkedHashMap<>();
        coordinates.put("path", lastEmittedSplitId);
        coordinates.put("rows", Long.toString(lastEmittedRow));
        position = MetricValue.exact(new SourcePosition("FILE", 1, coordinates));
        activeSplitId = lastEmittedSplitId;            // 位置和产生它的 split 保持一致
    }
    metrics = new SourceReaderMetrics(
            phase, activeSplitId, position, lastEmittedAt, null, Collections.emptyMap());
}

@Override
public SourceReaderMetrics getReaderMetrics() {
    return metrics;
}
```

一个 Reader 先后读取 `a.csv` 和 `b.csv`：

| 事件 | phase | activeSplitId | position | lastPositionChangeAt |
| --- | --- | --- | --- | --- |
| 尚无 split | `UNKNOWN` | `null` | `UNAVAILABLE` | `0` |
| 已打开 `a.csv`，尚未发出记录 | `READING` | `a.csv` | `UNAVAILABLE` | `0` |
| 发出 `a.csv` 的第一行 | `READING` | `a.csv` | `EXACT {path=a.csv, rows=1}` | t1 |
| `a.csv` 读完，`b.csv` 已打开，尚无数据行 | `READING` | `a.csv` | `EXACT {path=a.csv, rows=1200}` | 不变 |
| 发出 `b.csv` 的第一行 | `READING` | `b.csv` | `EXACT {path=b.csv, rows=1}` | 前进 |
| 不再有 split，全部读完 | `COMPLETED` | `b.csv` | `EXACT {path=b.csv, rows=800}` | 不变 |

`seatunnel-api` 中的 `SourceMetricsAdoptionExampleTest` 用同样的逻辑运行了一个 Reader 和一个
Enumerator，包括空闲和完成的情况。

## 示例：CDC Source

`connector-cdc-base` 是计划中的第一个实现。下面的表格定义它报告的内容，使每种启动模式都用相同的
字段描述。CDC 把 `READING` 细化为：

| 阶段 | 含义 |
| --- | --- |
| `SNAPSHOT` | 正在读取快照 split。位置为 `UNAVAILABLE`。 |
| `CATCH_UP` | 正在读取变更流，仍有需要越过的快照高水位。 |
| `INCREMENTAL` | 只读取变更流。 |

各启动模式下的 Reader：

| 启动模式 | 阶段顺序 | 首条记录前 → 后的位置 |
| --- | --- | --- |
| `initial` | `UNKNOWN` → `SNAPSHOT` → `CATCH_UP` → `INCREMENTAL`。没有拿到变更流 split 的 Reader 以 `SNAPSHOT` → `COMPLETED` 结束。 | 快照期间 `UNAVAILABLE` → `BEST_EFFORT`（最小快照水位）→ `EXACT` |
| `snapshot-only` | `UNKNOWN` → `SNAPSHOT` → `COMPLETED` | 始终 `UNAVAILABLE` |
| `earliest`、`latest`、`specific`、`timestamp`、`committed-offset` | `UNKNOWN` → `INCREMENTAL` | `BEST_EFFORT`（配置或解析出的起始 offset）→ `EXACT` |

使用有界的 `stop.mode` 时变更流 split 会结束，Reader 在被告知不会再有 split 后从 `INCREMENTAL`
进入 `COMPLETED`。

`CATCH_UP` 只出现在快照阶段之后；当变更流起始 offset 已等于最大快照高水位时会被跳过。恢复后阶段
同样由恢复的 split 推导，恢复的起始位置在第一条记录之前为 `BEST_EFFORT`。

各启动模式下的 Enumerator：

| 启动模式 | 阶段顺序 | 计数 |
| --- | --- | --- |
| `initial` | `DISCOVERING` → `ASSIGNING` → `COMPLETED` | 快照阶段期间为快照 split，全部 `EXACT`；`unsplit` 是尚未分块的表。之后为变更流 split，同最后一行。 |
| `snapshot-only` | `DISCOVERING` → `ASSIGNING` → `COMPLETED` | 快照 split，全部 `EXACT`。 |
| `earliest`、`latest`、`specific`、`timestamp`、`committed-offset` | `ASSIGNING` → `COMPLETED` | `pending`、`assigned`、`inFlight` 为 `EXACT`；`completed` 为 `UNSUPPORTED`，因为 Enumerator 不会被告知变更流 split 何时结束。 |

`initial` 模式，一张表、四个快照分块，以及一个被归还后重新分配的变更流 split：

| 事件 | phase | pending | assigned | inFlight | completed | unsplit |
| --- | --- | --- | --- | --- | --- | --- |
| 创建 4 个分块，已分配 2 个 | `ASSIGNING` | 2 | 2 | 2 | 0 | 0 |
| 4 个全部分配并报告完成，变更流 split 待分配 | `ASSIGNING` | 1 | 4 | 0 | 4 | 0 |
| 变更流 split 已分配 | `COMPLETED` | 0 | 5 | 1 | 4 | 0 |
| 其 Reader 报告快照阶段结束 | `COMPLETED` | 0 | 1 | 1 | `UNSUPPORTED` | 0 |
| 其 Reader 失败，`addSplitsBack()` | `ASSIGNING` | 1 | 0 | 0 | `UNSUPPORTED` | 0 |
| split 重新创建并分配给另一个 Reader | `COMPLETED` | 0 | 1 | 1 | `UNSUPPORTED` | 0 |

`connector-cdc-base` 在 Reader 请求时才创建变更流 split，并且不保留被归还的 split：它用相同的 id
重新创建。待分配的变更流 split 在分配之前计入 pending。

接手的 Reader 报告 `INCREMENTAL`，位置为来自恢复起始 offset 的 `BEST_EFFORT`，在它发出第一条记录
后变为 `EXACT`。

MySQL 报告 `MYSQL_BINLOG` 类型（`file`、`pos`、`gtids`）。其他基于 `connector-cdc-base` 的 Connector
在定义自己的类型之前使用插件名作为类型。没有值的 offset 条目不放入坐标。`details` 保持为空。

## 引擎如何采集

引擎在采样线程上读取这两个方法，从不调用读取路径：

```java
SourceReaderMetrics metrics = reader.getReaderMetrics();
if (metrics != null) {
    batch.add(envelope(taskLocation, attempt, sequence, observedAt, metrics));
}
```

引擎补充任务标识、执行 attempt、attempt 内的序号和观测时间，为每个任务保留最新的快照，并丢弃来自
更低 attempt 或序号不递增的快照。违反约定抛出异常的方法视为没有报告。由于两个结构是固定的，
引擎传输它们时不需要加载 Connector 类。

## 当前限制

- 该契约是实验性的，在第二类 Source 接入之前可能变化。
- `connector-cdc-base` 提供 Reader 采样和分片计数。Reader 在本地保留最后一次输出的位置，每秒发布一次，空闲轮询和完成时也会发布。
  两次采样之间有新记录输出时，上一采样标记为 `BEST_EFFORT`。没有流偏移量的快照报告 `UNAVAILABLE`。
- 所有 Master 和 Worker 应使用同一版本的 Zeta。如果无法解析进度请求或报告，进度采集可能失败，
  而作业仍可能继续传输数据。缺少报告并不表示数据源处于空闲状态。请参阅[统一升级指南](../introduction/concepts/incompatible-changes.md)。
- Zeta 按 `job-metrics-backup-interval` 采集 Reader 的指标，按 `print-execution-info-interval`
  采集 Enumerator 的指标。协调器先核对当前部署的任务、工作节点和执行尝试，再保留最新报告。
  任一坐标值超过 65,536 个 UTF-16 代码单元时，传输的位置标记为 `UNAVAILABLE`，不影响同批其他报告。
  Flink 和 Spark 不采集这些指标。
- Checkpoint 和恢复位置不属于 Reader 快照。
- 没有通用的延迟数值；消费者在同一位置类型内比较位置。
