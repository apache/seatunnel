# JobEnvConfig

本文档描述了env的配置信息，公共参数可以在所有引擎中使用。为了更好的区分引擎参数，其他引擎的附加参数需要携带前缀。
在flink引擎中，我们使用`flink.`作为前缀。在spark引擎中，我们不使用任何前缀来修改参数，因为官方的spark参数本身就是以`spark.`开头。

## 公共参数

以下配置参数对所有引擎通用：

### job.name

该参数配置任务名称。

### jars

第三方包可以通过`jars`加载，例如：`jars="file://local/jar1.jar;file://local/jar2.jar"`

### job.mode

通过`job.mode`你可以配置任务是在批处理模式还是流处理模式。例如：`job.mode = "BATCH"` 或者 `job.mode = "STREAMING"`

### checkpoint.interval

获取定时调度检查点的时间间隔(毫秒)。

在`STREAMING`模式下，检查点是必须的，如果不设置，将从应用程序配置文件`seatunnel.yaml`中获取。 在`BATCH`模式下，您可以通过不设置此参数来禁用检查点。在Zeta `STREAMING`模式下，如果`seatunnel.yaml`中也没有配置，引擎回退到默认值300000毫秒（5分钟）；注意 SeaTunnel 附带的默认 `seatunnel.yaml` 已将其设置为10000毫秒，因此多数部署实际看到的是10秒的检查点间隔。

### checkpoint.timeout

检查点的超时时间(毫秒)。如果检查点在超时之前没有完成，作业将失败。在Zeta中，默认值为30000毫秒。

### min-pause

两次连续检查点之间的最小间隔（毫秒）。即使 `checkpoint.interval` 配置得更短，上一个检查点完成后也必须等待该间隔才会触发下一个检查点。设置为 `-1`（默认值）表示不启用最小间隔。仅适用于 Zeta 引擎。它是 `seatunnel.yaml` 中 `seatunnel.engine.checkpoint.min-pause` 的作业级别对应项。

### checkpoint.retain-after-job-cancelled

作业被取消后是否保留已完成的检查点数据，以便后续可以从检查点恢复。配置后将覆盖集群级默认值 `retain-after-job-cancelled`（位于 `seatunnel.yaml` 的 `seatunnel.engine.checkpoint` 下）。仅适用于 Zeta 引擎。集群级默认值与恢复行为详见 [State Storage and Recovery](../../engines/zeta/state-storage-and-recovery.md)。

### metalake_enabled

是否开启元数据湖，默认 `false`。开启后，引擎会在运行时从元数据湖获取数据源凭据，并替换作业配置中的 `${}` 占位符。详见 [METALAKE](./metalake.md)。

### metalake_type

元数据湖类型，例如 `gravitino`（默认值）。仅在 `metalake_enabled` 为 `true` 时生效。

### metalake_url

元数据湖的 HTTP 路径，例如 `http://localhost:8090/api/metalakes/laowang_test/catalogs/`。`metalake_enabled` 为 `true` 时必须配置。

### parallelism

该参数配置source和sink的并行度。

### read_limit.rows_per_second

从 source 读取数据时，每个并行度的持续行速率。在 `env` 中配置后，每个 source 读取器通过以该速率配置的许可型限速器
控制采集行的速度，因此这是一个持续速率而不是严格的每秒上限：短时间内可能超出。不配置（默认）表示不限制行速率。

### read_limit.bytes_per_second

从 source 读取数据时，每个并行度的持续字节速率。在 `env` 中配置后，每个 source 读取器把每行采集数据的估算大小
计入以该速率配置的许可型限速器。这里统计的字节是采集端对行大小的估算值，不是原始输入字节；估算大小为零的行
不消耗字节预算。不配置（默认）表示不限制字节速率。

### shade.identifier

指定加密方式，如果您没有加密或解密配置文件的需求，此选项可以忽略。

更多详细信息，您可以参考文档 [Config Encryption Decryption](./config-encryption-decryption.md)

## Zeta 引擎参数

### job.retry.times

用于默认的 `fixed-delay` 策略控制作业失败时的重试次数。默认值为3，并且仅适用于Zeta引擎。

该计数器会在整个 pipeline 生命周期内持续累加，中途一次成功恢复并不会将其重置。例如设置 `job.retry.times = 5` 时：如果 pipeline 失败后经过重试，在第 3 次尝试时恢复成功，之后又再次失败，此时只剩下 2 次重试机会（第 4、5 次尝试），用完后作业会被标记为永久失败，重试额度不会恢复到 5 次。唯一的例外是 Zeta 集群发生 active master 切换时，pipeline 执行计划（以及其重试计数器）会被重新构建。如果希望作业稳定运行一段时间后重新获得重试额度，请使用 `failure-rate` 策略。

### job.retry.interval.seconds

用于默认的 `fixed-delay` 策略控制作业失败时的重试间隔。默认值为3秒，并且仅适用于Zeta引擎。

### job.retry.strategy

作业失败时 pipeline 的重启策略。默认值为 `fixed-delay`，并且仅适用于 Zeta 引擎。

- `fixed-delay`：整个 pipeline 生命周期内最多重试 `job.retry.times` 次，每次重试前等待 `job.retry.interval.seconds` 秒。
- `failure-rate`：当 `job.retry.failure-rate.interval.seconds` 滑动窗口内的失败次数小于 `job.retry.failure-rate.max-failures-per-interval` 时允许重试。pipeline 稳定运行满一个窗口后会重新获得重试额度，因此长期运行、偶尔恢复的作业不会因为历史失败不断累积而被永久终止。与 `fixed-delay` 一样，Zeta 集群发生 active master 切换时会重新构建 pipeline 执行计划，新选举的 master 会从空的失败率滑动窗口重新开始计数。
- `none`：失败后不重启 pipeline。

例如，只有 10 分钟内失败 5 次才判定作业失败（每次重启前等待 5 秒）：

```hocon
env {
  job.retry.strategy = "failure-rate"
  job.retry.failure-rate.max-failures-per-interval = 5
  job.retry.failure-rate.interval.seconds = 600
  job.retry.failure-rate.delay.seconds = 5
}
```

### job.retry.failure-rate.max-failures-per-interval

`failure-rate` 策略在 `job.retry.failure-rate.interval.seconds` 窗口内允许的最大失败次数，超过后作业被标记为失败。默认值为 3，仅 `failure-rate` 策略使用。

### job.retry.failure-rate.interval.seconds

`failure-rate` 策略的滑动窗口长度（秒）。早于该窗口的失败不再占用重试额度。默认值为 600 秒，仅 `failure-rate` 策略使用。

### job.retry.failure-rate.delay.seconds

`failure-rate` 策略每次重启前的等待时间（秒）。默认值为 3 秒，仅 `failure-rate` 策略使用。

### savemode.execute.location

此参数用于指定在Zeta引擎中执行作业时SaveMode执行的时机。
默认值为`CLUSTER`，这意味着SaveMode在作业提交到集群上之后在集群上执行。
当值为`CLIENT`时，SaveMode操作在作业提交的过程中执行，使用shell脚本提交作业时，该过程在提交作业的shell进程中执行。使用rest api提交作业时，该过程在http请求的处理线程中执行。
请尽量使用`CLUSTER`模式，因为当`CLUSTER`模式没有问题时，我们将删除`CLIENT`模式。

### sink.flush.interval

定时向数据流中注入 `FlushSignal` 的间隔（毫秒），驱动 Sink 刷写缓冲数据。设置为 `0` 或不配置（默认）时不生效。仅适用于 Zeta 引擎。

建议不低于 100ms。过于频繁会产生大量无效空刷信号占用数据流队列容量，挤压正常数据记录的传输空间，并在缓冲区尚无数据时触发无意义的写出，增加 Sink I/O 开销。

### tag_filter

以 Map 形式配置 worker 标签，限制作业的任务只能调度到匹配的 Zeta worker 上，例如 `tag_filter = { region = "us-west", env = "prod" }`。只有当 worker 注册的标签属性对每一个配置的 key 都存在且值完全相等时才算匹配；如果没有任何 worker 匹配，资源申请会抛出 `NoEnoughResourceException`。不配置（默认）表示所有已注册 worker 均可参与调度。仅适用于 Zeta 引擎。如何为 worker 打标签以及与集群标签策略配合使用，详见 [Resource Isolation](../../engines/zeta/resource-isolation.md)。

## Flink 引擎参数

这里列出了一些与 Flink 中名称相对应的 SeaTunnel 参数名称，并非全部，更多内容请参考官方 [Flink Documentation](https://flink.apache.org/) for more.

|           Flink 配置名称            |            SeaTunnel 配置名称             |
|---------------------------------|---------------------------------------|
| pipeline.max-parallelism        | flink.pipeline.max-parallelism        |
| execution.checkpointing.mode    | flink.execution.checkpointing.mode    |
| execution.checkpointing.timeout | flink.execution.checkpointing.timeout |
| ...                             | ...                                   |

## Spark 引擎参数

由于Spark配置项并无调整，这里就不列出来了，请参考官方 [Spark Documentation](https://spark.apache.org/).
