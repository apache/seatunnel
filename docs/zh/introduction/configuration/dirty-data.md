<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements. See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License. You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# 脏数据收集与校验

脏数据处理为 **Flink** 和 **Spark** 引擎上的可选能力。在 SeaTunnel **Zeta** 引擎上配置 `dirty.collector` 或 `dirty.validator` 不生效且不会报错或告警——Zeta 引擎请使用[错误数据处理（`sink_error_handler`）](error-handling.md)。不配置 `dirty.collector` 和 `dirty.validator` 时，已有 Sink 行为保持不变。

可选校验器可在行进入 Sink 前拒绝不符合规则的 `SeaTunnelRow`，并将这条确定的记录（及可选的诊断信息与异常）交给收集器。所有 delegate 写入异常均继续使写入失败，包括已分类的行级错误：批量写入错误可能来自更早缓存的记录。仅配置有效 `dirty.collector` 而未配置 `dirty.validator` 时，规划阶段会记录一条 `WARN` 提示，且除非能自行准确归属错误记录的 Sink 显式调用 `context.getDirtyRecordCollector()`，否则不会收集任何记录（也不会触发 `threshold`）。

## 配置与优先级

两个配置块均可放在 `env` 或具体 Sink 中。Sink 的 `dirty.collector` 会整体替换 `env` 中的收集器配置，不逐字段合并。校验器独立继承：Sink 没有 `dirty.validator` 时使用 `env` 的校验器配置。Sink 显式将某个配置块设为 `null` 时，禁用对应的 `env` 继承配置。

未知类型或初始化失败会在 Flink 与 Spark 作业规划阶段明确报错。未配置收集器时使用 `noop`；已配置的收集器块必须包含非空 `type`。配置校验器时必须提供 `type`，且必须配置有效收集器。校验器执行失败会使作业失败，不会静默放行记录。

```hocon
env {
  job.mode = "BATCH"
  parallelism = 1
  dirty.collector = {
    type = "log"
    threshold = 1
    fail_on_threshold = true
    include_stack_trace = false
    log_payload = "false"
  }
}
source {
  FakeSource {
    row.num = 5
    schema.fields { id = int, name = string }
  }
}
sink {
  Kafka {
    topic = "clean_events"
    bootstrap.servers = "kafka:9092"
  }
}
```

上述示例仅配置了 `dirty.collector`，用于演示配置块位置与优先级：由于未配置 `dirty.validator`，规划阶段会打印一条 `WARN`，且除非 Sink 显式调用 `context.getDirtyRecordCollector()`，否则不会收集任何记录（也不会触发 `threshold`）。配合 `dirty.validator` 使用的完整示例请参见下方[自定义 SPI](#自定义-spi)。

## 内置收集器

`type = "noop"`（别名 `none`）不执行收集；`type = "log"` 记录脏数据日志并在每个收集器实例内维护本地 `AtomicLong` 计数。`threshold` 按收集器/任务实例计算，不是 Flink 或 Spark 整个作业统一执行的全局阈值，也不随 checkpoint 持久化。开启 `fail_on_threshold = true` 时，达到阈值会抛出 `DirtyRecordThresholdExceededException`（Flink 侧会包装为 `SuppressRestartsException` 以避免非持久化计数触发循环重启；Spark 任务重试仍受 `spark.task.maxFailures` 控制）。重启或重试可能重置或重放计数及收集副作用；需要持久恢复和去重保证时，由自定义收集器实现。

| log 收集器参数 | 类型 | 默认值 | 含义 |
| --- | --- | --- | --- |
| `log_level` | string | `ERROR` | 支持 `ERROR`、`WARN`、`INFO`、`DEBUG`（忽略大小写），其他非法值会在初始化阶段直接报错。 |
| `log_first_n_records` | long | `10` | 每个收集器记录前 N 条脏数据，必须大于等于零。 |
| `log_every_n_records` | long | `1000` | 同时记录每第 N 条脏数据，必须为正数；设为 `1` 明确启用逐条日志。 |
| `include_stack_trace` | boolean | `false` | 在日志消息中包含完整异常堆栈。配置了 `mask_fields` 时仅记录异常类名。 |
| `threshold` | long | `-1` | 触发阈值动作的计数；小于等于零时禁用。 |
| `fail_on_threshold` | boolean | `false` | 达到或超过正数阈值时抛出异常，否则每个收集器实例最多记录一次警告；开启时必须配置正数 `threshold`。 |
| `log_payload` | string | `false` | `false` 仅记录字段数，`fields` 记录字段名，`full` 记录值；其他非法值会在初始化阶段直接报错。 |
| `mask_fields` | 字符串列表 | `[]` | full 模式下需要掩码的非空白字段名（自动去首尾空格、忽略大小写）。 |

`type = "log"` 时，`dirty.collector` 中出现未知配置键、`null` 参数值或 `fail_on_threshold = true` 且 `threshold <= 0` 都会在初始化阶段直接报错。

log 收集器默认只输出前 10 条及之后每第 1000 条记录的诊断日志，采样在每个收集器实例内独立执行。所有记录仍逐条增加计数并判断阈值，包括未采样的记录和配置日志级别未启用的记录。只有日志级别已启用的采样记录才格式化 payload 和异常信息。关闭时，收集器按配置级别最多输出一次已观察、已记录和已抑制条数的汇总。需要逐条诊断时，可明确设置 `log_every_n_records = 1`。

不能出现在日志中的数据应保持关闭 payload 日志。如明确启用 `full` 模式，应通过 `mask_fields` 配置敏感字段掩码。`mask_fields` 会自动去除首尾空格并忽略大小写；若存在匹配不到任何表列的字段名，收集器会在首次解析权威表结构时打印一次 `WARN`。当 `mask_fields` 非空且缺少权威字段名映射时（例如缺少 schema 元数据或行字段数与 schema 不一致），log 收集器按 fail-closed 原则对所有字段值进行掩码，避免按位置回退名泄露敏感值。配置了 `mask_fields` 时，自由文本 `errorMessage` 会被脱敏为 `<redacted>`，且即使开启 `include_stack_trace = true` 也仅记录异常类名；未配置 `mask_fields` 时 `include_stack_trace` 默认为 `false`，自定义校验器仍应避免将敏感原始行值拼入 `ValidationResult` 文本。校验器必须配合有效收集器使用，不能用 `noop` 静默丢弃拒绝记录。

## 自定义 SPI

收集器通过 `DirtyRecordCollectorProvider` 的 `getType` 和 `createCollector` 提供可序列化的 `DirtyRecordCollector`。校验器实现 `DirtyDataValidator`，在 `validate(row, catalogTable)` 中返回 `ValidationResult.clean()` 或脏数据结果。将 provider 和 validator 的实现类名登记到以下服务文件：

```text
META-INF/services/org.apache.seatunnel.api.table.factory.Factory
```

初始化发生在作业规划阶段，随后将策略序列化到 worker。反序列化后不会调用 worker 端初始化回调。策略状态必须可序列化；worker 所需资源应在使用时延迟创建，不能依赖规划实例打开的临时活跃资源。每个实例必须实现其所拥有资源的 `close()` 逻辑。

将实现和服务文件打包为 JAR，并确保作业规划端及引擎 worker/translation 类加载器均可访问（例如通过 `env.jars` 配置）。收集器使用 provider 的类型名选择；校验器使用 factory identifier 或类名选择：

```hocon
env {
  jars = "file:///path/to/my-dirty-extensions.jar"
}
sink {
  Kafka {
    topic = "clean_events"
    bootstrap.servers = "kafka:9092"
    dirty.collector { type = "log", threshold = 1, fail_on_threshold = true }
    dirty.validator { type = "com.example.RequiredFieldsValidator" }
  }
}
```

## 运行边界

包装器位于 Flink 与 Spark 的真实 Sink writer 外层，仅支持单表输入及单表 writer。启用脏数据处理时，规划阶段会拒绝多个输入 CatalogTable，包括逐表 sink template 回退场景；配置和输入限制的校验先于 Sink 准备和 save-mode 副作用。实现了 `SupportMultiTableSink` 或 `MultiTableSink` 的多表能力 Sink（如 `Jdbc`、`Console`、`Doris`、`StarRocks`、`Elasticsearch`、`Iceberg`、`Paimon`、`Hudi`、`Hive` 及各类 CDC Sink，即使仅有一个输入表）会在调用 save-mode handler 之前的规划阶段被拒绝；单表 Sink（如 `Kafka`、`ClickHouseFile`、`Milvus`、`Neo4j`、`Sls`，或显式关闭 `async_write = false` 的 `Cassandra`）可正常使用。启用脏数据处理时，writer 启动阶段会拒绝 `MultiTableSinkWriter` 及通过 `SinkWriter.Context` 声明了行级错误路由或延迟终态上报的 writer（内部自发异步写入但未声明该上下文标志的连接器仍只在 `write` 前执行校验，异步写入异常原样传播）。未启用脏数据处理时，已有链路保持原有行为。

校验发生在 `write` 前。在 Flink 上，仅启用脏数据处理时才会注册 `SinkDirtyRecordCount`，用于统计被校验器拒绝的记录（不含开启 `fail_on_threshold = true` 后触发 `DirtyRecordThresholdExceededException` 直接终止任务的那一条），且被拒绝记录不再计入 `SinkWriteCount`、`SinkWriteBytes` 和 `SinkWriteQPS`；Spark 侧当前没有对应的脏数据指标。所有 delegate 写入异常原样传播，因此批量或已锁存的 flush 失败不会将当前健康记录错误收集。支持模式演进的 delegate 仍保留其模式回调和物理下游表标识，仅继承默认空 `applySchemaChange` 的 delegate 会继续丢弃不支持的模式变更事件而不推进缓存元数据，且包装器仅在具备模式演进能力的 delegate 成功应用模式变更事件后同步更新缓存的表元数据（遇到无变更后元数据的未知事件时清空缓存以 fail-closed）。提交、checkpoint、模式变更和关闭阶段的异常仍按既有生命周期传播。策略实例会在客户端/Driver 规划注入完成后（Spark 执行 `.save()` 之前）关闭，并在 worker 侧 writer 关闭、abort 或 writer 工厂构造失败时关闭；包装器不提供持久化错误存储和重放。需要持久保存拒绝记录时应使用自定义收集器。
