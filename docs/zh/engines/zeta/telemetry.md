---
sidebar_position: 14
title: 监控与指标
---

# 监控与指标

通过 `Prometheus-exports` 集成 `Metrices` 可以更好地与相关的监控平台（如 Prometheus 和 Grafana）无缝衔接，提高对 SeaTunnel
集群的监控和告警能力。

您可以在 `seatunnel.yaml` 文件中配置监控的相关设置。

以下是一个声明式配置的示例。

```yaml
seatunnel:
  engine:
    telemetry:
      metric:
        enabled: true 
```

## 指标

> [!NOTE]
> 指标接口通过 Hazelcast REST API 提供，而发行包中 `config/hazelcast.yaml` 默认**关闭**了 REST API。
> 抓取指标前，需要在每个节点的 `hazelcast.yaml` 中启用它：
>
> ```yaml
> hazelcast:
>   network:
>     rest-api:
>       enabled: true
> ```

Prometheus 的指标文本可通过 `http://{instanceHost}:5801/hazelcast/rest/instance/metrics` 获取。

OpenMetrics 的指标文本可通过 `http://{instanceHost}:8080/openmetrics` 获取。

Hazelcast REST API 也在 `http://{instanceHost}:5801/hazelcast/rest/instance/openmetrics` 提供 OpenMetrics。
使用 Hazelcast 端点时，请在 `hazelcast.yaml` 中设置 `hazelcast.network.rest-api.enabled: true`。

可用的指标包括以下类别。

注意：所有指标都有相同的标签名 `cluster`，其值为 `hazelcast.cluster-name` 的配置。

### 节点指标

| MetricName                                | Type  | Labels                                                                                                     | 描述                                  |
|-------------------------------------------|-------|------------------------------------------------------------------------------------------------------------|-------------------------------------|
| cluster_info                              | Gauge | **hazelcastVersion**，hazelcast 的版本。**master**，seatunnel 主地址。                                               | 集群信息                                |
| cluster_time                              | Gauge | **hazelcastVersion**，hazelcast 的版本。                                                                        | 集群时间                                |
| node_count                                | Gauge | -                                                                                                          | 集群节点总数                              |
| node_state                                | Gauge | **address**，服务器实例地址，例如："127.0.0.1:5801"                                                                    | seatunnel 节点是否正常                    |
| hazelcast_executor_executedCount          | Gauge | **type**，执行器的类型，包括："async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | seatunnel 集群节点的 hazelcast 执行器执行次数   |
| hazelcast_executor_isShutdown             | Gauge | **type**，执行器的类型，包括："async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | seatunnel 集群节点的 hazelcast 执行器是否关闭   |
| hazelcast_executor_isTerminated           | Gauge | **type**，执行器的类型，包括："async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | seatunnel 集群节点的 hazelcast 执行器是否终止   |
| hazelcast_executor_maxPoolSize            | Gauge | **type**，执行器的类型，包括："async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | seatunnel 集群节点的 hazelcast 执行器最大池大小  |
| hazelcast_executor_poolSize               | Gauge | **type**，执行器的类型，包括："async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | seatunnel 集群节点的 hazelcast 执行器当前池大小  |
| hazelcast_executor_queueRemainingCapacity | Gauge | **type**，执行器的类型，包括："async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | seatunnel 集群节点的 hazelcast 执行器剩余队列容量 |
| hazelcast_executor_queueSize              | Gauge | **type**，执行器的类型，包括："async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | seatunnel 集群节点的 hazelcast 执行器当前队列大小 |
| hazelcast_partition_partitionCount        | Gauge | -                                                                                                          | seatunnel 集群节点的分区数量                 |
| hazelcast_partition_activePartition       | Gauge | -                                                                                                          | seatunnel 集群节点的活跃分区数量               |
| hazelcast_partition_isClusterSafe         | Gauge | -                                                                                                          | 分区是否安全                              |
| hazelcast_partition_isLocalMemberSafe     | Gauge | -                                                                                                          | 本地成员是否安全                            |

### SeaTunnel Engine 集群健康指标

这些指标从 SeaTunnel Engine 的视角暴露集群稳定性和最近的拓扑变化，帮助运维人员回答如下问题：当前集群是否安全、最近是否发生过
master 切换、某个作业失败前是否发生过成员离开等。

这些指标仅由当前 active master 输出。因此，从 worker 节点抓取 metrics 时，可能不会包含
`seatunnel_engine_cluster_*` 指标。

这些拓扑计数器和时间戳是轻量级观测信号。每个成员都在本地内存中维护自己的计数，统计自身进程启动以来观测到的成员事件，但只有当前
active master 会输出自己的计数。计数也包含节点加入时看到的已有成员和它自己，所以单节点集群上
`seatunnel_engine_cluster_member_join_total` 为 `1`。master 切换后，该序列会切换为新 master 自己的计数，可能高于也可能低于之前的值，
并不是重置为 0；只有进程重启才会让计数从 0 开始。不要把这些值理解为持久化的、覆盖整个集群生命周期的累计总量，也不要跨 master 切换
使用 `increase()` 或 `rate()`。

| MetricName                                               | Type    | Labels | 描述 |
|----------------------------------------------------------|---------|--------|------|
| seatunnel_engine_cluster_safe                            | Gauge   | -      | SeaTunnel Engine 集群的分区状态当前是否安全 |
| seatunnel_engine_cluster_member_count                    | Gauge   | -      | SeaTunnel Engine 集群当前成员数 |
| seatunnel_engine_cluster_partition_migration_in_progress | Gauge   | -      | SeaTunnel Engine 集群当前是否正在进行分区迁移 |
| seatunnel_engine_cluster_master_change_total             | Counter | -      | 输出指标的 master 观测到的 master 切换次数 |
| seatunnel_engine_cluster_member_join_total               | Counter | -      | 输出指标的 master 观测到的成员加入次数 |
| seatunnel_engine_cluster_member_leave_total              | Counter | -      | 输出指标的 master 观测到的成员离开次数 |
| seatunnel_engine_cluster_last_master_change_timestamp_ms | Gauge   | -      | 输出指标的 master 最近一次观测到 master 切换的毫秒时间戳，未观测到时为 `0` |
| seatunnel_engine_cluster_last_member_join_timestamp_ms   | Gauge   | -      | 输出指标的 master 最近一次观测到成员加入的毫秒时间戳，未观测到时为 `0` |
| seatunnel_engine_cluster_last_member_leave_timestamp_ms  | Gauge   | -      | 输出指标的 master 最近一次观测到成员离开的毫秒时间戳，未观测到时为 `0` |

在输出指标的 master 观测到对应事件之前，`last_*_timestamp_ms` 指标保持为 `0`。master 切换是在收到成员事件或 master 被抓取时检测到的，
因此 `seatunnel_engine_cluster_master_change_total` 和 `seatunnel_engine_cluster_last_master_change_timestamp_ms` 记录的是观测到
切换的时间，相对实际切换最多可能滞后一个抓取周期。

`seatunnel_engine_cluster_member_count` 与 `node_count` 的值相同，`seatunnel_engine_cluster_safe` 与
`hazelcast_partition_isClusterSafe` 是同一个分区安全检查，区别在于输出位置。`node_count` 和 `hazelcast_partition_isClusterSafe`
由每个成员输出，可以用来发现成员之间视图不一致的情况；`seatunnel_engine_cluster_*` 指标只由 active master 输出，每个集群只有一条序列。
需要单条集群级告警时使用 `seatunnel_engine_cluster_*` 指标，需要比较各成员时使用按成员输出的指标。

`seatunnel_engine_cluster_safe` 反映的是 SeaTunnel Engine 所依赖的底层集群分区安全状态，不应被理解为完整的端到端 SeaTunnel 作业
或引擎健康信号。该指标由一次集群级安全检查得出，每次 master 抓取都会联系所有成员，因此在分区迁移进行中可能增加抓取延迟；
请据此为 master 节点设置合适的 Prometheus 抓取超时。

PromQL 示例：

```promql
# 当前集群是否安全
seatunnel_engine_cluster_safe

# 距离最近一次成员离开过去了多久；尚未观测到成员离开时不返回数据
time() * 1000 - (seatunnel_engine_cluster_last_member_leave_timestamp_ms > 0)

# 当前是否正在进行分区迁移
seatunnel_engine_cluster_partition_migration_in_progress
```

### 引擎状态存储指标

这些指标暴露 Zeta 引擎状态存储的基础大小和本地资源使用情况。当前后端是 Hazelcast IMap，因此 `backend`
标签值为 `hazelcast`。本地指标由每个节点输出，并包含 `address` 标签。如需监控某个引擎状态存储的全局
entry 总量，请在 Prometheus 中聚合 `engine_state_store_local_owned_entries`。

| MetricName                                      | Type  | Labels                                                    | 描述                                      |
|-------------------------------------------------|-------|-----------------------------------------------------------|-----------------------------------------|
| engine_state_store_local_owned_entries          | Gauge | **address**，服务器实例地址。**store**，状态存储名称。**backend**，状态存储后端。 | 当前节点上该引擎状态存储的本地 owned entry 数。       |
| engine_state_store_local_backup_entries         | Gauge | **address**，服务器实例地址。**store**，状态存储名称。**backend**，状态存储后端。 | 当前节点上该引擎状态存储的本地 backup entry 数。      |
| engine_state_store_local_heap_cost_bytes        | Gauge | **address**，服务器实例地址。**store**，状态存储名称。**backend**，状态存储后端。 | 后端支持时，当前节点上该引擎状态存储的本地堆内存成本，单位为字节。 |

PromQL 示例：

```promql
sum by (cluster, store, backend) (engine_state_store_local_owned_entries)
```

### 引擎状态存储逻辑指标

这些指标暴露特定引擎状态存储的业务语义计数。它们仅由当前 active master 输出。指标名保持 backend-neutral，
但当前实现仍会带上 `backend="hazelcast"` 标签。

| MetricName                                               | Type    | Labels                                      | 描述 |
|----------------------------------------------------------|---------|---------------------------------------------|------|
| engine_state_store_running_job_metrics_task_contexts     | Gauge   | **backend**，状态存储后端。                  | `engine_runningJobMetrics` 中当前保存的 task metric context 总数。 |
| engine_state_store_running_job_metrics_active_partition_keys | Gauge | **backend**，状态存储后端。                | `engine_runningJobMetrics` 中当前非空的顶层分桶 key 数。 |
| engine_state_store_checkpoint_monitor_jobs               | Gauge   | **backend**，状态存储后端。                  | `engine_checkpoint_monitor` 中当前跟踪的 job 数。 |
| engine_state_store_checkpoint_monitor_in_progress_checkpoints | Gauge | **backend**，状态存储后端。              | `engine_checkpoint_monitor` 中当前 in-progress checkpoint 数。 |
| engine_state_store_checkpoint_monitor_retained_history_entries | Gauge | **backend**，状态存储后端。            | `engine_checkpoint_monitor` 中当前保留的 checkpoint history 条目数。 |
| engine_state_store_finished_job_records                  | Gauge   | **store**，finished job store 名称。**backend**，状态存储后端。 | finished job 相关状态存储中的当前记录数。 |
| engine_state_store_finished_job_cleanup_total            | Counter | **store**，finished job store 名称。**backend**，状态存储后端。 | finished job 状态存储因过期而发生的清理总次数。 |
| engine_state_store_connector_jar_tracked_jars            | Gauge   | **backend**，状态存储后端。                  | `engine_connectorJarRefCounters` 中当前被跟踪的 connector jar 数。 |
| engine_state_store_connector_jar_total_references        | Gauge   | **backend**，状态存储后端。                  | `engine_connectorJarRefCounters` 中当前所有 connector jar 引用计数之和。 |

这些逻辑指标与上面的本地 Hazelcast store 指标互为补充：

- 当你想看每个节点上的数据分布和内存占用时，使用 `engine_state_store_local_*` 指标。
- 当你想看 checkpoint 积压、finished job 保留、connector jar 复用等引擎语义时，使用 `engine_state_store_*` 逻辑指标。

PromQL 示例：

```promql
# 按 store 聚合后的状态存储总 entry 数
sum by (cluster, store, backend) (engine_state_store_local_owned_entries)

# 当前 checkpoint 积压
engine_state_store_checkpoint_monitor_in_progress_checkpoints{backend="hazelcast"}

# 最近 15 分钟 finished job cleanup 增长量
increase(engine_state_store_finished_job_cleanup_total{backend="hazelcast"}[15m])

# connector jar 引用压力
engine_state_store_connector_jar_total_references{backend="hazelcast"}
```

Grafana 面板示例：

- `State Store Total Entries`

```promql
sum by (store) (engine_state_store_local_owned_entries{backend="hazelcast"})
```

- `Checkpoint In-Progress Count`

```promql
engine_state_store_checkpoint_monitor_in_progress_checkpoints{backend="hazelcast"}
```

- `Finished Job Cleanup Rate`

```promql
sum by (store) (rate(engine_state_store_finished_job_cleanup_total{backend="hazelcast"}[5m]))
```

- `Connector Jar Reference Count`

```promql
engine_state_store_connector_jar_total_references{backend="hazelcast"}
```

### 线程池状态

以下指标仅由 active master 输出；采集 worker 节点的接口不会返回这些指标。

| MetricName                          | Type    | Labels                                  | 描述                             |
|-------------------------------------|---------|-----------------------------------------|--------------------------------|
| job_thread_pool_activeCount         | Gauge   | **address**，服务器实例地址，例如："127.0.0.1:5801" | seatunnel 协调器作业执行器缓存线程池的活动线程数  |
| job_thread_pool_corePoolSize        | Gauge   | **address**，服务器实例地址，例如："127.0.0.1:5801" | seatunnel 协调器作业执行器缓存线程池的核心池大小  |
| job_thread_pool_maximumPoolSize     | Gauge   | **address**，服务器实例地址，例如："127.0.0.1:5801" | seatunnel 协调器作业执行器缓存线程池的最大池大小  |
| job_thread_pool_poolSize            | Gauge   | **address**，服务器实例地址，例如："127.0.0.1:5801" | seatunnel 协调器作业执行器缓存线程池的当前池大小  |
| job_thread_pool_queueTaskCount      | Gauge   | **address**，服务器实例地址，例如："127.0.0.1:5801" | seatunnel 协调器作业执行器缓存线程池的队列任务数  |
| job_thread_pool_completedTask_total | Counter | **address**，服务器实例地址，例如："127.0.0.1:5801" | seatunnel 协调器作业执行器缓存线程池的完成任务数  |
| job_thread_pool_task_total          | Counter | **address**，服务器实例地址，例如："127.0.0.1:5801" | seatunnel 协调器作业执行器缓存线程池的总任务数   |
| job_thread_pool_rejection_total     | Counter | **address**，服务器实例地址，例如："127.0.0.1:5801" | seatunnel 协调器作业执行器缓存线程池的拒绝任务总数 |

### ReportMetricsOperation 指标

指标快照写入和删除对同一个分桶最多尝试 10 次竞争更新。持续发生竞争时，操作会抛出
`Failed to update metrics partition ... after 10 concurrent modifications`。Worker 上报失败会记录日志，
并计入 `report_metrics_operation_total{result="failure"}`；任务上下文仍保留时，后续定时上报可以再次尝试。
待处理 Pipeline 清理在指标删除失败时会保留清理记录。这个上限限制的是竞争重试次数，单次 Hazelcast
调用的等待时间仍由其超时设置决定。指标格式和 checkpoint/savepoint 状态保持不变。

| MetricName                                        | Type    | Labels                                                                                     | 描述                                                                                   |
|---------------------------------------------------|---------|--------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------|
| report_metrics_operation_total                    | Counter | **address**，worker 实例地址，例如："127.0.0.1:5801"。**result**，取值包括："success" "failure" "interrupted" | worker 发送的 `ReportMetricsOperation` 调用总次数                                       |
| report_metrics_operation_last_payload_task_count  | Gauge   | **address**，worker 实例地址，例如："127.0.0.1:5801"                                        | 最近一次 `ReportMetricsOperation` payload 中包含的 task metrics 数量                    |
| report_metrics_operation_last_invocation_latency_ms | Gauge | **address**，worker 实例地址，例如："127.0.0.1:5801"                                        | worker 侧最近一次 `ReportMetricsOperation` 上报耗时，单位为毫秒，包含本地 metrics 收集和 worker 到 master 的调用时间 |
| report_metrics_operation_max_invocation_latency_ms  | Gauge | **address**，worker 实例地址，例如："127.0.0.1:5801"                                        | worker 启动以来观测到的 `ReportMetricsOperation` 最大上报耗时，单位为毫秒，包含本地 metrics 收集和 worker 到 master 的调用时间 |

### RequestSlotOperation 指标

这些指标暴露 master 侧的 slot 分配 RPC 路径。当作业需要执行资源时，active master 会选择候选 worker，并向这些
worker 发送 `RequestSlotOperation` 请求以预留 slot。这些指标用于帮助运维人员区分 slot 分配 RPC 变慢/失败与整体资源不足。

这些指标仅由 active master 输出。它们是聚合信号，不包含 job、worker、slot 或 resource profile 级别的标签。

| MetricName                                        | Type    | Labels                                                                                     | 描述                                                                                   |
|---------------------------------------------------|---------|--------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------|
| request_slot_operation_total                      | Counter | **address**，master 实例地址，例如："127.0.0.1:5801"。**result**，取值包括："success" "no_slot" "failure" | master 发送到 worker 的 `RequestSlotOperation` 调用总次数                               |
| request_slot_operation_last_invocation_latency_ms | Gauge   | **address**，master 实例地址，例如："127.0.0.1:5801"                                        | master 侧最近一次 `RequestSlotOperation` 调用耗时，单位为毫秒，包含 master 到 worker 的调用时间 |
| request_slot_operation_max_invocation_latency_ms  | Gauge   | **address**，master 实例地址，例如："127.0.0.1:5801"                                        | master 启动以来观测到的 `RequestSlotOperation` 最大调用耗时，单位为毫秒，包含 master 到 worker 的调用时间 |

`result` 标签含义如下：

- `success`：worker 返回了已分配的 slot。
- `no_slot`：请求到达 worker 并正常完成，但 worker 未返回合适的 slot。若该结果持续增加，可能表示 master 侧的
  worker 资源视图与 worker 当前 slot 状态存在偏差，或者在 pre-check 与请求执行之间并发分配消耗了 slot。
- `failure`：master 到 worker 的调用失败，或 operation 异常完成。

### 作业信息详细

该指标仅由 active master 输出，且只能按状态统计聚合数量，不带按作业区分的标签，因此无法用于针对某个具体作业（按 ID 或名称）的告警，只能用于类似 `job_count{type="failed"}` 这种集群级别的总量告警。

| MetricName | Type  | Labels                                                                                                  | 描述                  |
|------------|-------|---------------------------------------------------------------------------------------------------------|---------------------|
| job_count  | Gauge | **type**，作业的类型，包括："canceled" "cancelling" "created" "failed" "failing" "finished" "pending" "running" "scheduled" | seatunnel 集群的所有作业计数 |

### JVM 指标

| MetricName                                 | Type    | Labels                                                                                                        | 描述                                     |
|--------------------------------------------|---------|---------------------------------------------------------------------------------------------------------------|----------------------------------------|
| jvm_threads_current                        | Gauge   | -                                                                                                             | JVM 的当前线程数                             |
| jvm_threads_daemon                         | Gauge   | -                                                                                                             | JVM 的守护线程数                             |
| jvm_threads_peak                           | Gauge   | -                                                                                                             | JVM 的峰值线程数                             |
| jvm_threads_started_total                  | Counter | -                                                                                                             | JVM 启动的线程总数                            |
| jvm_threads_deadlocked                     | Gauge   | -                                                                                                             | JVM 线程在等待获取对象监视器或拥有的可拥有同步器时处于死锁状态的周期数  |
| jvm_threads_deadlocked_monitor             | Gauge   | -                                                                                                             | JVM 线程在等待获取对象监视器时处于死锁状态的周期数            |
| jvm_threads_state                          | Gauge   | **state**，JVM 线程的状态，包括："NEW" "TERMINATED" "RUNNABLE" "BLOCKED" "WAITING" "TIMED_WAITING" "UNKNOWN"            | 按状态分类的线程当前计数                           |
| jvm_classes_currently_loaded               | Gauge   | -                                                                                                             | JVM 中当前加载的类的数量                         |
| jvm_classes_loaded_total                   | Counter | -                                                                                                             | 自 JVM 开始执行以来加载的类的总数                    |
| jvm_classes_unloaded_total                 | Counter | -                                                                                                             | 自 JVM 开始执行以来卸载的类的总数                    |
| jvm_memory_pool_allocated_bytes_total      | Counter | **pool**，包括："Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace" | 在给定 JVM 内存池中分配的总字节数。仅在垃圾收集后更新，而不是持续更新。 |
| jvm_gc_collection_seconds_count            | Summary | **gc**，包括："PS Scavenge" "PS MarkSweep"                                                                        | 在给定 JVM 垃圾收集器中花费的时间（以秒为单位）             |
| jvm_gc_collection_seconds_sum              | Summary | **gc**，包括："PS Scavenge" "PS MarkSweep"                                                                        | 在给定 JVM 垃圾收集器中花费的时间（以秒为单位）             |
| jvm_info                                   | Gauge   | **runtime**，例如：“Java(TM) SE Runtime Environment”。**供应商**，例如：“Oracle Corporation”。**版本**，例如：“11.0.22+7”       | VM 版本信息                                |
| process_cpu_seconds_total                  | Counter | -                                                                                                             | 用户和系统 CPU 时间总计，以秒为单位                   |
| process_start_time_seconds                 | Gauge   | -                                                                                                             | 进程自 Unix 纪元以来的启动时间，以秒为单位               |
| process_open_fds                           | Gauge   | -                                                                                                             | 打开的文件描述符数量                             |
| process_max_fds                            | Gauge   | -                                                                                                             | 最大打开的文件描述符数量                           |
| jvm_memory_objects_pending_finalization    | Gauge   | -                                                                                                             | 等待最终化队列中的对象数量                          |
| jvm_memory_bytes_used                      | Gauge   | **area**，包括： "heap" "noheap"                                                                                  | 给定 JVM 内存区域使用的字节数                      |
| jvm_memory_bytes_committed                 | Gauge   | **area**，包括： "heap" "noheap"                                                                                  | 给定 JVM 内存区域的提交字节数                      |
| jvm_memory_bytes_max                       | Gauge   | **area**，包括： "heap" "noheap"                                                                                  | 给定 JVM 内存区域的最大字节数                      |
| jvm_memory_bytes_init                      | Gauge   | **area**，包括： "heap" "noheap"                                                                                  | 给定 JVM 内存区域的初始字节数                      |
| jvm_memory_pool_bytes_used                 | Gauge   | **pool**，包括："Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace" | 给定 JVM 内存池使用的字节数                       |
| jvm_memory_pool_bytes_committed            | Gauge   | **pool**，包括："Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"    | 给定 JVM 内存池的提交字节数                       |
| jvm_memory_pool_bytes_max                  | Gauge   | **pool**，包括："Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"    | 给定 JVM 内存池的最大字节数                       |
| jvm_memory_pool_bytes_init                 | Gauge   | **pool**，包括："Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"    | 给定 JVM 内存池的初始字节数                       |
| jvm_memory_pool_allocated_bytes_created    | Gauge   | **pool**，包括："Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"    | 给定 JVM 内存池中创建的总字节数。仅在 GC 后更新，而不是持续更新   |
| jvm_memory_pool_collection_used_bytes      | Gauge   | **pool**，包括："PS Eden Space" "PS Old Gen" "PS Survivor Space"                                                      | 给定 JVM 内存池在最后一次回收后的使用字节数               |
| jvm_memory_pool_collection_committed_bytes | Gauge   | **pool**，包括："PS Eden Space" "PS Old Gen" "PS Survivor Space"                                                      | 给定 JVM 内存池在最后一次回收后的提交字节数               |
| jvm_memory_pool_collection_max_bytes       | Gauge   | **pool**，包括："PS Eden Space" "PS Old Gen" "PS Survivor Space"                                                      | 给定 JVM 内存池在最后一次回收后的最大字节数               |
| jvm_memory_pool_collection_init_bytes      | Gauge   | **pool**，包括："PS Eden Space" "PS Old Gen" "PS Survivor Space"                                                      | 给定 JVM 内存池在最后一次回收后的初始字节数               |
| jvm_buffer_pool_used_bytes                 | Gauge   | **pool**，包括："direct" "mapped"                                                                                    | 给定 JVM 缓冲池使用的字节数                       |
| jvm_buffer_pool_capacity_bytes             | Gauge   | **pool**，包括："direct" "mapped"                                                                                    | 给定 JVM 缓冲池的字节容量                        |
| jvm_buffer_pool_used_buffers               | Gauge   | **pool**，包括："direct" "mapped"                                                                                     | 给定 JVM 缓冲池使用的缓冲区                       |

## 通过 Prometheus 和 Grafana 进行集群监控

### 安装 Prometheus

有关如何设置 Prometheus 服务器的指南，请访问
[安装](https://prometheus.io/docs/prometheus/latest/installation)

### 配置 Prometheus

将 SeaTunnel 实例指标导出添加到 `/etc/prometheus/prometheus.yaml` 中。例如：

```yaml
global:
  # 从此作业中抓取目标的频率。
  scrape_interval: 15s
scrape_configs:
  # 默认分配给抓取指标的作业名称。
  - job_name: 'seatunnel'
    scrape_interval: 5s
    # 指标导出路径（由 Jetty HTTP 服务器提供；仅当开启了 Hazelcast rest-api 时，
    # 才使用 5801 端口上的 /hazelcast/rest/instance/metrics）
    metrics_path: /metrics
    # 此作业静态配置的目标列表。
    static_configs:
      # 静态配置中指定的目标。
      - targets: [ 'localhost:8080' ]
      # 为从目标抓取的所有指标分配的标签。
      # labels: [<labelName>:<labelValue>]
```

### 安装 Grafana

有关如何设置 Grafana 服务器的指南，请访问
[安装](https://grafana.com/docs/grafana/latest/setup-grafana/installation)

#### 监控仪表板

- 在 Grafana 中添加 Prometheus 数据源。
- 将 `Seatunnel Cluster` 监控仪表板 JSON 导入到 Grafana 中。

监控[效果图](../../../images/grafana.png)

### 固定 slot 容量与作业状态

启用监控后，当前 Active Master 提供以下 Gauge 指标，标签为 `cluster`。

| 指标 | 含义 |
| --- | --- |
| `seatunnel_cluster_slots_total` | 所有已注册 Worker 的固定 slot 总数 |
| `seatunnel_cluster_slots_assigned` | 已分配的固定 slot 数 |
| `seatunnel_cluster_slots_unassigned` | 未分配的固定 slot 数 |

同一次采集使用同一组 Worker 心跳快照，总数等于已分配数加未分配数。该快照可能滞后于实时分配，且不按 Worker 标签过滤。
固定 slot 集群尚无 Worker 注册时，三个指标均为零。动态或混合模式没有固定容量上限，因此省略这三个指标。备用 Master 和 Worker 也不输出这些指标。

按作业采集状态会增加时间序列数量和历史查询开销，默认关闭。要在切主后继续采集，请在每个候选 Master 上配置以下选项。

```yaml
seatunnel:
  engine:
    telemetry:
      metric:
        enabled: true
        job-status-enabled: true
```

| Gauge 指标 | 标签 | 含义 |
| --- | --- | --- |
| `seatunnel_job_status` | `cluster`、`job_id`、`job_name` | 本次提交的状态码 |
| `seatunnel_job_submit_time_seconds` | `cluster`、`job_id`、`job_name` | 以秒为单位的提交时间戳（Unix 时间） |
| `seatunnel_job_terminal_metrics_truncated` | `cluster` | 候选终态记录超过 1000 条时为 1，否则为 0 |

状态码独立于 Java 枚举的声明顺序。

| 状态码 | 状态 | 状态码 | 状态 |
| --- | --- | --- | --- |
| 0 | 未知或 `UNKNOWABLE` | 1 | `INITIALIZING` |
| 2 | `CREATED` | 3 | `PENDING` |
| 4 | `SCHEDULED` | 5 | `RUNNING` |
| 6 | `FAILING` | 7 | `FAILED` |
| 8 | `DOING_SAVEPOINT` | 9 | `SAVEPOINT_DONE` |
| 10 | `CANCELING` | 11 | `CANCELED` |
| 12 | `FINISHED` | | |

Prometheus 和 OpenMetrics 使用相同的采集器。切主后，由新 Active Master 根据当前协调器状态和保留的历史记录重新生成指标。采集器不缓存结果。
同一作业 ID 只输出一次，运行状态优先于等待和历史状态。仅包含最近五分钟结束且仍有记录的终态作业，每次最多输出 1000 条。
协调器持有的终态记录优先，且计入同一上限。历史记录按作业 ID 升序选取，无法保证包含最近结束的全部作业。实时 ID 与历史 ID 重叠时，截断标志可能保守地报告溢出。

分页限制返回量，数据所在节点仍需扫描历史记录。查询只返回选中的 ID 和六个状态字段，省略嵌套任务状态与错误详情。
选择 ID 和读取字段分两次进行，记录在此期间可能变化或过期。原有 `job_count`、REST 历史记录和 `history-job-expire-minutes` 的行为保持不变。

使用 `seatunnel_job_status == 7` 识别近期失败的提交，同时监控 `seatunnel_job_terminal_metrics_truncated == 1`。
终态序列消失可能由五分钟窗口到期、历史清理或分页变化引起，不能据此判断作业已恢复。

作业名称只用于展示。若要仅对逻辑作业的当前提交告警，提交端需维护当前作业 ID。例如，提交端自行提供
`seatunnel_current_job{cluster, job_id, job_name}=1` 时，可使用以下 PromQL。

```promql
(seatunnel_job_status == 7)
and on (cluster, job_id, job_name) (seatunnel_current_job == 1)
```

请按业务恢复策略更新这份映射，例如确认新提交已经运行后再切换 ID。仅凭同名作业中最新可见的提交无法可靠识别当前执行。
