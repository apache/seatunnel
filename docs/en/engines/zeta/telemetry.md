---
sidebar_position: 14
---

# Telemetry

Integrating `Metrices` through `Prometheus-exports` can better seamlessly connect to related monitoring platforms such
as Prometheus and Grafana, improving the ability to monitor and alarm of the SeaTunnel cluster.

You can configure telemetry's configurations in the `seatunnel.yaml` file.

The following is an example declarative configuration.

```yaml
seatunnel:
  engine:
    telemetry:
      metric:
        enabled: true # Whether open metrics export
```

## Metrics

> [!NOTE]
> The metrics endpoints are served through the Hazelcast REST API, which is **disabled by default** in the shipped
> `config/hazelcast.yaml`. Before scraping, enable it in `hazelcast.yaml` on every node:
>
> ```yaml
> hazelcast:
>   network:
>     rest-api:
>       enabled: true
> ```

The metric text of prometheus can be obtained from `http://{instanceHost}:5801/hazelcast/rest/instance/metrics`.

The metric text of openMetrics can be obtained from `http://{instanceHost}:8080/openmetrics`.

The Hazelcast REST API also serves OpenMetrics at `http://{instanceHost}:5801/hazelcast/rest/instance/openmetrics`.
Set `hazelcast.network.rest-api.enabled: true` in `hazelcast.yaml` to use the Hazelcast endpoints.

Available metrics include the following categories.

Note: All metrics both have the same labelName `cluster`, that's value is the config of `hazelcast.cluster-name`.

### Node Metrics

| MetricName                                | Type  | Labels                                                                                                                             | DESCRIPTION                                                             |
|-------------------------------------------|-------|------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------|
| cluster_info                              | Gauge | **hazelcastVersion**, the version of hazelcast. **master**, seatunnel master address.                                              | Cluster info                                                            |
| cluster_time                              | Gauge | **hazelcastVersion**, the version of hazelcast.                                                                                    | Cluster time                                                            |
| node_count                                | Gauge | -                                                                                                                                  | Cluster node total count                                                |
| node_state                                | Gauge | **address**, server instance address,for example: "127.0.0.1:5801"                                                                 | Whether is up of seatunnel node                                         |
| hazelcast_executor_executedCount          | Gauge | **type**, the type of executor, including: "async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | The hazelcast executor executedCount of seatunnel cluster node          |
| hazelcast_executor_isShutdown             | Gauge | **type**, the type of executor, including: "async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | The hazelcast executor isShutdown of seatunnel cluster node             |
| hazelcast_executor_isTerminated           | Gauge | **type**, the type of executor, including: "async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | The hazelcast executor isTerminated of seatunnel cluster node           |
| hazelcast_executor_maxPoolSize            | Gauge | **type**, the type of executor, including: "async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | The hazelcast executor maxPoolSize of seatunnel cluster node            |
| hazelcast_executor_poolSize               | Gauge | **type**, the type of executor, including: "async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | The hazelcast executor poolSize of seatunnel cluster node               |
| hazelcast_executor_queueRemainingCapacity | Gauge | **type**, the type of executor, including: "async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | The hazelcast executor queueRemainingCapacity of seatunnel cluster node |
| hazelcast_executor_queueSize              | Gauge | **type**, the type of executor, including: "async" "client" "clientBlocking" "clientQuery" "io" "offloadable" "scheduled" "system" | The hazelcast executor queueSize of seatunnel cluster node              |
| hazelcast_partition_partitionCount        | Gauge | -                                                                                                                                  | The partitionCount of seatunnel cluster node                            |
| hazelcast_partition_activePartition       | Gauge | -                                                                                                                                  | The activePartition of seatunnel cluster node                           |
| hazelcast_partition_isClusterSafe         | Gauge | -                                                                                                                                  | Whether is cluster safe of partition                                    |
| hazelcast_partition_isLocalMemberSafe     | Gauge | -                                                                                                                                  | Whether is local member safe of partition                               |

### SeaTunnel Engine Cluster Health Metrics

These metrics expose a SeaTunnel Engine view of cluster stability and recent topology changes. They are intended to
help operators answer questions such as whether the cluster is safe now, whether a master change happened recently,
or whether a member left shortly before a job failure.

These metrics are exported by the active master only. A worker metrics scrape may not contain the
`seatunnel_engine_cluster_*` metrics.

The topology counters and timestamps are lightweight observability signals. Every member keeps its own tally in
local memory, counting the membership events it has observed since its process started, and only the active master
exports its tally. A tally also counts the members a node sees when it joins, including itself, so
`seatunnel_engine_cluster_member_join_total` is `1` on a single-node cluster. After a master failover the series
switches to the tally of the new master, which can be higher or lower than the previous value, so it is not a reset
to zero. Only a process restart starts a tally from zero. Do not read these values as durable cluster-lifetime
totals, and do not rely on `increase()` or `rate()` across a master change.

| MetricName                                               | Type    | Labels | DESCRIPTION                                                                                     |
|----------------------------------------------------------|---------|--------|-------------------------------------------------------------------------------------------------|
| seatunnel_engine_cluster_safe                            | Gauge   | -      | Whether the SeaTunnel Engine cluster partition state is currently safe                          |
| seatunnel_engine_cluster_member_count                    | Gauge   | -      | The current SeaTunnel Engine cluster member count                                               |
| seatunnel_engine_cluster_partition_migration_in_progress | Gauge   | -      | Whether SeaTunnel Engine cluster partition migration is currently in progress                   |
| seatunnel_engine_cluster_master_change_total             | Counter | -      | The number of master changes observed by the exporting master                                   |
| seatunnel_engine_cluster_member_join_total               | Counter | -      | The number of member joins observed by the exporting master                                     |
| seatunnel_engine_cluster_member_leave_total              | Counter | -      | The number of member leaves observed by the exporting master                                    |
| seatunnel_engine_cluster_last_master_change_timestamp_ms | Gauge   | -      | The epoch milliseconds at which the exporting master last observed a master change, `0` if none |
| seatunnel_engine_cluster_last_member_join_timestamp_ms   | Gauge   | -      | The epoch milliseconds at which the exporting master last observed a member join, `0` if none   |
| seatunnel_engine_cluster_last_member_leave_timestamp_ms  | Gauge   | -      | The epoch milliseconds at which the exporting master last observed a member leave, `0` if none  |

The `last_*_timestamp_ms` gauges stay `0` until the exporting master has observed the event. A master change is
detected when a membership event arrives or when the master is scraped, so
`seatunnel_engine_cluster_master_change_total` and `seatunnel_engine_cluster_last_master_change_timestamp_ms` record
when the change was observed and can lag the change itself by up to one scrape interval.

`seatunnel_engine_cluster_member_count` has the same value as `node_count`, and `seatunnel_engine_cluster_safe` is the
same partition safety check as `hazelcast_partition_isClusterSafe`. They differ in where they are exported.
`node_count` and `hazelcast_partition_isClusterSafe` come from every member, which makes members with inconsistent
views visible. The `seatunnel_engine_cluster_*` gauges come from the active master only and give one series per
cluster. Use the `seatunnel_engine_cluster_*` gauges for a single cluster-level alert and the per-member metrics to
compare members.

`seatunnel_engine_cluster_safe` reflects the underlying cluster partition safety state used by SeaTunnel Engine. It
should not be interpreted as a full end-to-end SeaTunnel job or engine health signal. It is backed by a cluster-wide
safety check that contacts every member on each master scrape, so it can add scrape latency while a partition
migration is in progress; size the Prometheus scrape timeout for the master accordingly.

Example PromQL:

```promql
# Is the cluster safe right now?
seatunnel_engine_cluster_safe

# How long ago did a member last leave? Returns no data while no leave has been observed.
time() * 1000 - (seatunnel_engine_cluster_last_member_leave_timestamp_ms > 0)

# Was partition migration in progress?
seatunnel_engine_cluster_partition_migration_in_progress
```

### Engine State Store Metrics

These metrics expose the basic size and local resource usage of Zeta engine state stores. The current backend is
Hazelcast IMap, so the `backend` label value is `hazelcast`. Local metrics are emitted by each node with the
`address` label. To monitor the total entry count of an engine state store, aggregate
`engine_state_store_local_owned_entries` in Prometheus.

| MetricName                                      | Type  | Labels                                                                      | DESCRIPTION                                                                 |
|-------------------------------------------------|-------|-----------------------------------------------------------------------------|-----------------------------------------------------------------------------|
| engine_state_store_local_owned_entries          | Gauge | **address**, server instance address. **store**, state store name. **backend**, state store backend. | Local owned entries of an engine state store on this node.                  |
| engine_state_store_local_backup_entries         | Gauge | **address**, server instance address. **store**, state store name. **backend**, state store backend. | Local backup entries of an engine state store on this node.                 |
| engine_state_store_local_heap_cost_bytes        | Gauge | **address**, server instance address. **store**, state store name. **backend**, state store backend. | Local heap cost in bytes when the backend exposes it.                       |

Example PromQL:

```promql
sum by (cluster, store, backend) (engine_state_store_local_owned_entries)
```

### Engine State Store Logical Metrics

These metrics expose business-aware logical counts for special engine state stores. They are exported by the active
master only. The metric names remain backend-neutral, while the current implementation still labels them with
`backend="hazelcast"`.

| MetricName                                               | Type    | Labels                                      | DESCRIPTION                                                           |
|----------------------------------------------------------|---------|---------------------------------------------|-----------------------------------------------------------------------|
| engine_state_store_running_job_metrics_task_contexts     | Gauge   | **backend**, state store backend.           | Total task metric contexts currently stored in `engine_runningJobMetrics`. |
| engine_state_store_running_job_metrics_active_partition_keys | Gauge | **backend**, state store backend.           | Active top-level partition buckets currently stored in `engine_runningJobMetrics`. |
| engine_state_store_checkpoint_monitor_jobs               | Gauge   | **backend**, state store backend.           | Job count currently tracked in `engine_checkpoint_monitor`.          |
| engine_state_store_checkpoint_monitor_in_progress_checkpoints | Gauge | **backend**, state store backend.       | In-progress checkpoint count currently tracked in `engine_checkpoint_monitor`. |
| engine_state_store_checkpoint_monitor_retained_history_entries | Gauge | **backend**, state store backend.     | Retained checkpoint history entries currently tracked in `engine_checkpoint_monitor`. |
| engine_state_store_finished_job_records                  | Gauge   | **store**, finished job store name. **backend**, state store backend. | Current record count in finished job stores. |
| engine_state_store_finished_job_cleanup_total            | Counter | **store**, finished job store name. **backend**, state store backend. | Total cleanup events observed from finished job store expiration. |
| engine_state_store_connector_jar_tracked_jars            | Gauge   | **backend**, state store backend.           | Current tracked connector jar count in `engine_connectorJarRefCounters`. |
| engine_state_store_connector_jar_total_references        | Gauge   | **backend**, state store backend.           | Sum of connector jar reference counts in `engine_connectorJarRefCounters`. |

Logical metrics complement the local Hazelcast store metrics above:

- Use `engine_state_store_local_*` metrics when you want to understand data distribution and memory usage on each node.
- Use `engine_state_store_*` logical metrics when you want to understand engine semantics such as checkpoint backlog, finished-job retention, or connector jar reuse.

Example PromQL:

```promql
# Total state store entries by store
sum by (cluster, store, backend) (engine_state_store_local_owned_entries)

# Current checkpoint backlog
engine_state_store_checkpoint_monitor_in_progress_checkpoints{backend="hazelcast"}

# Finished-job cleanup growth over the last 15 minutes
increase(engine_state_store_finished_job_cleanup_total{backend="hazelcast"}[15m])

# Connector jar reference pressure
engine_state_store_connector_jar_total_references{backend="hazelcast"}
```

Example Grafana panels:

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

### Thread Pool Status

These metrics are exported by the active master only; scraping a worker node's endpoint will not return them.

| MetricName                          | Type    | Labels                                                             | DESCRIPTION                                                                    |
|-------------------------------------|---------|--------------------------------------------------------------------|--------------------------------------------------------------------------------|
| job_thread_pool_activeCount         | Gauge   | **address**, server instance address,for example: "127.0.0.1:5801" | The activeCount of seatunnel coordinator job's executor cached thread pool     |
| job_thread_pool_corePoolSize        | Gauge   | **address**, server instance address,for example: "127.0.0.1:5801" | The corePoolSize of seatunnel coordinator job's executor cached thread pool    |
| job_thread_pool_maximumPoolSize     | Gauge   | **address**, server instance address,for example: "127.0.0.1:5801" | The maximumPoolSize of seatunnel coordinator job's executor cached thread pool |
| job_thread_pool_poolSize            | Gauge   | **address**, server instance address,for example: "127.0.0.1:5801" | The poolSize of seatunnel coordinator job's executor cached thread pool        |
| job_thread_pool_queueTaskCount      | Gauge   | **address**, server instance address,for example: "127.0.0.1:5801" | The queueTaskCount of seatunnel coordinator job's executor cached thread pool  |
| job_thread_pool_completedTask_total | Counter | **address**, server instance address,for example: "127.0.0.1:5801" | The completedTask of seatunnel coordinator job's executor cached thread pool   |
| job_thread_pool_task_total          | Counter | **address**, server instance address,for example: "127.0.0.1:5801" | The taskCount of seatunnel coordinator job's executor cached thread pool       |
| job_thread_pool_rejection_total     | Counter | **address**, server instance address,for example: "127.0.0.1:5801" | The rejectionCount of seatunnel coordinator job's executor cached thread pool  |

### Report Metrics Operation

Metrics snapshot writes and deletions attempt at most 10 conditional updates per bucket. If contention
persists, the operation fails with `Failed to update metrics partition ... after 10 concurrent
modifications`. A failed worker report is logged and counted in
`report_metrics_operation_total{result="failure"}`; subsequent scheduled reports can retry while
the task context is retained. Pending pipeline cleanup retains its record when metrics deletion
fails. This limit bounds conflict retries, not network latency: individual Hazelcast invocations
still use their configured timeouts. The metrics format and checkpoint/savepoint state are unchanged.

| MetricName                                        | Type    | Labels                                                                                              | DESCRIPTION                                                                                                      |
|---------------------------------------------------|---------|-----------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------|
| report_metrics_operation_total                    | Counter | **address**, worker instance address,for example: "127.0.0.1:5801". **result**, one of "success" "failure" "interrupted" | The total number of `ReportMetricsOperation` invocations sent by a worker                                       |
| report_metrics_operation_last_payload_task_count  | Gauge   | **address**, worker instance address,for example: "127.0.0.1:5801"                                 | The number of task metrics included in the most recent `ReportMetricsOperation` payload sent by a worker        |
| report_metrics_operation_last_invocation_latency_ms | Gauge | **address**, worker instance address,for example: "127.0.0.1:5801"                                 | The most recent worker-side `ReportMetricsOperation` reporting latency in milliseconds, including local metrics collection and worker-to-master invocation |
| report_metrics_operation_max_invocation_latency_ms  | Gauge | **address**, worker instance address,for example: "127.0.0.1:5801"                                 | The maximum observed worker-side `ReportMetricsOperation` reporting latency in milliseconds since the worker started, including local metrics collection and worker-to-master invocation |

### Request Slot Operation

These metrics expose the master-side slot allocation RPC path. When a job needs execution
resources, the active master selects candidate workers and sends `RequestSlotOperation` requests to
reserve slots on those workers. They are intended to help operators distinguish slow or failed slot
allocation RPCs from general resource shortage.

These metrics are exported by the active master only. They are aggregate signals and do not include
job, worker, slot, or resource-profile labels.

| MetricName                                           | Type    | Labels                                                                                                          | DESCRIPTION                                                                                                      |
|------------------------------------------------------|---------|-----------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------|
| request_slot_operation_total                         | Counter | **address**, master instance address,for example: "127.0.0.1:5801". **result**, one of "success" "no_slot" "failure" | The total number of `RequestSlotOperation` invocations sent by the master to workers                            |
| request_slot_operation_last_invocation_latency_ms    | Gauge   | **address**, master instance address,for example: "127.0.0.1:5801"                                              | The most recent master-side `RequestSlotOperation` invocation latency in milliseconds, including master-to-worker invocation |
| request_slot_operation_max_invocation_latency_ms     | Gauge   | **address**, master instance address,for example: "127.0.0.1:5801"                                              | The maximum observed master-side `RequestSlotOperation` invocation latency in milliseconds since the master started, including master-to-worker invocation |

The `result` label has the following meanings:

- `success`: the worker returned an assigned slot.
- `no_slot`: the request reached a worker and completed, but the worker did not return a suitable
  slot. A sustained increase may indicate that the master's worker-resource view and the worker's
  current slot state are diverging, or that concurrent allocation is consuming slots between
  pre-check and request execution.
- `failure`: the master-to-worker invocation failed or the operation completed exceptionally.

### Job info detail

This metric is exported by the active master only. It reports only an aggregate count per status and has no per-job label, so it cannot be used to alert on a specific job by ID or name -- only on cluster-wide totals such as `job_count{type="failed"}`.

| MetricName | Type  | Labels                                                                                                                      | DESCRIPTION                         |
|------------|-------|-----------------------------------------------------------------------------------------------------------------------------|-------------------------------------|
| job_count  | Gauge | **type**, the type of job, including: "canceled" "cancelling" "created" "failed" "failing" "finished" "pending" "running" "scheduled" | All job counts of seatunnel cluster |

### JVM Metrics

| MetricName                                 | Type    | Labels                                                                                                                                                | DESCRIPTION                                                                                            |
|--------------------------------------------|---------|-------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------|
| jvm_threads_current                        | Gauge   | -                                                                                                                                                     | Current thread count of a JVM                                                                          |
| jvm_threads_daemon                         | Gauge   | -                                                                                                                                                     | Daemon thread count of a JVM                                                                           |
| jvm_threads_peak                           | Gauge   | -                                                                                                                                                     | Peak thread count of a JVM                                                                             |
| jvm_threads_started_total                  | Counter | -                                                                                                                                                     | Started thread count of a JVM                                                                          |
| jvm_threads_deadlocked                     | Gauge   | -                                                                                                                                                     | Cycles of JVM-threads that are in deadlock waiting to acquire object monitors or ownable synchronizers |
| jvm_threads_deadlocked_monitor             | Gauge   | -                                                                                                                                                     | Cycles of JVM-threads that are in deadlock waiting to acquire object monitors                          |
| jvm_threads_state                          | Gauge   | **state**, the state of jvm thread, including: "NEW" "TERMINATED" "RUNNABLE" "BLOCKED" "WAITING" "TIMED_WAITING" "UNKNOWN"                            | Current count of threads by state                                                                      |
| jvm_classes_currently_loaded               | Gauge   | -                                                                                                                                                     | The number of classes that are currently loaded in the JVM                                             |
| jvm_classes_loaded_total                   | Counter | -                                                                                                                                                     | The total number of classes that have been loaded since the JVM has started execution                  |
| jvm_classes_unloaded_total                 | Counter | -                                                                                                                                                     | The total number of classes that have been unloaded since the JVM has started execution                |
| jvm_memory_pool_allocated_bytes_total      | Counter | **pool**,including: "Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"                                 | Total bytes allocated in a given JVM memory pool. Only updated after GC, not continuously              |
| jvm_gc_collection_seconds_count            | Summary | **gc**,including: "PS Scavenge" "PS MarkSweep"                                                                                                        | Time spent in a given JVM garbage collector in seconds                                                 |
| jvm_gc_collection_seconds_sum              | Summary | **gc**,including: "PS Scavenge" "PS MarkSweep"                                                                                                        | Time spent in a given JVM garbage collector in seconds                                                 |
| jvm_info                                   | Gauge   | **runtime**, for example: "Java(TM) SE Runtime Environment". **vendor**, for example: "Oracle Corporation". **version** ,for example: "11.0.22+7"    | VM version info                                                                                        |
| process_cpu_seconds_total                  | Counter | -                                                                                                                                                     | Total user and system CPU time spent in seconds                                                        |
| process_start_time_seconds                 | Gauge   | -                                                                                                                                                     | Start time of the process since unix epoch in seconds                                                  |
| process_open_fds                           | Gauge   | -                                                                                                                                                     | Number of open file descriptors                                                                        |
| process_max_fds                            | Gauge   | -                                                                                                                                                     | Maximum number of open file descriptors                                                                |
| jvm_memory_objects_pending_finalization    | Gauge   | -                                                                                                                                                     | The number of objects waiting in the finalizer queue                                                   |
| jvm_memory_bytes_used                      | Gauge   | **area**, including: "heap" "noheap"                                                                                                                  | Used bytes of a given JVM memory area                                                                  |
| jvm_memory_bytes_committed                 | Gauge   | **area**, including: "heap" "noheap"                                                                                                                  | Committed (bytes) of a given JVM memory area                                                           |
| jvm_memory_bytes_max                       | Gauge   | **area**, including:"heap" "noheap"                                                                                                                   | Max (bytes) of a given JVM memory area                                                                 |
| jvm_memory_bytes_init                      | Gauge   | **area**, including:"heap" "noheap"                                                                                                                   | Initial bytes of a given JVM memory area                                                               |
| jvm_memory_pool_bytes_used                 | Gauge   | **pool**, including: "Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"                                | Used bytes of a given JVM memory pool                                                                  |
| jvm_memory_pool_bytes_committed            | Gauge   | **pool**, including: "Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"                                | Committed bytes of a given JVM memory pool                                                             |
| jvm_memory_pool_bytes_max                  | Gauge   | **pool**, including: "Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"                                | Max bytes of a given JVM memory pool                                                                   |
| jvm_memory_pool_bytes_init                 | Gauge   | **pool**, including: "Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"                                | Initial bytes of a given JVM memory pool                                                               |
| jvm_memory_pool_allocated_bytes_created    | Gauge   | **pool**, including: "Code Cache" "PS Eden Space" "PS Old Gen" "PS Survivor Space" "Compressed Class Space" "Metaspace"                                | Total bytes allocated in a given JVM memory pool. Only updated after GC, not continuously              |
| jvm_memory_pool_collection_used_bytes      | Gauge   | **pool**, including: "PS Eden Space" "PS Old Gen" "PS Survivor Space"                                                                                  | Used bytes after last collection of a given JVM memory pool                                            |
| jvm_memory_pool_collection_committed_bytes | Gauge   | **pool**, including: "PS Eden Space" "PS Old Gen" "PS Survivor Space"                                                                                  | Committed after last collection bytes of a given JVM memory pool                                       |
| jvm_memory_pool_collection_max_bytes       | Gauge   | **pool**, including: "PS Eden Space" "PS Old Gen" "PS Survivor Space"                                                                                  | Max bytes after last collection of a given JVM memory pool                                             |
| jvm_memory_pool_collection_init_bytes      | Gauge   | **pool**, including: "PS Eden Space" "PS Old Gen" "PS Survivor Space"                                                                                  | Initial after last collection bytes of a given JVM memory pool                                         |
| jvm_buffer_pool_used_bytes                 | Gauge   | **pool**, including: "direct" "mapped"                                                                                                                | Used bytes of a given JVM buffer pool                                                                  |
| jvm_buffer_pool_capacity_bytes             | Gauge   | **pool**, including: "direct" "mapped"                                                                                                                | Bytes capacity of a given JVM buffer pool                                                              |
| jvm_buffer_pool_used_buffers               | Gauge   | **pool**, including: "direct" "mapped"                                                                                                                | Used buffers of a given JVM buffer pool                                                                |


### Fixed-slot capacity and per-job status

The active master exports the following fixed-slot gauges whenever telemetry is enabled:

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `seatunnel_cluster_slots_total` | Gauge | `cluster` | Total fixed slots across all registered workers |
| `seatunnel_cluster_slots_assigned` | Gauge | `cluster` | Assigned fixed slots |
| `seatunnel_cluster_slots_unassigned` | Gauge | `cluster` | Unassigned fixed slots |

All three values come from the same observed worker profiles and satisfy `total = assigned + unassigned`
within a scrape. They reflect the master's latest heartbeat-derived view, not an atomic cluster-wide
resource reservation. Worker tags do not filter these cluster totals. Dynamic-slot or mixed-mode worker
sets omit the three families: dynamic slots have no finite capacity. In a fixed-slot cluster with no
registered workers, the gauges are zero. Standby masters and workers omit these families.

Per-job status is a separate opt-in because submission identity labels increase series cardinality
and querying recent terminal records adds history scan work. Configure every master candidate:

```yaml
seatunnel:
  engine:
    telemetry:
      metric:
        enabled: true
        job-status-enabled: true # default: false
```

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `seatunnel_job_status` | Gauge | `cluster`, `job_id`, `job_name` | Numeric status of this job submission |
| `seatunnel_job_submit_time_seconds` | Gauge | `cluster`, `job_id`, `job_name` | Submission Unix timestamp in seconds |
| `seatunnel_job_terminal_metrics_truncated` | Gauge | `cluster` | 1 if terminal candidates exceeded the 1000-record limit; otherwise 0 |

Status values are stable and independent of Java enum ordinals:

| Code | Status | Code | Status |
| --- | --- | --- | --- |
| 0 | Unknown / `UNKNOWABLE` | 1 | `INITIALIZING` |
| 2 | `CREATED` | 3 | `PENDING` |
| 4 | `SCHEDULED` | 5 | `RUNNING` |
| 6 | `FAILING` | 7 | `FAILED` |
| 8 | `DOING_SAVEPOINT` | 9 | `SAVEPOINT_DONE` |
| 10 | `CANCELING` | 11 | `CANCELED` |
| 12 | `FINISHED` | | |

Only the active master exports these job families. Each scrape reads current coordinator state;
there is no collector cache. Live submissions are deduplicated by job ID, with running state taking
precedence over pending and retained state during dispatch or same-ID restore. Terminal submissions
are included only while their finish time is within the last five minutes and coordinator-owned or retained history state
still exists. At most 1000 terminal records are emitted per scrape. The bounded page uses ascending
job ID, not latest finish time; the truncation signal is conservative when live IDs overlap history.
Coordinator-owned terminal records take precedence over paged records and share the same time window
and terminal cap. Only the selected IDs and six projected status fields are returned; nested task state and error
payloads are not fetched by telemetry. Selection and projection are separate queries, so records can
expire or change between them. Paging bounds returned history records, not owner-side history scans;
the projection query also examines selected-key membership on owners. Existing
`job_count` metrics, REST history and `history-job-expire-minutes` behavior are unchanged.

Both Prometheus and OpenMetrics endpoints use these collectors. After master failover, the old
master stops exporting the families and the ready new master rebuilds them from restored state.
Scrape all master candidates; account for Prometheus staleness and target changes in alert rules.

For example, `seatunnel_cluster_slots_unassigned < 2` detects low fixed-slot headroom, and
`seatunnel_job_status == 7` identifies recent failed submissions with their IDs and names.
Also alert on `seatunnel_job_terminal_metrics_truncated == 1`: terminal metrics are incomplete when
the page overflows. A disappearing terminal series means the window expired, history expired or
the page changed; it does not prove recovery. A five-minute window is not a durable failure event log.

`job_name` is a display label, not a unique logical-job identity. A resubmission with a new ID has a
new series; it does not mutate the old failed submission. To alert only on a logical job's current
attempt, match these metrics against the current job ID maintained by the submitting application.
For example, if that application exposes `seatunnel_current_job{cluster, job_id, job_name}=1`:

```promql
(seatunnel_job_status == 7)
and on (cluster, job_id, job_name) (seatunnel_current_job == 1)
```

Update that mapping to the replacement ID only according to your recovery policy (for example,
after confirming it is running). This clears the old attempt's alert without deleting its history.
Selecting the newest visible submission by name alone cannot guarantee recovery semantics, even
with unique names: an older attempt can finish failing after a newer one has left the terminal
window. Full logical-job recovery tracking therefore requires explicit attempt ownership.


## Cluster Monitoring By Prometheus & Grafana

### Install Prometheus

For a guide on how to set up Prometheus server go to
the [Installation](https://prometheus.io/docs/prometheus/latest/installation)

### Configuration Prometheus

Add seatunnel instance metric exports into `/etc/prometheus/prometheus.yaml`. For example:

```yaml
global:
  # How frequently to scrape targets from this job.
  scrape_interval: 15s
scrape_configs:
  # The job name assigned to scraped metrics by default.
  - job_name: 'seatunnel'
    scrape_interval: 5s
    # Metrics export path (served by the Jetty HTTP server; use /hazelcast/rest/instance/metrics
    # on port 5801 only if Hazelcast rest-api is enabled)
    metrics_path: /metrics
    # List of labeled statically configured targets for this job.
    static_configs:
      # The targets specified by the static config.
      - targets: [ 'localhost:8080' ]
      # Labels assigned to all metrics scraped from the targets.
      # labels: [<labelName>:<labelValue>]
```

### Install Grafana

For a guide on how to set up Grafana server go to
the [Installation](https://grafana.com/docs/grafana/latest/setup-grafana/installation)

### Monitoring Dashboard

- Add Prometheus DataSource on Grafana.
  - Import the `Seatunnel Cluster` monitoring dashboard JSON into Grafana.

The [effect image](../../../images/grafana.png) of the dashboard
