<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Configure worker job process isolation (experimental)

Set the worker mode in `config/seatunnel.yaml` and restart the worker. The default `standalone` mode runs tasks on threads in the member. In `process` mode, all task groups for a job on a given worker share one child JVM. The master still requests slots from the parent worker. Children never join the cluster. See the [runtime architecture](../../architecture/engine/process-resource-manager.md) for the request sequence and failure handling.

## Enable isolation and plan capacity

The standard archive places `seatunnel-resource-manager-process` under `resource-managers/seatunnel-worker-process`. For custom distributions, put the matching version on the worker classpath. A worker configured for process mode fails to start if the module is missing.

```yaml
seatunnel:
  engine:
    worker-resource-manager: process
    job-process-limit: 3
    job-process-max-slots: 4
    job-process-max-concurrent-starts: 2
    job-process-heap-mb: 512
    job-process-max-heap-mb: 768
```

| Worker setting | Default | Effect |
| --- | --- | --- |
| `worker-resource-manager` | `standalone` | `process` enables per-job isolation. A master-only member skips discovery |
| `job-process-limit` | `1` | Positive limit on jobs holding capacity on this worker. The first slot reserves capacity and the first deployment starts the JVM |
| `job-process-max-slots` | `0` | Slot limit per job on the worker. Zero allows all available worker slots |
| `job-process-max-concurrent-starts` | `0` | Limit on reserved JVMs that are not yet ready. Zero uses the process limit |
| `job-process-heap-mb` | `512` | Positive default maximum heap per child in MiB |
| `job-process-max-heap-mb` | `0` | Largest heap a job may request in MiB. Zero uses the default heap. An explicit cap must be at least the default heap |

The example allows three jobs per worker. At most two can be waiting to start at a time. A job using all four of its allowed slots consumes one JVM. Leave space for the parent worker, off-heap memory and thread stacks in every JVM, and the operating system.

A job can request its own maximum heap in its job configuration. The following job requests 256 MiB on each participating worker. Requests must be positive integers. The master includes the request in process slot allocation and skips workers whose cap is too small. The worker validates it again and supplies its local default when omitted.

```hocon
env {
  job.process.heap.mb = 256
}
```

With a 16 GiB worker cap and a 2 GiB request, the first slot reserves 2 GiB for startup. Further slots reuse the same heap and IPC allowance. Changing the heap mid-allocation is rejected. After deployment and a fresh load sample, measured free memory governs later starts. With cgroups, the worker reserves the entire process limit less usage already reflected in the sample.

## Linux cgroup v2 hard limits

Hard limits are off by default. Delegate a separate writable cgroup v2 subtree to each worker. Enable both `cpu` and `memory` controllers on the parent. New leaves must support swap limits, group OOM handling and `cgroup.kill`. Add these settings under the same `seatunnel.engine` section.

```yaml
job-process-cgroup-root: /sys/fs/cgroup/seatunnel/worker-1
job-process-cpu-millis: 1000
job-process-memory-mb: 1024
job-process-total-cpu-millis: 2500
job-process-total-memory-mb: 3072
```

- `job-process-cgroup-root` defaults to an empty string and requires an absolute path when configured. `job-process-cpu-millis` and `job-process-memory-mb` both default to zero. Set all three together. Each child requires at least 10 millicores and a memory limit above the maximum allowed heap. Incomplete or unusable limits fail worker startup or deployment.
- `job-process-total-cpu-millis` and `job-process-total-memory-mb` each default to zero, disabling that budget. Budgets require per-process limits. Divide each enabled budget by its per-process limit and round down. The smallest of these results and `job-process-limit` sets the capacity and must be at least one. In this example the CPU budget allows two JVMs.
- The worker creates a leaf before starting each JVM and reclaims it on exit. Children share the worker's operating system account. Use trusted connectors.

## Tune IPC and concurrency

The following sections belong under `seatunnel.engine` and apply only to process mode. Set just the options you need and restart the worker.

```yaml
job-process-ipc:
  segment-size-kb: 128
job-process-flow-control:
  max-concurrent-barriers: 8
worker-load-protection:
  min-available-memory-mb: 1024
```

A channel receives the smaller of `parent maximum heap × heap-ratio / effective process limit` and `requested child heap × child-heap-ratio`. The first slot reserves the allowance until the worker frees the process reservation. If the two directions and one extra codec buffer per direction exceed the allowance, the worker scales all three windows and the message limit together. Each direction retains a separate 64 KiB lease window.

For example, with a 4 GiB parent, two process slots and a 512 MiB child, the default allowance is 384 MiB and a checkpoint message can use about 54.8 MiB. Each message must fit its traffic window even when segmented. A scaled message limit below 1 MiB rejects the configuration or request. The allowance excludes deserialized objects and native memory.

### `job-process-ipc`

| Option | Default | Effect |
| --- | --- | --- |
| `heap-ratio` | `0.5` | Fraction of the parent heap shared across all process channels |
| `child-heap-ratio` | `0.75` | Per-channel ceiling as a fraction of the requested child heap |
| `max-message-size-mb` | `64` | Maximum serialized message size in MiB before scaling |
| `segment-size-kb` | `64` | Segment size in KiB (1–1024). Smaller segments allow more frequent lease checks |
| `ordinary-inflight-mb` | `32` | Ordinary outbound window in MiB |
| `checkpoint-inflight-mb` | `64` | Checkpoint outbound window in MiB |
| `control-inflight-mb` | `64` | Control outbound window in MiB |
| `max-pending-requests` | `256` | Outstanding RPCs per endpoint, up to 65536. Must exceed both reserves combined |
| `reserved-control-requests` | `8` | Reserve at least two requests for control operations |
| `reserved-checkpoint-requests` | `64` | Reserve at least one request for checkpoints |
| `request-timeout-ms` | `60000` | RPC timeout. Nested calls expire earlier (55 s by default) |
| `checkpoint-byte-wait-timeout-ms` | `5000` | Wait for checkpoint byte capacity. Must be shorter than the nested timeout |
| `handler-threads` | `32` | General request handler threads |
| `checkpoint-handler-threads` | `16` | Dedicated checkpoint handler threads |

### `job-process-flow-control`

| Option | Default | Effect |
| --- | --- | --- |
| `max-concurrent-split-requests` | `8` | Concurrent reader requests for splits |
| `max-concurrent-barriers` | `16` | Barrier calls, also limited by child heap and spare handlers |
| `max-concurrent-checkpoint-callbacks` | `64` | Callback concurrency, capped by the checkpoint request reserve |
| `max-concurrent-lifecycle-requests` | `4` | Independent permits for lifecycle operations |
| `reserved-nested-handlers` | `4` | Leave these general handlers free for nested calls |

Use positive concurrency limits. After reserving split, lifecycle and nested capacity, `handler-threads` must leave at least one thread for barriers. Compare throughput and lease tail latency with the [IPC and admission benchmarks](./benchmark.md#job-process-ipc-and-admission).

## Load protection and diagnostics

Process workers always check load. Remove `worker-load-protection.enabled` if migrating from an earlier experimental configuration. The defaults are shown below.

```yaml
worker-load-protection:
  sample-interval-ms: 5000
  max-sample-age-ms: 15000
  max-system-cpu-usage: 0.8
  max-system-memory-usage: 0.8
  max-jvm-heap-usage: 0.8
  max-disk-usage: 0.9
  min-available-memory-mb: 0
  max-gc-time-ms: 1000
  overload-samples: 3
  recovery-samples: 6
  max-ipc-pending-ratio: 0.75
  max-ipc-byte-usage: 0.75
```

Ratios must be in `(0, 1]`. Keep the sample interval shorter than the maximum age. A missing or stale sample, excess memory or disk use, or cumulative GC time reaching the threshold during one interval pauses admission. High CPU or parent heap pauses admission after `overload-samples` consecutive readings. Recovery requires `recovery-samples` healthy readings. `min-available-memory-mb` leaves this much memory free after allocation.

When a channel reaches its pending-request or byte threshold, new JVMs and further slots for the congested job wait. Healthy jobs may reuse their own JVMs. Running tasks continue.

Inspect `processAdmission` in REST API v2 `GET /resource/workers`.

- `available` assumes the default heap. `availableStarts` counts starts before the memory check. Compare `remainingMemoryBytes`, `defaultHeapMb`, `maxHeapMb` and `cgroupMemoryMb` to see if a smaller job fits.
- `ipcBudgetBytes` and `ipcReservedBytes` report the worker's IPC pool and commitments. `ipcInboundBytes`, `ipcOutboundBytes` and `ipcPendingRequests` show current usage.
- `reserved` counts occupied process slots and `rejected` counts refusals. Check `reason` and `sampleAgeMillis` for the limiting resource and sample age. The master uses `workerId` and `sequence` to discard stale snapshots.

See [separated cluster deployment](./separated-cluster-deployment.md) for other worker settings.
