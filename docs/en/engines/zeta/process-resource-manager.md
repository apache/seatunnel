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

A job can request its own maximum heap in its job configuration. The following job requests 256 MiB on each participating worker. Requests must be positive integers. Deployment fails if the request exceeds the target worker's cap.

```hocon
env {
  job.process.heap.mb = 256
}
```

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

## Load protection and diagnostics

Set `worker-load-protection` under `seatunnel.engine`. The following values are the defaults. Set `enabled` to `true` to turn on load protection.

```yaml
worker-load-protection:
  enabled: false
  max-system-cpu-usage: 0.8
  max-system-memory-usage: 0.8
  max-jvm-heap-usage: 0.8
  max-disk-usage: 0.9
  min-available-memory-mb: 0
```

Usage thresholds must fall in `(0, 1]`. `min-available-memory-mb` reserves a nonnegative amount of free memory after allocation. Memory, disk or GC pressure pauses allocation immediately. CPU or worker heap pressure pauses allocation after three consecutive high samples. Six consecutive healthy samples clear the pressure state. Running jobs can continue.

A job may wait even with free slots. Inspect `processAdmission` for the worker in the REST API v2 `GET /resource/workers` response.

- `reserved` counts occupied reservations. `available` counts new jobs the worker can admit. Existing jobs can reuse their JVM if the load and slot limits allow it.
- `rejected` counts refusals. `reason` reports a constraint such as process capacity, concurrent starts, load or pending cleanup. When available, `sampleAgeMillis` gives the age of the last valid load sample.
- `workerId` and `sequence` identify the worker instance and the order of reports. The master ignores replies from earlier instances and stale snapshots.

See [separated cluster deployment](./separated-cluster-deployment.md) for other worker settings.
