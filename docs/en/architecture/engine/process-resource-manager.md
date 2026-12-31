---
sidebar_position: 4
title: Job process isolation
---

# Zeta job process isolation (experimental)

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

## 1. Resource model

The master schedules slots on existing workers. With `worker-resource-manager: process`, **all task groups of a job on one worker share one child JVM**. Children never join Hazelcast or advertise additional slots.

For example, job A uses two slots on worker 1 and one on worker 2. Job B uses one slot on worker 1. Worker 1 has `job-process-limit` set to 2. After deployment, these two workers have four assigned slots and three child JVMs.

```text
Worker 1 ─┬─ JVM A1   job A   slots 0 and 1
          └─ JVM B1   job B   slot 2
Worker 2 ─── JVM A2   job A   slot 0
```

Slots determine how many task groups the worker can accept. The `job-process-limit` setting limits the number of distinct jobs on that worker. The table follows worker 1 and excludes the parent JVM.

| Event | Assigned slots | Process reservations | Running children |
| --- | ---: | ---: | --- |
| A obtains two slots before deployment | 2 | 1 | None |
| Both task groups of A start | 2 | 1 | A1 |
| B obtains one slot and starts | 3 | 2 | A1, B1 |
| A releases one slot | 2 | 2 | A1, B1 |
| A releases its last slot with a finished task group still retained | 1 | 2 | A1, B1 |
| A's last context is cleaned and A1 exits | 1 | 1 | B1 |

While both reservations are in use, the master skips worker 1 for job C. Jobs A and B can still obtain matching slots up to `job-process-max-slots` if their JVMs can accept more work.

### Admission and reuse

`JobMaster` reads `job.process.heap.mb` from the submitted job. It includes the requested heap in sequenced slot requests to process workers. Thread workers keep their original request format. If the job omits the heap, the worker supplies its `job-process-heap-mb` default. The worker enforces its `job-process-max-heap-mb` ceiling and fixes the heap for the lifetime of the allocation.

`WorkerProfile` reports available starts and remaining bytes separately. A worker with too little memory for another default JVM can still fit a smaller request. The master checks both fixed and dynamic slots against the latest profile. At startup, `AdmissionSettings` validates the configuration and applies the tightest process, CPU and memory limits. For each decision, `ProcessCapacity` calculates remaining permits and bytes. `ProcessAdmission` checks that capacity against process state, worker pressure and IPC backlog.

| Stage | Worker decision |
| --- | --- |
| First slot on this worker | Reserve capacity for one JVM, a startup permit, memory and a share of the parent's IPC budget. Aggregate cgroup CPU and memory quotas can lower the effective process limit. |
| First deployment | Refresh memory and check the reservation again before launching. The first successful `DEPLOY` frees the startup permit. |
| More slots for this job | Reuse the allocation with the same heap. Check the per-job slot limit, process health, cgroup usage and channel pressure. |
| Last slot released | Retain the reservation while finished tasks still need callbacks. For a running JVM, reclaim capacity after exit. |

Without a job cgroup, a 2 GiB request under a 16 GiB ceiling reserves 2 GiB until a full sample that started after the first successful deployment reflects the running JVM. With a cgroup, the worker reserves the full per-process memory limit and deducts usage already counted in the sample.

### Load protection

`WorkerLoadSampler` reads OS, JVM and cgroup metrics outside the allocation lock. `ProcessResourceManager` publishes one `WorkerLoadSnapshot` under the lock so slot requests and worker profiles use free memory and process usage from the same sampling round.

The pre-fork check refreshes only memory. It preserves the heartbeat timestamp, CPU and GC intervals, and recovery count. Only jobs already approved for launch count against this check. If free memory drops, pending grants cannot block each other.

`WorkerLoadProtection` decides when to pause and resume admission. Missing or stale samples, memory or disk pressure, and excessive GC time pause grants immediately. CPU and worker heap pressure require consecutive high samples. Recovery requires consecutive healthy samples below lower thresholds. This pauses new grants while running tasks continue.

When a channel reaches its pending request or byte usage threshold, the worker stops admitting new jobs and granting more slots to the affected job. Other healthy jobs can reuse their JVMs. The worker reports the reason, sample age, reserved IPC bytes, actual byte counts and pending requests in `processAdmission`.

## 2. Runtime architecture

`SeaTunnelServerStarter` starts the Hazelcast member. `WorkerProcessFactory` selects a constructor from the role, execution mode and worker configuration before startup. `SeaTunnelNodeContext` invokes it for each node extension. In process mode, `TaskExecutorRunner` creates a `SeaTunnelProcessWorker`. It inherits startup and shutdown from `SeaTunnelServer` and overrides only the two methods that create the task and slot services. Once node services are ready, its task and slot services share one `ProcessResourceManager`. The coordinator on a combined member still allocates registered workers. Master-only members, embedded clients and the default thread worker skip provider discovery. Kubernetes entry points pass their explicit `ResourceManagerFactory` directly to the standard server.

The cluster entry point supplies the deployment type. The worker configuration selects the execution mode.

| Cluster deployment (`DeployType`) | Worker execution (`WorkerExecutionMode`) | Task placement |
| --- | --- | --- |
| STANDALONE | STANDALONE | Run tasks on threads in each registered worker |
| STANDALONE | PROCESS | Reserve capacity with the first slot and share one local JVM per job on each worker |
| KUBERNETES | STANDALONE | The application master requests worker pods. Tasks run on threads in those pods |

```text
Client
  │ submits a job
  ▼
Master
  JobMaster / PhysicalPlan             Scheduling, recovery and retries
  PhysicalVertex                       Task group deployment, cancellation and execution IDs
  ResourceManager                      Slot allocation from worker profiles
  CheckpointCoordinator                Checkpoint triggers and acknowledgements
  │
  │ Existing Hazelcast operations ↕  allocation, deployment, control and status
  ▼
Parent worker (cluster member)
  TaskExecutorRunner                   Create the parent worker
  SeaTunnelProcessWorker extends SeaTunnelServer
  ├─ ProcessSlotService                Reserve job capacity with the slot
  └─ WorkerTaskExecutionService
       ├─ ProcessResourceManager       Allocate, reuse and release local executors by job
       │    ├─ JobAllocation           Track slots, execution IDs and retained task contexts
       │    └─ ProcessResourceManagerDriver
       │         ├─ ProcessLauncher    Start the child and pass task settings
       │         └─ ProcessWatch       Handle exit notifications and check IPC leases
       └─ TaskIpcAdapter               Route existing operations to the target task
            │
            │ JobProcessChannel ↕ local bidirectional IPC
            ▼
Child JVM (one job)
  TaskExecutorMain → TaskExecutor      Read settings and bind the job ID
  TaskGroupExecution                   Drive the state of each execution attempt
  ExecutorTaskService                  Reuse TaskExecutionService to run tasks
  IpcTaskExecutionContext              Reach the master and other workers via the parent
```

On Kubernetes, the master owns the driver and `ApplicationResourceManager` waits for worker registration. In process mode each worker owns a local driver. The same driver lifecycle applies, with an IPC handshake establishing readiness.

The root package contains the local `ProcessResourceManager` and its driver. The `worker` package connects the engine services to the parent worker. Its `lifecycle` package tracks OS processes, `ipc` handles parent-side messages and `executor` runs inside the child JVM. The shared transport lives in the module's top-level `ipc` package.

The `admission` package checks capacity without changing a job's reservation. After sampling memory, the manager checks that the allocation is still current and records launch approval under the same lock. The `allocation` package owns per-job reservations, task attempts and terminal reports.

Thread workers still receive the original two-argument `SlotService.requestSlot` call. Existing implementations can keep that method. A worker that accepts caller-supplied allocation sequences or explicit job heap sizes must implement the corresponding overload. The defaults reject unsupported requirements before allocating a slot.

`ProcessSlotService` reuses the assignment lock and heartbeat of `DefaultSlotService`. It reserves process capacity with the slot sequence and rolls back a rejected grant under the same lock. The master cannot observe a partial assignment. Local and remote deployments take the sequence from the original slot assignment. The `WorkerTaskExecutionService.deployTask` override passes the group and sequence to `ProcessResourceManager`. The sequence stays on the parent and is omitted from serialized task groups. A release must match the job and sequence before it returns capacity.

If the master fails between granting a slot and publishing its assignment, the worker still holds the reservation. Before scheduling resumes, the new master compares process workers' grants with the published assignments by job, worker, slot ID and sequence. It returns only unmatched grants. A normal heartbeat cannot make this decision because a grant may still be in progress.

The master checks tags against current worker capacity on every selection. Suppose two workers carry `team=etl` and each permits one slot per job. Once the first worker replies, the next selection sees its updated capacity. A retry for the second slot can therefore select the other worker.

`TaskExecutionService` manages task threads, class loaders and group completion. In the child JVM, `ExecutorTaskService` decodes tasks with the IPC serializer, creates an `IpcTaskExecutionContext` and waits for connector cleanup before reporting a failed or canceled attempt. `TaskGroupExecution` checks the execution ID so a delayed cancellation cannot interrupt a restored group.

Tasks send operations through `TaskOperationGateway`. Members use `MemberTaskOperationGateway` to invoke Hazelcast directly. In the child, `TaskIpcClient` sends operations through the parent worker. `ExecutorTaskService` injects a shared `TaskExecutionPolicy` with a restore budget and a write lease into every task in the JVM.

## 3. From submission to release

```mermaid
sequenceDiagram
    participant M as Master
    participant W as Parent worker
    participant R as ProcessResourceManager
    participant D as Driver / ProcessWatch
    participant J as Child JVM
    M->>M: Read the job's heap request on submission
    W-->>M: Slots, starts, remaining memory and reusable jobs
    M->>M: Filter eligible workers for this job
    M->>W: Request slot with sequence and requested heap
    W->>R: Reserve or reuse capacity for this job
    alt Capacity exhausted
        R-->>W: Reject reservation
        W-->>M: No available slot
    else Reservation accepted
        W-->>M: Return parent SlotProfile
        M->>W: Deploy task group
        W->>R: Validate sequence and execution ID
        opt First deployment here for this job
            R->>R: Refresh memory and confirm the grant
            R->>D: requestWorker with heap and IPC limits
            D->>J: Launch JVM and observe exit
            R->>J: READY verifies the job ID
            J-->>R: Confirm readiness
        end
        R->>J: DEPLOY task group
        J-->>W: Deployment result
        W-->>M: Update execution state
        M->>W: Trigger checkpoint
        W->>J: Forward original operation
        J-->>W: Acknowledge checkpoint
        W-->>M: Forward acknowledgement
        opt Cancellation
            M->>W: Cancel task group
            W->>J: CANCEL matching execution ID
        end
        J-->>W: Report terminal task group state
        W-->>M: Notify scheduler
        M->>W: Release slot
        W->>R: Remove slot assignment
        opt Finished groups retained for late checkpoint callbacks
            M->>W: Clean finished groups
            W->>J: CLEAN the matching execution context
        end
        opt No slots or retained contexts for this job on this worker
            R->>D: releaseWorker
            D->>J: Request shutdown, force exit on timeout
            D-->>R: Confirm exit and return capacity
        end
    end
```

## 4. Task states and recovery

```text
CREATED → DEPLOYING → RUNNING → FINISHED
              │           ├──→ CANCELING → CANCELED
              │           └──→ FAILED
              └──→ FAILING → FAILED
```

- **Duplicate deployments** reuse the result for the same execution ID. Cancellation, cleanup and terminal reports check that ID. Exit notifications identify the exact process instance.
- **Process exit** is tracked by `ProcessExitObserver` from launch. If `Process.onExit()` fails, it tries `ProcessHandle.onExit()` before falling back to polling. A failed callback never releases capacity. `ProcessWatch` checks IPC leases and reports unexpected exits to the driver. Only unfinished groups in that JVM are affected.
- **Cgroup cleanup** belongs to the worker's `CgroupManager`. Each launch gets a separate `JobProcessCgroup`. Usage and exit notifications from an old generation cannot affect a replacement with the same job ID. Failed cleanup pauses admission until a heartbeat retries successfully. A restarted worker waits for previous generations to exit.
- **Recovery** remains with the master. It uses the retry policy and available checkpoints to decide when to redeploy. Recovery requests slots again.
- **Worker shutdown** cancels outstanding requests, releases known processes, stops the watch and drains late launches. A child that loses its parent exits on IPC disconnect or lease renewal failure.
- **Restore concurrency** depends on the effective IPC message limit. `TaskRestoreLimiter` grants one permit per four maximum-sized messages that fit in the child heap, bounded to 1–8 permits. Tasks wait in INIT before requesting state. Success, failure or cancellation releases the permit. Enumerators and committers initialize independently.
- **Cooperative cancellation** interrupts only calls that still belong to that deployment. A late cancellation cannot follow the shared thread into its next task.
- **Failure cleanup** starts with a FAILING report. The parent preserves the first error and waits for a terminal report. If connector cleanup exceeds 30 seconds, the parent rejects the next lease renewal. It reclaims capacity after process exit and reports the original error.
- **Reader snapshots** have a separate pool with the same permit count. The child acquires a permit before allocating state. Cancellation interrupts queued work. Running snapshots release their permits on exit.
- **Final checkpoint handover** applies only to pipelines assigned at least one slot on a process worker. The master records the execution IDs, barrier timestamp and commit phase. Thread-only pipelines, regular checkpoints and savepoints keep their existing storage and notification paths. The child validates the barrier with its parent through `FINAL_BARRIER` before preparing a transaction. A new master can accept a confirmed checkpoint for the same executions and wait for delayed terminal reports. If the sink may have committed and the outcome is unknown, the job fails without an automatic retry. Check the external sink before restarting.
- **Task startup during master failover** follows the original allocation. The new master checks for a persisted handover record for each pipeline. For thread-only pipelines, it keeps any `WAITING_RESTORE` and `READY_START` reports it receives while adopting slots. A running task group can still be waiting for the start notification.
- **Cancellation during master failover** retains `CANCELING`. The new master resumes cancellation and releases the existing slots without requesting another grant.
- **Final metrics** cover just the completing group. They use the control lane before the terminal status. The parent ignores older samples for that execution and flushes the counters to the master before the job moves to history.
- **Master takeover** uses the execution ID persisted by `PhysicalVertex`. Both thread and process workers include the execution ID in terminal reports. The parent worker retains each child terminal report until the master acknowledges it, even if the child has exited. A recovering master waits only for the matching execution. A delayed report cannot release a replacement's slot. With `WAIT`, a restoring job that already holds slots can resume behind a blocked request without changing the queue order.

### Known limitation during master failover with a savepoint in progress

Thread and process modes both use the existing savepoint flow. Suppose the master fails
while the job is in `DOING_SAVEPOINT`, after pipeline A has acknowledged the request
but before pipeline B has replied. A single pipeline's final checkpoint record cannot
tell the new master whether the savepoint succeeded for the whole job.

Recovery still needs to distinguish three cases. The request may be unsent, some or all
acknowledgements may be missing after dispatch, or every pipeline may have acknowledged
while terminal task reports are still pending. Recovery should avoid sending a second
barrier, reporting partial success as job success, or retrying automatically when the
outcome of an external commit is unknown.

### Known limitations during job resubmission and failover

| Trigger | Risk | What to verify in a follow-up |
| --- | --- | --- |
| Two submissions reuse a job ID in the same millisecond | Both have the same `initializationTimestamp`. Delayed cleanup may delete the new job's terminal and pipeline state. | Delay cleanup until after resubmission and verify the new state survives. Race a duplicate submission with the recovery scan and verify the new master still restores the original job. |
| A worker restarts at the same address | A delayed departure event or slot request may affect the replacement member. | Deliver old messages after the replacement receives a slot. Its registration, tasks and slot assignments must remain intact. |
| The first final checkpoint ownership read fails during master takeover while thread tasks are starting | A one-time `WAITING_RESTORE` or `READY_START` report can be dropped. The group may be `RUNNING` while its tasks still wait for startup. | Fail one read. After recovery, the tasks must start without a second restore or overwriting a newer report. |

## 5. Bidirectional worker IPC

The `ipc` package handles framing, transport, the channel pipeline and RPC correlation. Its sibling `worker` handles cluster calls and reports on the parent. The `worker.executor` subpackage starts the child runtime and executes its tasks. Both endpoints use `task` for commands, messages, routing and flow control. Ordinary members execute operations directly. In process mode only operations targeting a child go through `TaskIpcAdapter`.

Each child JVM has one duplex connection to its parent. During bootstrap the parent sends task settings and the resolved `IpcSettings` over standard input. Both codecs start with the same limits. Unix uses a dedicated file descriptor for the return stream. Windows uses an authenticated loopback connection. Ordinary logs stay out of the binary stream.

### Channel memory budget

The first slot reserves an IPC budget before a child exists. Each channel gets at most the smaller of two amounts.

- Parent share = parent maximum heap × `heap-ratio` / effective process limit.
- Child share = resolved child heap × `child-heap-ratio`.

Each endpoint budgets for both directions. Each direction includes the ordinary, checkpoint and control byte windows, a dedicated 64 KiB renewal window and one extra maximum-sized message for encoding or decoding. If the configured total exceeds the allowance, `IpcSettings` scales down the three configurable windows and the message limit together. The renewal window stays fixed. The effective message limit must reach 1 MiB. These limits account for serialized data. Deserialized objects also need heap space.

The encoder charges each window as it writes. Split assignments and restored splits share checkpoint capacity. Only checkpoint traffic can wait for byte capacity. A deadline bounds the wait. The encoder serializes one checkpoint at a time so two partially encoded messages cannot block each other. The encoder keeps full segments instead of copying the whole checkpoint when the buffer grows. The decoder reserves the full message size up front, allocates one segment at a time, and reads the segments as a single stream. The handler releases the reservation when it closes the frame.

### Frame format

Every frame has an 18-byte header with multibyte integers in network byte order. Message codes are independent of Java enum declaration order.

| Offset | Bytes | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | Magic | ASCII `STIP` |
| 4 | 1 | Version | Always `1` |
| 5 | 1 | Type | Request code or reply code `RESPONSE`, `FAILURE` or `BUSY` |
| 6 | 8 | Request ID | Positive ID assigned by the sender and echoed by the peer |
| 14 | 4 | Length | Logical payload size from 0 to the effective message limit |
| 18 | Variable | Payload | Serialized arguments or reply data |

Both endpoints split the payload by `Length` and `segment-size-kb` (64 KiB by default). Only payloads spanning multiple segments need markers. A one-byte `0` continues the payload. A `1` tells the reader to process one complete frame that fits in one segment before continuing. `Length` excludes markers and inserted frames.

Renewals and their replies have first priority at each boundary. A small reply can also pass to unblock a nested call. Other requests keep their original order. The dispatcher truncates long failure diagnostics at a code point boundary so that the reply fits in one segment.

Each endpoint generates its own request IDs to match individual RPCs with their replies. The master assigns execution IDs to distinguish attempts of the same task group. An invalid header closes the connection and fails outstanding calls.

### How a deployment crosses the pipeline

```text
Parent worker sends DEPLOY
  TaskIpcAdapter → TaskFlowControlHandler → PendingRequests
                 → IpcFrameEncoder → IpcTransport
                                          │
                                     Process pipe
                                          ▼
Child JVM receives request
  IpcTransport → IpcFrameDecoder → PendingRequests → IpcDispatcher
                 → DEPLOY handler → TaskExecutorEndpoint.deploy
                                          │
Child JVM sends reply                     ▼
  IpcDispatcher → IpcFrameEncoder → IpcTransport
                                          │
Parent worker receives reply              ▼
  IpcTransport → IpcFrameDecoder → PendingRequests → Complete original call
```

`WorkerChannelInitializer` and `TaskExecutorChannelInitializer` register handlers for the parent and child respectively. Reads follow registration order. Writes travel in reverse. A handler can consume the message, reject it or call `ctx.fireChannelRead` to continue. The dispatcher sends replies from its current position with `ctx.write`. Each reply reuses the request ID without consuming a new request slot.

### Request and response types

`IpcMessage` assigns fixed V1 codes and local dispatch lanes. The sender and the handler share an `IpcCommand<T, R>` from `TaskCommands`. Each command encodes and decodes its own fields. Handlers receive typed values and `IpcPromise<R>` checks the result before completing the call. Forwarded Hazelcast operations determine their own result type at runtime.

| Command | Request | Response | Receiver |
| --- | --- | --- | --- |
| `READY` | `Long` | `Long` | Child JVM |
| `SHUTDOWN` | `Void` | `Void` | Child JVM |
| `DEPLOY` | `TaskGroupImmutableInformation` | `TaskDeployState` | Child JVM |
| `CANCEL`, `CLEAN` | `TaskAttemptId` | `Void` | Child JVM |
| `INVOKE`, `CHECKPOINT_CALLBACK` | `OperationCall` | `Object` | Child JVM |
| `MASTER`, `CHECKPOINT_MASTER` | `TracingOperation` | `Object` | Parent worker |
| `MEMBER` | `OperationCall` | `Object` | Parent worker |
| `STATUS` | `TaskStatusReport` | `Void` | Parent worker |
| `EVENT` | `Event` | `Void` | Parent worker |
| `REPORT`, `FINAL_METRICS` | `TaskMetricsReport` | `Void` | Parent worker |
| `FINAL_BARRIER` | `FinalBarrierRequest` | `Boolean` | Parent worker |
| `ENDED` | `TaskGroupLocation` | `Boolean` | Parent worker |
| `LEASE` | `Void` | `Boolean` | Parent worker |
| `METRICS` | `TaskLocation` | `SeaTunnelMetricsContext` | Parent worker |
| `INITIALIZE` | `CounterUpdate` | `Boolean` | Parent worker |
| `GET` | `String` | `Long` | Parent worker |
| `ADD` | `CounterUpdate` | `Long` | Parent worker |
| `SET` | `CounterUpdate` | `Void` | Parent worker |
| `REMOVE` | `String` | `Void` | Parent worker |

Only `BUSY` guarantees that the application handler never started. Neither a `FAILURE` reply nor a timeout establishes that an operation is safe to retry.

## 6. Why IPC dispatch uses separate executors

A child handling a split assignment may need information from the master. It asks the parent over the same channel and waits for the result before it can reply to the original call. A reader executing that handler synchronously would be unable to read the reply the handler is waiting for.

```mermaid
sequenceDiagram
    participant W as Parent worker
    participant R as Child reader
    participant T as Child task handler
    W->>R: INVOKE request 12
    R->>T: Dispatch and resume reading
    T->>W: MASTER request 7
    Note over T: Waiting for reply 7
    W-->>R: RESPONSE 7
    R-->>T: PendingRequests completes the nested call
    T-->>W: RESPONSE 12
```

Each endpoint uses one reader and one serial writer. The reader matches replies by ID and passes new requests to `IpcDispatcher`. Caller callbacks run outside the reader. The table shows per-endpoint defaults. The checkpoint and control queues follow `max-pending-requests`.

| Requests | Maximum threads | Queue capacity | Purpose |
| --- | ---: | ---: | --- |
| Ordinary task calls and RPCs | 32 | Direct handoff | Avoid queuing a nested call behind a task waiting for it |
| Checkpoints, restore and start callbacks | 16 | 256 | Absorb bursts of callbacks sent to many tasks |
| Cancellation, shutdown and status reports | 1 | 256 | Allow cancellation while task calls block |
| Leases | 1 | 4 | Check ownership even when control requests queue up |

`TaskFlowControlHandler` limits split requests, lifecycle calls, barriers and checkpoint callbacks **before** they occupy pending request slots. The worker reduces barrier concurrency to leave threads for nested calls. The child heap also bounds concurrency to one barrier per three maximum-sized messages, with a minimum of one. Nested commit callbacks bypass the barrier permit.

By default, an endpoint allows 256 outstanding requests. Ordinary traffic can use 184, leaving 64 for checkpoints and 8 for control and renewal. The last slot is reserved for renewal. Cancelling the caller's future leaves the request charged until a reply arrives or the connection closes. Nested calls use a shorter timeout so a handler can return a failure before the outer request times out. An expired IPC request closes the channel.

## 7. Write ownership after a worker pause

`ProcessWatch` checks local process health. Writes also depend on whether the master still assigns the task group to that worker. A new assignment sequence invalidates an old grant even on the same worker address and slot.

1. Before deployment the parent checks the local assignment sequence and asks the master to confirm the grant. Combined members call `CoordinatorService.checkTaskGroupOwnership` locally. Separate workers reach the same method through `CheckTaskGroupOwnershipOperation`. The coordinator groups claims by job and pipeline and asks each job master to verify the task group, worker address and sequence.
2. `WorkerOwnership` uses the worker event loop to flush pending renewals through `JobProcessOwnershipBatcher`. Idle ticks send no RPC. Each worker has at most one query in flight. The master reads one assignment snapshot per pipeline. The worker discards a result if the master changed during the query.
3. A confirmed renewal takes effect from the time the request was sent. An unresolved lookup during master recovery or a timeout leaves the previous deadline unchanged. An explicit revocation stops the old executor.
4. The write window lasts at most five seconds. Once it expires, a sink waits for a fresh grant before its next write, flush, commit or abort. The hard stop deadline is the smaller of 15 seconds and half of the cluster heartbeat timeout. A process resuming from suspension checks the same deadline.

A claim includes the execution ID and whether the finished execution is retained for checkpoint callbacks. A retained context cannot authorize deployment. The coordinator checks its active term across the lookup. The parent checks the master address and member UUID and rechecks the executions covered by the batch. The child also discards replies that crossed a local execution change while queued on the pipe. Stale grants and revocations both require a fresh check within the original deadline.

The guard cannot undo writes that an external system already accepted. End-to-end delivery guarantees still depend on the connector's transaction or idempotency semantics.

`IpcTaskExecutionContext` binds the lease to each task in the child. Record writes, checkpoint commits, timer flushes and asynchronous error writes use the same lease when accessing sink resources. Thread-mode tasks use their original connector objects directly.

For multi-table sinks, a queued row can outlive the producer's grant. The consumer checks the lease before each write attempt, including retries. Child flushes and checkpoint operations also check after waiting for the queue. Loss of ownership stops the entire writer even under `CONTINUE_OTHER_TABLES`.

## 8. Related documentation

- [Resource management](resource-management.md)
- [Deployment and capacity settings](../../engines/zeta/process-resource-manager.md)
- [IPC and admission benchmarks](../../engines/zeta/benchmark.md#job-process-ipc-and-admission)
- [Separated cluster deployment](../../engines/zeta/separated-cluster-deployment.md)
