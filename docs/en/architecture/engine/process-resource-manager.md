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

While both reservations are in use, the master skips worker 1 for job C. Jobs A and B can still obtain additional matching slots up to `job-process-max-slots`. The master checks both fixed and dynamic slots, and the worker checks again before granting a slot. Each child's heap limit defaults to `job-process-heap-mb`. Allocating more slots to the same job does not increase its heap limit.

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
       │         └─ ProcessWatch       Observe OS exits and check IPC leases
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

`ProcessSlotService` reuses the assignment lock and heartbeat of `DefaultSlotService`. It reserves process capacity with the slot sequence and rolls back a rejected grant under the same lock. The master cannot observe a partial assignment. Local and remote deployments take the sequence from the original slot assignment. The `WorkerTaskExecutionService.deployTask` override passes the group and sequence to `ProcessResourceManager`. The sequence stays on the parent and is omitted from serialized task groups. A release must match the job and sequence before it returns capacity.

If the master fails between granting a slot and publishing its assignment, the worker still holds the reservation. Before scheduling resumes, the new master compares process workers' grants with the published assignments by job, worker, slot ID and sequence. It returns only unmatched grants. A normal heartbeat cannot make this decision because a grant may still be in progress.

The master checks tags against current worker capacity on every selection. Suppose two workers carry `team=etl` and each permits one slot per job. Once the first worker replies, the next selection sees its updated capacity. A retry for the second slot can therefore select the other worker.

`TaskExecutionService` manages task threads, class loaders and group completion. In the child JVM, `ExecutorTaskService` decodes tasks with the IPC serializer, creates an `IpcTaskExecutionContext` and waits for connector cleanup before reporting a failed or canceled attempt. `TaskGroupExecution` checks the execution ID so a delayed cancellation cannot interrupt a restored group.

Tasks send operations through `TaskOperationGateway`. Members use `MemberTaskOperationGateway` to invoke Hazelcast directly. In the child, `TaskIpcClient` sends operations through the parent worker. `ExecutorTaskService` injects a shared `TaskExecutionPolicy` with a restore budget and a write lease into every task in the JVM.

## 3. From submission to release

```mermaid
sequenceDiagram
    participant C as Client
    participant M as Master
    participant W as Parent worker
    participant R as ProcessResourceManager
    participant D as Driver / ProcessWatch
    participant J as Child JVM
    C->>M: Submit job
    W-->>M: Heartbeat with slots and per-job capacity
    M->>M: Filter eligible workers for this job
    M->>W: Request slot
    W->>R: Reserve by job ID and slot sequence
    alt Capacity exhausted
        R-->>W: Reject reservation
        W-->>M: No available slot
    else Reservation accepted
        W-->>M: Return parent SlotProfile
        M->>W: Deploy task group
        W->>R: Validate sequence and execution ID
        opt First deployment here for this job
            R->>D: requestWorker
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
- **ProcessWatch** observes OS exit events and checks leases renewed by the child over IPC. The parent terminates a child whose lease expires. The driver reports unexpected exits through `onWorkerTerminated`. Only unfinished groups in that process are affected.
- **Recovery** remains with the master. It uses the retry policy and available checkpoints to decide when to redeploy. Recovery requests slots again.
- **Worker shutdown** cancels outstanding requests, releases known processes, stops the watch and drains late launches. A child that loses its parent exits on IPC disconnect or lease renewal failure.
- **Restore concurrency** is limited to one data task per 256 MiB of maximum child heap, with a minimum of one and a maximum of eight. Tasks stay in INIT until a permit is available, before requesting state from the master. Success, failure and cancellation release the permit. Enumerators and committers initialize independently.
- **Cooperative cancellation** interrupts only calls that still belong to that deployment. A late cancellation cannot follow the shared thread into its next task.
- **Failure cleanup** starts with a FAILING report. The parent preserves the first error and waits for a terminal report. If connector cleanup exceeds 30 seconds, the parent rejects the next lease renewal. It reclaims capacity after process exit and reports the original error.
- **Reader snapshots** use a separate budget from restores. The child acquires a permit before allocating reader state, with one permit per 256 MiB of heap, a minimum of one and a maximum of eight. Cancellation interrupts queued work. A running snapshot holds its permit until it exits. IPC also limits ordinary barriers in flight to one per 192 MiB, up to 16, with independent handling for nested commit callbacks.
- **Final checkpoint handover** applies only to pipelines assigned at least one slot on a process worker. The master records the execution IDs, barrier timestamp and commit phase. Thread-only pipelines, regular checkpoints and savepoints keep their existing storage and notification paths. The child validates the barrier with its parent through `FINAL_BARRIER` before preparing a transaction. A new master can accept a confirmed checkpoint for the same executions and wait for delayed terminal reports. If the sink may have committed and the outcome is unknown, the job fails without an automatic retry. Check the external sink before restarting.
- **Cancellation during master failover** retains `CANCELING`. The new master resumes cancellation and releases the existing slots without requesting another grant.
- **Final metrics** cover just the completing group. They use the control lane before the terminal status. The parent ignores older samples for that execution and flushes the counters to the master before the job moves to history.
- **Master takeover** uses the execution ID persisted by `PhysicalVertex`. Both thread and process workers include the execution ID in terminal reports. The parent worker retains each child terminal report until the master acknowledges it, even if the child has exited. A recovering master waits only for the matching execution. A delayed report cannot release a replacement's slot. With `WAIT`, a restoring job that already holds slots can resume behind a blocked request without changing the queue order.

## 5. Bidirectional worker IPC

The `ipc` package handles framing, transport, the channel pipeline and RPC correlation. Its sibling `worker` handles cluster calls and reports on the parent. The `worker.executor` subpackage starts the child runtime and executes its tasks. Both endpoints use `task` for commands, messages, routing and flow control. Ordinary members execute operations directly. In process mode only operations targeting a child go through `TaskIpcAdapter`.

Each child JVM shares one duplex connection with its parent worker. During bootstrap the worker sends task settings over the child's standard input. Both endpoints then use the same framing for requests and replies. Unix uses a dedicated file descriptor for the return stream. Windows uses an authenticated loopback connection. Ordinary logs stay out of the binary stream.

### Frame format

Both versions use an 18-byte header with multibyte integers in network byte order. Message codes are independent of Java enum declaration order.

| Offset | Bytes | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 4 | Magic | ASCII `STIP` |
| 4 | 1 | Version | `1` for contiguous data, `2` for segmented data |
| 5 | 1 | Type | Request code or reply code `RESPONSE`, `FAILURE` or `BUSY` |
| 6 | 8 | Request ID | Positive ID assigned by the sender and echoed by the peer |
| 14 | 4 | Length | Logical payload size from 0 to 64 MiB |
| 18 | Variable | Payload | Serialized arguments or reply data, with boundaries in version 2 |

The writer uses version 1 for payloads up to 64 KiB. Larger payloads use version 2 with 64 KiB segments. Between segments, `0` continues the payload and `1` inserts one complete frame with up to 64 KiB of data. The outer length excludes these markers and inserted frames. The reader also accepts large version 1 frames.

Renewals and their replies have first priority at each boundary. A small reply can also pass to unblock a nested call. Other requests keep their original order. To fit in one segment, failure diagnostics longer than 16,384 UTF-16 code units are shortened at a code point boundary and marked with `...`.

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

The sender and the handler share an `IpcCommand<T, R>` from `TaskCommands`. Each command encodes and decodes its own fields. Handlers receive typed values and `IpcPromise<R>` checks the result before completing the call. Forwarded Hazelcast operations determine their own result type at runtime.

| Command | Request | Response | Receiver |
| --- | --- | --- | --- |
| `DEPLOY` | `TaskGroupImmutableInformation` | `TaskDeployState` | Child JVM |
| `CANCEL`, `CLEAN` | `TaskAttemptId` | `Void` | Child JVM |
| `STATUS` | `TaskStatusReport` | `Void` | Parent worker |
| `REPORT` | `TaskMetricsReport` | `Void` | Parent worker |
| `FINAL_METRICS` | `TaskMetricsReport` | `Void` | Parent worker |
| `FINAL_BARRIER` | `FinalBarrierRequest` | `Boolean` | Parent worker |
| `ENDED` | `TaskGroupLocation` | `Boolean` | Parent worker |
| `LEASE` | `Void` | `Boolean` | Parent worker |

A child handling a split assignment can make a nested call to the worker. The reader matches replies directly while task calls, checkpoint callbacks, control messages and lease renewals run on separate executors. Only `BUSY` guarantees that the application handler never started. Neither a `FAILURE` reply nor a timeout establishes that an operation is safe to retry.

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

Each endpoint uses one reader and one serial writer. The reader matches replies by ID and passes new requests to `IpcDispatcher`. Caller callbacks run outside the reader so a slow callback cannot block incoming replies. Both endpoints use the same dispatch policy. Threads start on demand. The limits below apply to one endpoint.

| Requests | Maximum threads | Queue capacity | Purpose |
| --- | ---: | ---: | --- |
| Ordinary task calls and RPCs | 32 | Direct handoff | Avoid queuing a nested call behind a task waiting for it |
| Checkpoints, restore and start callbacks | 16 | 256 | Absorb bursts of callbacks sent to many tasks |
| Cancellation, shutdown and status reports | 1 | 256 | Allow cancellation while task calls block |
| Leases | 1 | 4 | Check ownership even when control requests queue up |

Each endpoint allows up to 256 outstanding requests. Ordinary traffic can use 184, leaving 64 for checkpoints and 8 for control and renewal. The last of these 8 is reserved for a renewal. Cancelling the caller's future leaves the request charged until a reply arrives or the connection closes. Size the parent for all concurrent child connections.

## 7. Write ownership after a worker pause

`ProcessWatch` checks local process health. Writes also depend on whether the master still assigns the task group to that worker. A new assignment sequence invalidates an old grant even on the same worker address and slot.

1. Before deployment the parent checks the local assignment sequence and asks the master to confirm the grant. Combined members call `CoordinatorService.checkTaskGroupOwnership` locally. Separate workers reach the same method through `CheckTaskGroupOwnershipOperation`. The coordinator groups claims by job and pipeline and asks each job master to verify the task group, worker address and sequence.
2. `WorkerOwnership` uses the worker event loop to flush pending renewals through `JobProcessOwnershipBatcher`. Idle ticks send no RPC. Each worker has at most one query in flight. The master reads one assignment snapshot per pipeline. The worker discards a result if the master changed during the query.
3. A confirmed renewal takes effect from the time the request was sent. An unresolved lookup during master recovery or a timeout leaves the previous deadline unchanged. An explicit revocation stops the old executor.
4. The write window lasts at most five seconds. Once it expires, a sink waits for a fresh grant before its next write, flush, commit or abort. The hard stop deadline is the smaller of 15 seconds and half of the cluster heartbeat timeout. A process resuming from suspension checks the same deadline.

The guard cannot undo writes that an external system already accepted. End-to-end delivery guarantees still depend on the connector's transaction or idempotency semantics.

`IpcTaskExecutionContext` binds the lease to each task in the child. Record writes, checkpoint commits, timer flushes and asynchronous error writes use the same lease when accessing sink resources. Thread-mode tasks use their original connector objects directly.

For multi-table sinks, a queued row can outlive the producer's grant. The consumer checks the lease before each write attempt, including retries. Child flushes and checkpoint operations also check after waiting for the queue. Loss of ownership stops the entire writer even under `CONTINUE_OTHER_TABLES`.

## 8. Related documentation

- [Resource management](resource-management.md)
- [Deployment and capacity settings](../../engines/zeta/process-resource-manager.md)
- [Separated cluster deployment](../../engines/zeta/separated-cluster-deployment.md)
