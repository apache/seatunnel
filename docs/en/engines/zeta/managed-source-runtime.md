---
sidebar_position: 16
---

# Engine-Managed Source Runtime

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

The engine-managed Source runtime is an experimental Zeta execution lane introduced by
[STIP-31](https://github.com/apache/seatunnel/issues/11558). It serializes checkpoint-visible
Reader and Split Enumerator state in engine-owned event loops, so connector implementations do
not need to coordinate engine callbacks with checkpoint locks.

The feature is disabled by default. Existing jobs continue to use the legacy lane while it remains
off. Once enabled, a Source can enter the managed lane only when all of the following gates pass:

1. `managed-source-runtime.enabled` is `true`.
2. The connector declares a compatible `ManagedSourceCapability`.
3. The runtime protocol and restored checkpoint metadata match.

Set `source.runtime.mode` in the job's `env`. Omission means `LEGACY` even on an enabled cluster.
Opt in with `source.runtime.mode = "MANAGED"` for a strict canary, or choose `AUTO` per job.

| Mode | Behavior |
| --- | --- |
| `LEGACY` | Use the legacy lane even on an enabled cluster. |
| `AUTO` | Use the legacy lane for a disabled cluster or a Source missing either managed capability. |
| `MANAGED` | Require an enabled cluster and both managed capabilities for every Source. |

Unknown modes are invalid. Protocol, restore and thread model errors never cause automatic fallback.

## Runtime Model

The managed lane provides these guarantees:

- Reader commands, split assignments, barriers, checkpoint callbacks, schema-change transitions,
  graceful close, and cancellation share one ordered domain.
- For each managed component, dedicated managed-command Hazelcast operation threads only perform
  bounded admission. They never execute connector code or wait for command execution.
- Accepted split assignments remain in an engine-owned assignment ledger until Reader checkpoint
  inclusion is proven.
- Transport is at-least-once with command deduplication, attempt fencing, checksums, and explicit
  protocol versions.
- Reader polling is cooperative and bounded by records, estimated bytes, and time. Records are not
  copied into a per-record mailbox.
- One reusable watchdog is allocated per managed Reader. Watchdog allocation does not grow with
  records per second or poll frequency.
- Blocking coordinator discovery runs in bounded engine-owned I/O or CPU worker pools. Results are
  applied on the coordinator event loop and stale-epoch results are discarded.
- A timed-out discovery keeps its worker slot until the connector call exits. After the first
  successful scan, Kafka retries timeouts and retriable broker errors at the configured discovery
  interval. Initial discovery and permanent errors still fail the Source.
- Mailboxes, outbound commands, scheduler callbacks, async queues, and assignment history all have
  hard count or byte limits. Reserved capacity is kept for barriers and terminal control.

Legacy connectors retain their locks. The managed lane requires both Reader and coordinator
ownership. Mixed lanes are not supported.

## Enable A Canary

Configure `config/seatunnel.yaml` on every Zeta node:

```yaml
seatunnel:
  engine:
    managed-source-runtime:
      enabled: true
      runtime-protocol-version: 1
```

Lane selection is made when the physical plan is built, from the engine configuration of the master
at that moment. A running job keeps its lane, but the plan is rebuilt from the logical DAG on every
job restore, master failover, and resubmission from a savepoint, and selection then runs again with
the current configuration and connector capability. Checkpoint metadata records the lane only to
validate a restore: if the newly selected lane, protocol, or capability digest differs from the
checkpoint, the restore fails instead of switching the job back to the old lane. Keep
`managed-source-runtime` identical on every node for as long as a job may restore from its
checkpoints.

The initial certification pilots are:

| Connector | Contract exercised |
|---|---|
| FakeSource | Managed Reader polling, availability, split state, and checkpoint ordering |
| Kafka | Background fetcher confinement, async commit completion, split discovery, and assignment |
| Iceberg | Mixed ownership is disabled. Use `LEGACY` or `AUTO` for batch and streaming; strict managed selection fails. |

The managed lane requires each Source task to keep one owner thread. It is rejected at deployment
when `task_execution_thread_share_mode` is `ALL`, because that mode lets the cooperative worker
pool run consecutive turns of one task on different threads. Use `OFF` (the default) or `PART`.

## Safety Configuration

Byte values are raw bytes and duration values are milliseconds.

| Option | Default | Purpose |
|---|---:|---|
| `enabled` | `false` | Permits explicit job opt-in; never migrates unconfigured jobs |
| `runtime-protocol-version` | `1` | Required engine/connector wire protocol |
| `reader-mailbox-max-commands` | `1024` | Total Reader command capacity |
| `reader-mailbox-max-bytes` | `4194304` | Per-Reader command bytes |
| `reader-reserved-control-commands` | `64` | Commands reserved for checkpoint and terminal control |
| `reader-reserved-control-bytes` | `262144` | Bytes reserved for checkpoint and terminal control |
| `worker-mailbox-max-bytes` | `268435456` | Worker-wide managed Source memory budget |
| `max-command-payload-bytes` | `524288` | Maximum payload before split/report chunking, at most 16 MiB and must leave 372 bytes for the envelope in the unreserved reader mailbox |
| `poll-max-records` | `4096` | Maximum records per turn; byte and time budgets can end the turn earlier |
| `poll-max-bytes` | `1048576` | Maximum estimated output bytes per poll turn |
| `poll-soft-duration-ms` | `5` | Cooperative deadline, not a hard timeout. Fast turns check the clock at most 16 yield checks apart, switching back to every check near the deadline. Record and byte limits are checked every time. |
| `poll-hard-duration-ms` | `1000` | Threshold before `wakeUp()` is requested |
| `poll-cancellation-timeout-ms` | `30000` | Additional time before the task is failed and interrupted |
| `idle-wait-ms` | `10` | Maximum idle wait; commands and asynchronous data notifications wake the owner early |
| `admission-budget-ms` | `5` | Operation-thread admission budget |
| `retry-initial-backoff-ms` | `10` | Initial transport retry delay |
| `retry-max-backoff-ms` | `1000` | Maximum retry delay |
| `command-retry-deadline-ms` | `30000` | Durable command delivery deadline |
| `coordinator-async-max-concurrency` | `4` | Per-coordinator active async work |
| `coordinator-async-io-threads` | `32` | Worker-wide blocking discovery threads |
| `coordinator-async-cpu-threads` | `4` | Worker-wide CPU discovery threads |
| `coordinator-async-queue-capacity` | `4096` | Capacity of each worker-wide async queue |
| `assignment-tracker-max-entries` | `100000` | Per-coordinator assignment ledger entries |
| `assignment-tracker-max-bytes` | `67108864` | Per-coordinator assignment ledger bytes |

Invalid combinations, such as reserving the whole mailbox or allowing one payload to consume
reserved control bytes, are rejected during configuration parsing.
Reserved control command capacity must also be at least the configured coordinator async
concurrency so every in-flight worker can always publish one terminal completion.

## Checkpoint And Recovery

During startup and restore, the Reader processes epoch and restore acknowledgements on its owner
thread while waiting for the pipeline start signal. Record polling begins after the signal.

`ACCEPTED` means the receiving runtime owns delivery of the command in its current attempt. It does
not mean the command is durable in a completed checkpoint.

For periodic checkpoints, split assignment proceeds as follows:

1. The coordinator records `DISPATCHED` before transport.
2. Reader admission moves the ledger to `ADMITTED`.
3. The Reader applies the command in sender-sequence order and returns an application proof.
4. The Reader snapshot contains connector split state, applied command watermark, stable split
   identifiers, no-more-splits generation, and lifecycle metadata.
5. The Reader checkpoint report moves matching assignments to `CHECKPOINT_INCLUDED`.
6. Only checkpoint completion makes those ledger entries eligible for compaction.

Failover restores the last completed connector state and engine metadata. Old attempt IDs and
in-flight async work are fenced. During rescale, completed-checkpoint split identity is reconciled
before unresolved assignments are returned to the enumerator. Without periodic checkpoints, admission plus application proof releases the ledger credit.
A later snapshot requires all participating Readers to be ready. FIFO barriers cover earlier
assignments, so it omits the handoff ledger, not the connector's pending splits or Reader offsets.
Replacing a Reader independently in this mode requires pipeline recovery.

A final barrier stops new assignments and polling. Both owners continue processing control events
until the final acknowledgement RPC and the matching local completion callback succeed, in either
order. Abort, failure or checkpoint timeout fails the attempt rather than reporting a clean close.
Each target has one command in flight. Assignments are encoded from the bounded ledger only at
the head of the queue. End signals and barriers cannot overtake them. Transport admission releases
send credits, not checkpoint ownership.

The Reader owner installs locally redistributed splits and sends only split ID proofs, not offsets.
Kafka discovery excludes previously assigned partitions. Orphans are reassigned before async
discovery starts. After all Readers reconcile, the enumerator must signal the end again for this
epoch. Do not mix draft binaries across nodes: the restore handshake has changed.

Chunked checkpoint reports and restore ownership proofs are applied only after every chunk in the
fenced group arrives. Their retained identifiers share the worker memory budget and are released on
completion, checkpoint termination, attempt replacement, or runtime close.

Schema-change checkpoints use an explicit state machine. A graceful close received during an
active schema change is latched, the schema checkpoint finishes first, and the Reader then enters
`DRAINING`. Abort, timeout, and protocol mismatch fail the source.

## Monitoring

Implement `SeaTunnelSource.getManagedSourceCapability()` using `ManagedSourceCapability.builder()`.
Declare the protocol and state versions, both managed Reader and coordinator support, and
`usesSourceEvents(false)` for protocol 1. Readers must honor bounded polling, wakeup and attempt
fencing. Use stable split IDs across recovery. Managed coordinators must declare asynchronous
enumerator support and keep blocking I/O off the event loop. Implement `ManagedSplitEnumerator`.
Call `tryAssignSplits` on the owner thread; remove only the accepted prefix. Snapshot the rest
with its original offsets and resume on `handleSplitRequest` when credit returns. A split that
cannot fit an empty window fails explicitly. The coordinator writes state envelope v2 and reads
v1/v2 with strict capability checks. Older plugins without this contract cannot run managed;
do not downgrade a v2 checkpoint to an earlier draft. Use `LEGACY` or `AUTO` for legacy sources.

The metric names below are prefixes. Each ends in `#<sourceRuntimeId>#attempt-<executionId>`.
Per-record forwarding time (`SourceManagedCollectBlockedNs`) is measured only with engine observability enabled and published once per poll. Soft-budget warnings are limited to one per reader per minute; the violation counter still records every overrun.
Group by source and select the current attempt when charting a restarted job. Command IDs, split IDs, table names, and
exception messages are never metric dimensions.

Monitor at least:

- `SourceManagedMailboxCommands`, `SourceManagedMailboxBytes`, and
  `SourceManagedMailboxOldestAgeMs`.
- `SourceManagedAdmissionTotal`, `SourceManagedAdmissionNs`, and
  `SourceManagedAdmissionBudgetExceededTotal`.
- `SourceManagedCommandQueueNs`, `SourceManagedCommandNs`, and
  `SourceManagedTransportRetryTotal`.
- `SourceManagedAssignmentEntries`, `SourceManagedAssignmentBytes`,
  `SourceManagedAssignmentOldestAgeMs`, and per-state entry counts.
- `SourceManagedAsyncRunning`, `SourceManagedAsyncWaiting`,
  `SourceManagedAsyncTimeoutTotal`, and async queue/execution time.
- `SourceManagedWakeupTotal` and `SourceManagedWakeupTimeoutTotal`.

Stop the rollout when mailbox age grows continuously, reserved capacity is consumed in steady
state, assignment entries grow across successful checkpoints, admission exceeds its budget, async
timeouts occur, or wakeup timeouts are non-zero.

## Reproducible smoke benchmark

After installing the matching dependencies, run each mode in a fresh JVM from the repository root:

```bash
./mvnw -nsu -Dmaven.gitcommitid.skip=true -pl seatunnel-engine/seatunnel-engine-server -Dtest=SourceRuntimePerformanceTest -Dsource.benchmark=legacy test
./mvnw -nsu -Dmaven.gitcommitid.skip=true -pl seatunnel-engine/seatunnel-engine-server -Dtest=SourceRuntimePerformanceTest -Dsource.benchmark=managed test
```

This opt-in test runs FakeSource to Console without row logging, with three readers, 1,000 splits
per reader and 5-second checkpoints. After a 10-second warm-up, use all ten 6-second
`ST11557` windows: divide total `out` by total
`ns` in seconds, and compare process `cpuNs` per output row. Do not add per-table metrics to
task totals. The test checks that managed poll counters advance only in managed mode. Alternate
the run order. `heapAfterGc` sums heap pool usage in bytes after the latest GC event (-1 if no GC
has run), without forcing GC. `admissionMaxNs` is the maximum reported admission time in nanoseconds (-1 if unavailable);
`admissionOver` is the cumulative over-budget count, not a per-window delta. These short single-node
measurements do not establish steady-state heap or replace the production gate below.

Run the job-level legacy override and two consecutive Reader acknowledgement failures at parallelism 3 separately:

```bash
./mvnw -nsu -Dmaven.gitcommitid.skip=true -pl seatunnel-engine/seatunnel-engine-server -Dtest=ManagedSourceRecoveryTest -Dsource.recovery=true test
```

The test checks new attempts, unique and shrinking pending split sets, and that the final attempt
writes exactly the remaining row count to Console. It does not test process loss, cross-node
recovery, or end-to-end exactly-once delivery to a transactional sink.

## Production Gate

Compare the managed lane against the same-hardware, same-JVM legacy baseline:

- Parallelism: `1`, `16`, `128`, and `512`.
- Record size: `128 B`, `1 KiB`, and `16 KiB`.
- Split count: `1x`, `10x`, and `100x` parallelism.
- Checkpoint interval: `10 s` and `60 s`.
- Command load: steady state, `10x` burst, and full-mailbox recovery.
- Duration: at least 30 minutes steady state, 2 hours with failover, and 24 hours soak.

Release criteria are no more than 3% throughput loss, 5% CPU and steady-state heap increase,
checkpoint p99 increase no more than 5% or 100 ms (whichever is larger), admission p99 no more than
5 ms, no operation-thread connector callback within each certified managed component, no configured
capacity violation, and no unbounded assignment growth during the 24-hour soak. A full
Reader-and-coordinator certification must satisfy the operation-thread criterion end to end.

## Rollout And Rollback

1. Keep `enabled: false` while collecting the legacy baseline.
2. Turn it on only in a non-production cluster that runs `FakeSource` workloads and complete
   recovery, rescale, and mailbox saturation tests there first.
3. Canary one Kafka workload after its conformance and performance gates pass.
4. Expand one workload class at a time, and pin other jobs to `LEGACY`.
5. Disable selection for new deployments immediately when a stop condition is reached.

Do not restore a managed checkpoint into the legacy lane. For a recoverable rollback, keep the same
managed selection until the canary is drained, or restart from an earlier compatible legacy
checkpoint or fresh source position. Changing the cluster feature flag does not move a running job,
but the next restore or failover selects the lane again and rejects a checkpoint written by the
other lane, in either direction. The job then cannot recover from that checkpoint until the
previous configuration is restored.

Protocol version 1 intentionally rejects arbitrary custom `SourceEvent` payloads. Such connectors
must remain on the legacy lane until a versioned event codec is introduced. Every managed
capability must therefore answer `usesSourceEvents(...)` explicitly; a connector that declares
`true` fails lane selection at deployment time instead of throwing from its first event at
runtime.
