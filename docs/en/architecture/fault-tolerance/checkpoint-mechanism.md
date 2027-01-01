---
sidebar_position: 1
title: Checkpoint Mechanism
---

# Checkpoint Mechanism

## 1. Overview

### 1.1 Problem Background

Distributed data processing systems face critical challenges for fault tolerance:

- **State Loss**: How to preserve processing state across failures?
- **Exactly-Once**: How to ensure each record is processed exactly once?
- **Distributed Consistency**: How to create consistent snapshots across distributed tasks?
- **Performance**: How to checkpoint without blocking data processing?
- **Recovery**: How to efficiently restore state after failures?

### 1.2 Design Goals

SeaTunnel's checkpoint mechanism aims to:

1. **Guarantee Exactly-Once Semantics**: Consistent state snapshots + two-phase commit
2. **Minimize Overhead**: Asynchronous checkpoint, no data processing blocking
3. **Fast Recovery**: Restore from latest checkpoint in seconds
4. **Distributed Coordination**: Coordinate checkpoints across hundreds of tasks
5. **Pluggable Storage**: Support multiple storage backends (HDFS, S3, Local, OSS)

### 1.3 Theoretical Foundation

SeaTunnel's checkpoint is based on the **Chandy-Lamport distributed snapshot algorithm**:

**Key Idea**: Insert special markers (barriers) into data streams. When a task receives barrier:
1. Snapshot its local state
2. Forward barrier downstream
3. Continue processing

Result: Globally consistent snapshot without pausing entire system.

**Reference**: ["Distributed Snapshots: Determining Global States of Distributed Systems"](https://lamport.azurewebsites.net/pubs/chandy.pdf) (Chandy & Lamport, 1985)

## 2. Architecture Design

### 2.1 Checkpoint Architecture

```mermaid
flowchart TD
    jobMaster["JobMaster<br/>One per job"]
    coordinator["CheckpointCoordinator<br/>Trigger checkpoints<br/>Generate checkpoint IDs<br/>Track pending checkpoints<br/>Collect acknowledgements<br/>Persist completed checkpoints"]
    source["Source tasks<br/>Receive barrier<br/>Snapshot state<br/>ACK"]
    transform["Transform tasks<br/>Receive barrier<br/>Snapshot state<br/>Forward barrier<br/>ACK"]
    sink["Sink tasks<br/>Receive barrier<br/>Prepare commit<br/>Snapshot state<br/>ACK"]
    storage["CheckpointStorage<br/>HDFS / S3 / Local / OSS<br/>CompletedCheckpoint with task states"]

    jobMaster --> coordinator
    coordinator -- "Trigger barrier" --> source
    source -- "Barrier propagation" --> transform
    transform -- "Barrier propagation" --> sink
    sink -- "All ACKs received" --> storage

    classDef layerBlue fill:#0f1d33,stroke:#5db8e2,stroke-width:2px,color:#f8fbff;
    classDef layerCyan fill:#0c2530,stroke:#2dd4bf,stroke-width:2px,color:#f8fbff;
    classDef layerPurple fill:#1f1a34,stroke:#8d7cf6,stroke-width:2px,color:#f8fbff;

    class jobMaster,coordinator layerBlue;
    class source,transform,sink layerCyan;
    class storage layerPurple;
    linkStyle default stroke:#5db8e2,stroke-width:2px;
```

### 2.2 Key Data Structures

#### CheckpointCoordinator

```java
public class CheckpointCoordinator {
    // Checkpoint ID generator
    private final CheckpointIDCounter checkpointIdCounter;

    // Checkpoint execution plan
    private final CheckpointPlan checkpointPlan;

    // Pending checkpoints (in progress)
    private final Map<Long, PendingCheckpoint> pendingCheckpoints;

    // Completed checkpoints (success)
    private final ArrayDeque<String> completedCheckpointIds;

    // Latest completed checkpoint
    private CompletedCheckpoint latestCompletedCheckpoint;

    // Checkpoint storage
    private final CheckpointStorage checkpointStorage;

    // Configuration
    private final long checkpointInterval;      // Trigger interval (ms)
    private final long checkpointTimeout;       // Timeout (ms)
    private final int minPauseBetweenCheckpoints; // Min pause (ms)
}
```

#### PendingCheckpoint

Represents in-progress checkpoint.

```java
public class PendingCheckpoint {
    private final long checkpointId;
    private final CheckpointType checkpointType; // CHECKPOINT or SAVEPOINT
    private final long triggerTimestamp;

    // Tasks that haven't acknowledged yet
    private final Set<Long> notYetAcknowledgedTasks;

    // Collected action states (from task ACKs)
    private final Map<ActionStateKey, ActionState> actionStates;

    // Task statistics (records processed, bytes, etc.)
    private final Map<Long, TaskStatistics> taskStatistics;

    // Future completed when all tasks ACK
    private final CompletableFuture<CompletedCheckpoint> completableFuture;

    /**
     * Called when task acknowledges checkpoint
     */
    public void acknowledgeTask(long taskId, List<ActionSubtaskState> states,
                                TaskStatistics statistics) {
        notYetAcknowledgedTasks.remove(taskId);

        // Collect states
        for (ActionSubtaskState state : states) {
            actionStates.computeIfAbsent(state.getKey(), k -> new ActionState())
                        .putSubtaskState(state);
        }

        // Collect statistics
        taskStatistics.put(taskId, statistics);

        // Check if all tasks acknowledged
        if (notYetAcknowledgedTasks.isEmpty()) {
            completeCheckpoint();
        }
    }

    private void completeCheckpoint() {
        CompletedCheckpoint completed = new CompletedCheckpoint(
            checkpointId, actionStates, taskStatistics, System.currentTimeMillis()
        );
        completableFuture.complete(completed);
    }
}
```

#### CompletedCheckpoint

Persisted checkpoint data.

```java
public class CompletedCheckpoint implements Serializable {
    private final long checkpointId;
    private final Map<ActionStateKey, ActionState> taskStates;
    private final Map<Long, TaskStatistics> taskStatistics;
    private final long completedTimestamp;
}

public class ActionState implements Serializable {
    private final ActionStateKey key; // (pipelineId, actionId)
    private final Map<Integer, ActionSubtaskState> subtaskStates;
}

public class ActionSubtaskState implements Serializable {
    private final int subtaskIndex;
    private final byte[] state; // Serialized state
}
```

### 2.3 CheckpointStorage

Abstraction for checkpoint persistence. Checkpoints are stored as `PipelineState` records (one per pipeline).

```java
public interface CheckpointStorage {
    /**
     * Save checkpoint to storage
     */
    String storeCheckPoint(PipelineState state) throws CheckpointStorageException;

    /**
     * Async save checkpoint to storage
     */
    void asyncStoreCheckPoint(PipelineState state) throws CheckpointStorageException;

    /**
     * Get all checkpoints of a job; returns an empty list if no data is found
     */
    List<PipelineState> getAllCheckpoints(String jobId) throws CheckpointStorageException;

    /**
     * Get the latest checkpoint of every pipeline of a job
     */
    List<PipelineState> getLatestCheckpoint(String jobId) throws CheckpointStorageException;

    /**
     * Get the latest checkpoint of one pipeline
     */
    PipelineState getLatestCheckpointByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException;

    /**
     * Get all checkpoints of one pipeline
     */
    List<PipelineState> getCheckpointsByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException;

    /**
     * Get one checkpoint by id
     */
    PipelineState getCheckpoint(String jobId, String pipelineId, String checkpointId)
            throws CheckpointStorageException;

    /**
     * Delete checkpoint data by job, by pipeline, or by a list of checkpoint ids
     */
    void deleteCheckpoint(String jobId);
    void deleteCheckpoint(String jobId, String pipelineId, String checkpointId);
    void deleteCheckpoint(String jobId, String pipelineId, List<String> checkpointIdList);
}
```

**Implementations**:
- `LocalFileStorage`: Local file system (testing)
- `HdfsStorage`: Hadoop FileSystem-based backend; can work with HDFS/S3A/etc depending on Hadoop configuration

Note: S3 and OSS support are provided through Hadoop FileSystem configuration (e.g., `fs.s3a.impl`) rather than separate CheckpointStorage implementations.

## 3. Checkpoint Flow

### 3.1 Trigger Checkpoint

```mermaid
sequenceDiagram
    participant Timer as Periodic Timer
    participant Coord as CheckpointCoordinator
    participant Plan as CheckpointPlan

    Timer->>Coord: Trigger (every 60s)
    Coord->>Coord: Generate checkpointId (123)

    Coord->>Coord: Check conditions
    Note over Coord: • Min pause elapsed?<br/>• Max concurrent not exceeded?<br/>• Previous checkpoint complete?

    Coord->>Coord: Create PendingCheckpoint(123)
    Coord->>Plan: Get starting tasks

    loop For each starting task
        Coord->>Task: Send CheckpointBarrierTriggerOperation(123)
    end

    Coord->>Coord: Start timeout timer (default 30s)
```

**Trigger Conditions**:
1. Checkpoint interval elapsed (e.g., 60 seconds)
2. Minimum pause between checkpoints elapsed (e.g., 10 seconds)
3. Number of concurrent checkpoints < max (e.g., 1)
4. No checkpoint in progress (for single concurrent)

### 3.2 Barrier Propagation

```mermaid
sequenceDiagram
    participant Coord as Coordinator
    participant Source as SourceTask
    participant Transform as TransformTask
    participant Sink as SinkTask

    Coord->>Source: Trigger barrier(123)

    Source->>Source: Receive barrier
    Source->>Source: snapshotState() → splits, offsets
    Source->>Coord: ACK(state)
    Source->>Transform: Forward barrier(123)

    Transform->>Transform: Receive barrier
    Transform->>Transform: snapshotState() → transform state
    Transform->>Coord: ACK(state)
    Transform->>Sink: Forward barrier(123)

    Sink->>Sink: Receive barrier
    Sink->>Sink: prepareCommit(checkpointId) → commitInfo
    Sink->>Sink: snapshotState() → writer state
    Sink->>Coord: ACK(commitInfo + state)

    Coord->>Coord: All ACKs received
    Coord->>Coord: Create CompletedCheckpoint
```

**Barrier Flow Rules**:
1. **Source Tasks**: Start of pipeline, receive barrier from coordinator
2. **Transform Tasks**: Receive from upstream, snapshot, forward downstream
3. **Sink Tasks**: End of pipeline, receive from upstream, snapshot, no forward

**Barrier Alignment** (for tasks with multiple inputs):
| Input | Arrival pattern | Alignment behavior |
|-------|-----------------|--------------------|
| `Input 1` | `barrier-123` arrives first | This input waits at the alignment point |
| `Input 2` | `barrier-123` arrives later | Once the same barrier arrives here, the task snapshots state and resumes downstream emission |

### 3.3 State Snapshot

Each task type snapshots different state:

**SourceTask**:
```java
@Override
public void triggerBarrier(long checkpointId) {
    // 1. Snapshot SourceReader state (splits + offsets)
    List<byte[]> states = sourceFlowLifeCycle.snapshotState(checkpointId);

    // 2. Create ActionSubtaskState
    ActionSubtaskState state = new ActionSubtaskState(subtaskIndex, states);

    // 3. Send ACK to coordinator
    sendAcknowledgement(checkpointId, Collections.singletonList(state));

    // 4. Forward barrier downstream
    forwardBarrierToDownstream(checkpointId);
}
```

**TransformTask**:
```java
@Override
public void triggerBarrier(long checkpointId) {
    // 1. Snapshot Transform state (usually stateless, empty state)
    List<byte[]> states = transformFlowLifeCycle.snapshotState(checkpointId);

    // 2. Create ActionSubtaskState
    ActionSubtaskState state = new ActionSubtaskState(subtaskIndex, states);

    // 3. Send ACK
    sendAcknowledgement(checkpointId, Collections.singletonList(state));

    // 4. Forward barrier
    forwardBarrierToDownstream(checkpointId);
}
```

**SinkTask**:
```java
@Override
public void triggerBarrier(long checkpointId) {
    // 1. Prepare commit (TWO-PHASE COMMIT)
    Optional<CommitInfoT> commitInfo = sinkWriter.prepareCommit(checkpointId);

    // 2. Snapshot writer state
    List<StateT> writerStates = sinkWriter.snapshotState(checkpointId);

    // 3. Create ActionSubtaskState (includes both commit info and state)
    ActionSubtaskState state = new ActionSubtaskState(
        subtaskIndex,
        serialize(writerStates),
        commitInfo.orElse(null)
    );

    // 4. Send ACK (NO forwarding - end of pipeline)
    sendAcknowledgement(checkpointId, Collections.singletonList(state));
}
```

### 3.4 Checkpoint Completion

```mermaid
sequenceDiagram
    participant Coord as CheckpointCoordinator
    participant Pending as PendingCheckpoint
    participant Storage as CheckpointStorage
    participant Committer as SinkCommitter
    participant Tasks as All Tasks

    Pending->>Pending: All tasks ACKed

    Pending->>Coord: notifyCheckpointComplete()

    Coord->>Coord: Create CompletedCheckpoint
    Coord->>Storage: Persist checkpoint
    Storage-->>Coord: Success

    Coord->>Committer: commit(commitInfos)
    Committer-->>Coord: Success

    Coord->>Tasks: notifyCheckpointComplete(123)
    Tasks->>Tasks: Cleanup resources

    Coord->>Storage: Delete old checkpoints
```

**Completion Steps**:
1. All tasks acknowledged
2. Create `CompletedCheckpoint` from `PendingCheckpoint`
3. Persist checkpoint to storage
4. Trigger sink commit (two-phase commit)
5. Notify all tasks of completion
6. Cleanup old checkpoints (retain last N)

### 3.5 Checkpoint Timeout

```java
// CheckpointCoordinator
private void startCheckpointTimeout(long checkpointId, long timeoutMs) {
    scheduledExecutor.schedule(() -> {
        PendingCheckpoint pending = pendingCheckpoints.get(checkpointId);
        if (pending != null && !pending.isCompleted()) {
            LOG.warn("Checkpoint {} timeout after {}ms, {} tasks not yet acknowledged",
                     checkpointId, timeoutMs, pending.getNotYetAcknowledgedTasks());

            // Fail checkpoint
            pending.abort();
            pendingCheckpoints.remove(checkpointId);

            // Trigger job failover if needed
            handleCheckpointFailure(checkpointId);
        }
    }, timeoutMs, TimeUnit.MILLISECONDS);
}
```

**Timeout Handling**:
- Default timeout: 30 seconds (30000 ms engine default); jobs can override it via the env option `checkpoint.timeout`
- If timeout, checkpoint fails
- Job continues with previous checkpoint
- Next checkpoint will be triggered per schedule

## 4. Recovery Process

### 4.1 Restore from Checkpoint

```mermaid
sequenceDiagram
    participant JM as JobMaster
    participant Storage as CheckpointStorage
    participant Source as SourceTask
    participant Sink as SinkTask

    JM->>Storage: getLatestCheckpoint()
    Storage-->>JM: CompletedCheckpoint(123)

    JM->>JM: Extract states per task

    JM->>Source: Deploy with NotifyTaskRestoreOperation
    activate Source
    Source->>Source: restoreState(splits, offsets)
    Source->>Source: Seek to checkpointed offset
    Source-->>JM: Ready
    deactivate Source

    JM->>Sink: Deploy with NotifyTaskRestoreOperation
    activate Sink
    Sink->>Sink: restoreWriter(writerState)
    Sink->>Sink: Restore uncommitted transactions
    Sink-->>JM: Ready
    deactivate Sink

    JM->>Source: Start execution
    JM->>Sink: Start execution
```

**Restore Steps**:
1. JobMaster retrieves latest `CompletedCheckpoint` from storage
2. Extract state for each task (by ActionStateKey and subtaskIndex)
3. Deploy tasks with `NotifyTaskRestoreOperation` containing state
4. Tasks restore state:
   - **SourceReader**: Restore splits and offsets, seek to position
   - **Transform**: Restore transform state (usually none)
   - **SinkWriter**: Restore writer state, may have uncommitted transactions
5. Tasks transition to READY_START state
6. Job resumes execution

**Example: JDBC Source Recovery**:
```java
public class JdbcSourceReader {
    @Override
    public void restoreState(List<JdbcSourceState> states) {
        for (JdbcSourceState state : states) {
            JdbcSourceSplit split = state.getSplit();
            long offset = state.getCurrentOffset();

            // Restore split with offset
            pendingSplits.add(split);

            // When processing split, start from offset
            String query = split.getQuery() + " OFFSET " + offset;
        }
    }
}
```

### 4.2 Exactly-Once Recovery

Combination of checkpoint restore + sink two-phase commit ensures exactly-once:

```
Checkpoint N (completed):
  Source offsets: [100, 200, 300]
  Sink prepared commits: [XID-1, XID-2, XID-3]
  Sink committer commits XID-1, XID-2, XID-3

                    ↓ [Failure]

Recovery from Checkpoint N:
  1. Restore source offsets: [100, 200, 300]
  2. Sources start reading from offset 100, 200, 300
  3. Sink writers restore state (may have uncommitted XIDs)
  4. Sink committer retries committing XIDs (idempotent)

Result: Records 0-99, 100-199, 200-299 committed exactly once
        Records from 100+ reprocessed but not duplicated (idempotent commit)
```

### 4.3 Master Failover with Idle Source Readers

For a running streaming pipeline, Zeta keeps checkpointing after a master switch even when
an unbounded source reader group has already finished through the idle-close handshake.
Every enumerator and committer must still be running, and each finished reader group must
contain at least one source with all its sources unbounded. Bounded sources, non-source
groups, failed groups and unknown states do not qualify. A finished enumerator is not an
idle reader and follows the existing restart path.

The new master reconstructs the closed reader groups from the distributed execution states
before creating the next checkpoint, so it does not wait for acknowledgements from tasks
that have already exited. This decision applies only to master failover of a running
pipeline; it does not change normal execution, configuration defaults or the persisted
checkpoint format. The execution state and source boundedness identify eligible groups;
they do not record the original reason for closure.

## 5. Configuration and Tuning

### 5.1 Checkpoint Configuration

```hocon
env {
  # Enable checkpoint
  checkpoint.interval = 60000 # Trigger every 60 seconds

  # Checkpoint timeout
  checkpoint.timeout = 600000 # 10 minutes

  # Min pause between checkpoints
  min-pause = 10000 # 10 seconds
}
```

Checkpoint storage is configured on the engine side (e.g., `config/seatunnel.yaml` under `seatunnel.engine.checkpoint.storage`), rather than as job-level `env` options.

The size of the checkpoint history the monitor retains is also engine-side:

```yaml
seatunnel:
  engine:
    checkpoint:
      monitor-history-size: 32   # default
```

This is how many checkpoint history entries are kept per pipeline for the
`/jobs/checkpoints/{jobId}` REST endpoint; completed and failed checkpoints
share the window. Valid values are 1 to 4096.

It bounds how far back a client can compare a job against its own past, which
matters for spotting a gradual slowdown. Note that it is a count, not a
duration: how much time it covers depends on each job's own
`checkpoint.interval`, while the option itself is cluster-wide. At the default
interval of 300000ms, 32 entries cover roughly 2.5 hours; on a job
checkpointing every 10000ms they cover only about 5 minutes.

The history is stored in the cluster-wide checkpoint overview map, and every
checkpoint event rewrites that whole entry, so a larger window costs master
CPU, network and backup traffic as well as heap — not heap alone. The value is
read once at master startup, so changing it requires a restart.

### 5.2 Tuning Guidelines

**Checkpoint Interval**:
- **Shorter interval**: Faster recovery, higher overhead
- **Longer interval**: Lower overhead, slower recovery

**Trade-offs**:
- Shorter interval → More frequent I/O → Higher storage cost
- Longer interval → Less overhead → Longer recovery time

**Rule of Thumb**: Set interval to tolerable recovery time (data loss window).

**Checkpoint Timeout**:
- Should be >> checkpoint interval
- Depends on state size and storage speed
- Choose based on end-to-end latency, state size, and checkpoint storage throughput

**Storage Selection (SeaTunnel Engine)**:
- `localfile` (LocalFileStorage): local filesystem, non-HA
- `hdfs` (HdfsStorage): Hadoop FileSystem-based backend; can work with HDFS/S3A/etc depending on Hadoop configuration

## 6. Performance Optimization

### 6.1 Async Checkpoint

State snapshot doesn't block data processing:

```java
public class AsyncSnapshotSupport {
    @Override
    public void snapshotState(long checkpointId) {
        // 1. Create snapshot of current state (fast, in-memory copy)
        StateSnapshot snapshot = createSnapshot();

        // 2. Continue data processing (doesn't wait for serialization/upload)
        // ...

        // 3. Async serialize and upload
        CompletableFuture.runAsync(() -> {
            byte[] serialized = serialize(snapshot);
            checkpointStorage.upload(checkpointId, serialized);
        }, executorService);
    }
}
```

### 6.2 Incremental Checkpoint (Future)

Only checkpoint changed state:

```java
// Full checkpoint (first)
Checkpoint 1: State = 1GB → Upload 1GB

// Incremental checkpoints (subsequent)
Checkpoint 2: State = 1.1GB → Upload 100MB (delta)
Checkpoint 3: State = 1.05GB → Upload 0MB (deletion doesn't upload)
```

**Benefits**:
- Reduce checkpoint time
- Lower storage I/O
- Faster checkpoint completion

**Challenges**:
- More complex state management
- Need to track state changes
- Restore requires chain of deltas

### 6.3 Local State Backend (Future)

Store hot state locally, checkpoint only summary:

```java
// RocksDB local state backend
class RocksDBStateBackend {
    private final RocksDB rocksDB; // Fast local SSD

    @Override
    public void put(String key, byte[] value) {
        rocksDB.put(key.getBytes(), value); // Local write (fast)
    }

    @Override
    public byte[] snapshotState() {
        // Only checkpoint RocksDB snapshot reference
        return rocksDB.createCheckpoint().getBytes();
    }
}
```

## 7. Best Practices

### 7.1 State Size Optimization

**1. Keep State Small**:
```java
// ❌ BAD: Buffer entire dataset
class BadSourceReader {
    private List<SeaTunnelRow> bufferedRows = new ArrayList<>(); // May be huge!

    List<State> snapshotState() {
        return serialize(bufferedRows); // Huge state
    }
}

// ✅ GOOD: Track offset only
class GoodSourceReader {
    private long currentOffset = 0;

    List<State> snapshotState() {
        return serialize(currentOffset); // Small state
    }
}
```

**2. Use Efficient Serialization**:
- Prefer Protobuf, Kryo over Java serialization
- Compress large state (gzip, snappy)

### 7.2 Monitoring

**Key Metrics**:
- `checkpoint_duration`: Time from trigger to completion
- `checkpoint_size`: Size of persisted checkpoint
- `checkpoint_failure_rate`: Percentage of failed checkpoints
- `checkpoint_alignment_duration`: Time spent aligning barriers

**Alerting**:
- Alert if `checkpoint_duration` > threshold (e.g., 5 minutes)
- Alert if `checkpoint_failure_rate` > 10%
- Alert if no checkpoint completed in 2x interval

### 7.3 Troubleshooting

**Problem**: Checkpoint timeout

**Possible Causes**:
1. Task stuck (slow data processing)
2. Large state (slow serialization/upload)
3. Slow storage (network/disk I/O)
4. Barrier alignment slow (skewed data)

**Solutions**:
- Increase checkpoint timeout
- Optimize state size
- Use faster storage
- Tune parallelism

**Problem**: High checkpoint overhead

**Possible Causes**:
1. Checkpoint interval too short
2. Large state size
3. Slow storage

**Solutions**:
- Increase checkpoint interval
- Optimize state size
- Enable incremental checkpoint (when available)

## 8. Related Resources

- [Architecture Overview](../overview.md)
- [Design Philosophy](../design-philosophy.md)
- [Engine Architecture](../engine/engine-architecture.md)
- [Sink Architecture](../api-design/sink-architecture.md)
- [Exactly-Once Semantics](exactly-once.md)

## 9. References

### Key Source Files

- [CheckpointCoordinator.java](../../../../seatunnel-engine/seatunnel-engine-server/src/main/java/org/apache/seatunnel/engine/server/checkpoint/CheckpointCoordinator.java)
- [PendingCheckpoint.java](../../../../seatunnel-engine/seatunnel-engine-server/src/main/java/org/apache/seatunnel/engine/server/checkpoint/PendingCheckpoint.java)
- [CheckpointStorage.java](../../../../seatunnel-engine/seatunnel-engine-storage/checkpoint-storage-api/src/main/java/org/apache/seatunnel/engine/checkpoint/storage/api/CheckpointStorage.java)

### Academic Papers

- Chandy, K. M., & Lamport, L. (1985). ["Distributed Snapshots: Determining Global States of Distributed Systems"](https://lamport.azurewebsites.net/pubs/chandy.pdf)
- Carbone, P., et al. (2017). ["State Management in Apache Flink"](http://www.vldb.org/pvldb/vol10/p1718-carbone.pdf)

### Further Reading

- [Apache Flink Checkpointing](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/fault-tolerance/checkpointing/)
- [Spark Structured Streaming Checkpointing](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html#recovering-from-failures-with-checkpointing)
