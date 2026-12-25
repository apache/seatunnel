---
sidebar_position: 8
---

# State Storage and Recovery

## Overview

SeaTunnel Engine (Zeta) persists several categories of state data during job execution. Understanding what
each category stores, where it lives, and how to manage it is critical for running production-grade CDC or
long-running streaming jobs.

| Storage Category | Purpose | Default Location |
|---|---|---|
| Checkpoint | Fault-tolerant snapshots of pipeline operator state | `seatunnel.yaml` `checkpoint.storage` |
| Savepoint | User-triggered named checkpoint for planned stop/restart | Same checkpoint storage, under the job's own directory |
| IMap / MapStore | Distributed in-memory state (job metadata, job state, history) | In memory; optionally persisted through the Hazelcast MapStore configured in `hazelcast.yaml` |

---

## 1. Checkpoint Storage

### What is stored

A checkpoint captures a consistent snapshot of all pipeline operator states at a given point in time.
For a CDC job this includes:

- Binlog / WAL offset (MySQL binlog position, PostgreSQL LSN, Oracle SCN)
- Split-level progress for parallel readers
- 2PC sink transaction state (Doris, StarRocks, Kafka transaction IDs)
- SeaTunnelRow buffers in-flight through transforms

### Storage path layout

```
<namespace>/                          # configured namespace
  <job-id>/
    <timestamp>-<random>-<pipeline-id>-<checkpoint-id>.ser   # one flat state file per checkpoint
```

Each checkpoint is written as a single state file directly under `<namespace>/<job-id>/`; there are no per-pipeline, per-checkpoint or per-task subdirectories. The default namespace depends on `storage.type`: the default `localfile` backend uses `/tmp/seatunnel/checkpoint/` on Linux and `C:\ProgramData\seatunnel\checkpoint\` on Windows, while the `hdfs` backend (and any backend configured through `plugin-config`) falls back to `/seatunnel/checkpoint/` when no `namespace` key is set.

### Configuration reference

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 10000              # milliseconds between checkpoints (default 300000)
      timeout: 60000               # checkpoint completion timeout (ms, default 30000)
      min-pause: -1                # minimum pause (ms) between consecutive checkpoints, -1 disables
      monitor-history-size: 32     # checkpoint history entries kept per pipeline (default 32)
      retain-after-job-cancelled: false   # keep checkpoint data after a job is cancelled
      storage:
        type: hdfs                 # checkpoint storage plugin: hdfs | localfile (default localfile,
                                   # deprecated - use the hdfs plugin instead)
        max-retained: 20           # maximum number of retained checkpoints (default 20)
        plugin-config:
          namespace: /seatunnel/checkpoint/    # must end with /
          storage.type: hdfs       # backend filesystem of the hdfs plugin:
                                   # hdfs | local (default) | s3 | oss | cos | gcs
          fs.defaultFS: hdfs://localhost:9000  # required when storage.type is hdfs
          # For S3 (storage.type: s3):
          # fs.s3a.endpoint: https://s3.amazonaws.com
          # fs.s3a.access.key: <your-access-key>
          # fs.s3a.secret.key: <your-secret-key>
          # Environment credentials:
          # fs.s3a.aws.credentials.provider: com.amazonaws.auth.EnvironmentVariableCredentialsProvider
```

### Checkpoint retention and cleanup

- Checkpoints are **not** automatically deleted by `history-job-expire-minutes`. They must be
  cleaned up manually or via the retention policy below.
- Only the latest `checkpoint.storage.max-retained` checkpoints (default 20) are kept; older
  checkpoint data is removed. Directories of jobs killed unexpectedly may remain on disk.
- By default, canceled jobs still clean up existing checkpoint data. If you want to retain the
  checkpoints generated during job execution for later recovery, set
  `checkpoint.retain-after-job-cancelled: true` in the job `env`, or set
  `seatunnel.engine.checkpoint.retain-after-job-cancelled: true` in `seatunnel.yaml`.
- **Safe cleanup rule**: A checkpoint directory for a job ID can be deleted only after the job has
  been cancelled and you have confirmed that you do not intend to restore it.

---

## 2. Savepoint

### Savepoint vs Checkpoint

| Aspect | Checkpoint | Savepoint |
|---|---|---|
| Trigger | Periodic / automatic | Manual (`$SEATUNNEL_HOME/bin/seatunnel.sh --savepoint <jobId>`) |
| Purpose | Fault tolerance | Planned stop, upgrade, migration |
| Lifecycle | Managed by engine | Managed by operator |
| Retention | Auto-rotated | Kept until manually deleted |

### Triggering a savepoint

```bash
# Trigger a savepoint for a running job (the job stops after the savepoint completes)
$SEATUNNEL_HOME/bin/seatunnel.sh -s <job-id>
# Long forms: --savepoint <job-id> or --savepoint-job <job-id>

# Or via REST API v2
curl -X POST http://<master>:8080/stop-job \
  -H 'Content-Type: application/json' \
  -d '{
    "jobId": <job-id>,
    "isStopWithSavePoint": true,
    "force": false
  }'
```

### Restoring from a savepoint

```bash
# Submit with --restore to resume from the latest savepoint
$SEATUNNEL_HOME/bin/seatunnel.sh --config job.conf --restore <job-id>
```

If the source job has no savepoint, the client rejects the submission while it is planned, before
any job is created, with
`No checkpoint found for jobId=<source-job-id>, restoreMode=SAVEPOINT, restoreSourceJobId=<source-job-id>`;
the client never falls back to a fresh run from offset zero. The same fail-fast contract is enforced
by the REST and application submission paths (see
[REST API job lifecycle](rest-api-job-lifecycle.md)).

For a savepoint-based upgrade of an entire Zeta cluster from one version to another, see [Upgrade SeaTunnel (Zeta)](upgrade.md).

### Restoring from the latest completed checkpoint

```bash
# Submit with --restore-with-checkpoint to resume from the latest completed checkpoint
# The new run gets a new runtime job ID.
$SEATUNNEL_HOME/bin/seatunnel.sh --config job.conf --restore-with-checkpoint <job-id>
```

If the source job has no restore-eligible completed checkpoint, the submission is rejected with
`No checkpoint found for jobId=..., restoreMode=CHECKPOINT, restoreSourceJobId=...` instead of
starting a fresh execution. A canceled job keeps its checkpoints only when it was canceled with
`checkpoint.retain-after-job-cancelled: true` (or the matching `seatunnel.yaml` setting); with the
default `false` its checkpoint data is deleted on cancellation and the job can no longer be
restored from a checkpoint. See
[Checkpoint retention and cleanup](#checkpoint-retention-and-cleanup).

### Savepoint path layout

A savepoint is a checkpoint of savepoint type: it is written to the same checkpoint storage
configured above, under the directory of the job it belongs to (`<namespace>/<job-id>/`). There is
no separate savepoint root directory.

### Safe cleanup

A savepoint can be deleted only if you are certain you will never restore that job from it.
Deleting an active savepoint mid-restore causes the job to fail with a "state not found" error.

---

## 3. IMap and MapStore (Hazelcast Distributed State)

### What IMap stores

SeaTunnel Engine uses Hazelcast IMap as its distributed in-memory key-value store. The main
logical maps used by the engine are:

| IMap Name | Content |
|---|---|
| `engine_runningJobInfo` | Submitted job information and initialization metadata (job id, job name, etc.; metrics live in `engine_finishedJobMetrics` after completion) |
| `engine_runningJobState` | Current state machine status of running jobs and pipelines |
| `engine_stateTimestamps` | Timestamps of job/pipeline state transitions |
| `engine_finishedJobState` | Terminal state for completed, canceled, or failed jobs |
| `engine_finishedJobMetrics` | Final metrics snapshot after job termination |
| `engine_finishedJobVertexInfo` | Execution vertex information of finished jobs |

### MapStore (disk-backed persistence)

By default IMap data is memory-only (replicated across nodes according to the backup count). If all
nodes stop, the data is lost unless the MapStore persistence is enabled. When enabled, the Hazelcast
MapStore writes IMap entries to an external file system (HDFS, S3, or local files through the HDFS
API) so they survive full cluster restarts. This is **separate** from checkpoint storage.

The persistence is configured in `hazelcast.yaml` (see
[Separated Zeta Cluster Deployment](separated-cluster-deployment.md) for details):

```yaml
# hazelcast.yaml
map:
  engine*:
    map-store:
      enabled: true
      initial-mode: EAGER
      factory-class-name: org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory
      properties:
        type: hdfs
        namespace: /tmp/seatunnel/imap     # storage namespace (default /seatunnel-imap when unset)
        clusterName: seatunnel-cluster
        storage.type: hdfs
        fs.defaultFS: hdfs://localhost:9000
```

In separated cluster mode, Master-role members store IMap data; Worker-role members are Hazelcast
lite members and do not own IMap partitions. Persistence can therefore run on multiple Master-role
members, not only the elected active master.

### Relationship between IMap, MapStore, and Checkpoint

```
Checkpoint storage  <──────────────────────────────────────────>  Operator state (offsets, splits)
IMap / MapStore     <──────────────────────────────────────────>  Job/pipeline lifecycle state
```

They are **independent**. Deleting checkpoint storage does not affect IMap, and vice versa.
A job can be restarted from a checkpoint even if the IMap MapStore data is wiped, **but the job ID
and pipeline mapping must be re-submitted** because the running job state is lost.

---

## 4. MapStore File Maintenance

The IMap persistence is an append-only write-ahead log: `FileMapStore` delegates to `IMapFileStorage`,
which appends every state change through the WAL writer into region files under the configured
`namespace`. Each writer has its own region for each IMap. On restart, replay reads all regions of
the IMap and selects the latest mutation of each key in memory; it does not compact the files.

### Optional regional WAL compaction

Regional snapshot compaction reduces repeated updates to the same key in a writer's current
region. It is disabled by default. Enable it in the `map-store.properties` of the relevant IMaps:

```yaml
        type: hdfs
        storage.type: hdfs
        fs.defaultFS: hdfs://localhost:9000  # or file:/// for a single-node cluster
        compaction.enabled: true
        compaction.interval-seconds: 300
        wal.segment-size: 67108864
```

| Property | Type | Default | Description |
|---|---|---|---|
| `compaction.enabled` | boolean | `false` | Enable regional snapshot compaction for HDFS or local-file IMap storage. |
| `compaction.interval-seconds` | long | `300` | Delay in seconds between compaction checks; must be greater than zero. Used when compaction is enabled. |
| `wal.segment-size` | long | `67108864` (64 MiB) | WAL segment rotation size in bytes; must be greater than zero. Used when compaction is enabled. |
| `compaction.max-memory-bytes` | long | `67108864` (64 MiB) | Estimated retained mutation memory budget; also limits one serialized input frame. Must be greater than zero when compaction is enabled. |
| `compaction.max-keys` | long | `100000` | Maximum distinct keys retained per compaction attempt; must be greater than zero when compaction is enabled. |

Compaction requires `storage.type: hdfs` backed by an `hdfs://` or `file:///` file system.
Enabling it for S3, OSS, GCS, or another file-system scheme is rejected; their existing writers
remain unchanged. Keep compaction disabled for those backends.

When enabled, the writer rotates the WAL into segments. One shared background thread per JVM
processes its IMaps sequentially. Each compaction merges only closed segments and the previous
snapshot in that writer's current region. The active segment, other writers' regions, and regions
left by earlier runs are not compacted or adopted. Restart still reads those older regions.

The snapshot retains the latest raw mutation per key, including delete markers and expired puts.
These records must remain because an older value can exist in another region. Consequently,
regional compaction reduces update history but does not bound the total number of historical keys
or reclaim all expired-job metadata. It does not change IMap expiration or checkpoint retention.
If the latest mutations of a key compare equal but carry different expiration times, the snapshot
keeps the one that replay reads first, so replay selects the same expiration time before and after
compaction.

A snapshot becomes visible through atomic rename only after it is completely written. Replay
retries if a snapshot changes during loading. Replay reads one region at a time while it lists the
namespace. Only for a region written with compaction does it hold a listing in memory: the names
and sizes of that one region's files, sorted so that the snapshot is read before the segments.
Segments and uniquely named snapshots retain the
existing WAL record format and filenames ending in `wal.txt`, so earlier releases can replay
stable files. However, older releases cannot safely load while compaction is running. Upgrade all
members using IMap persistence to a release with compaction-aware replay before enabling
compaction. Before rollback or replay with an older release, disable compaction and let any
running compaction finish. The default remains `false`; with compaction disabled, the legacy
single `wal.txt` writer is unchanged.

Replay starts over from the beginning when compaction publishes a snapshot in the region it is
reading, because the files it listed may no longer be that region's contents. Appends do not cause
this. Replay does not wait between attempts, and after five attempts in a row that each met such a
publication the load fails with an error instead of returning a partial view. A region is compacted
at most once per `compaction.interval-seconds`, so keep that interval much longer than the time a
replay takes. With an interval of one second and a region that takes two seconds to read, for
example, every attempt can meet a new snapshot.

Rotation is size-based: interval checks do not close active segments. A writer producing less than
`wal.segment-size` per run gets no compaction; its final tail and previous regions remain for replay.
Use a smaller segment size for low-volume IMaps.

Compaction keeps one latest mutation per distinct key in memory. `compaction.max-memory-bytes`
limits estimated retained mutations, including an allowance for map/object overhead; it is not an
exact JVM heap limit. A serialized input frame exceeding this budget is rejected before its buffer
is allocated. `compaction.max-keys` independently limits the retained key count. Exceeding either
budget defers publication without deleting inputs and pauses compaction for that writer region,
because a retry would read the same files and exceed the budget at the same record. A paused region
no longer tracks its segments in memory. Its files remain for replay, and a restart creates a fresh
region. Increase limits only with sufficient heap alongside the live IMaps. These initial defaults
are safety budgets, not benchmark-derived optima.

An unresolved segment write/close failure retains that file and disables compaction for that writer
region, so later snapshots cannot move records ahead of it. Subsequent writes open another segment;
failed writes are reported to Hazelcast. A segment that fails before any write to it has succeeded
holds no acknowledged record and is deleted instead, so writes rejected during a storage outage do
not leave one file each. Restart creates a fresh region and still replays the old one.
A compaction run that fails for another reason, for example because an input cannot be read or a
replaced input cannot be deleted, is retried at the next interval. A region holds at most 1024
closed segments for compaction. Closing another segment while that many still wait, whether because
runs keep failing or because the shared compaction thread is busy with other regions, pauses
compaction for that region as well, so the segments a region tracks and rereads stay bounded.
Choose `wal.segment-size` and `compaction.interval-seconds` so that a region closes far fewer than
1024 segments between two of its compactions.
A paused region keeps closing one file per `wal.segment-size` of writes until its writer restarts.
On HDFS every file and block occupies NameNode memory, and a directory holds at most 1,048,576
entries by default (`dfs.namenode.fs-limits.max-directory-items`), so do not choose a very small
segment size for IMaps with heavy writes.
Ordinary stop requests cancellation and waits at most five seconds for the current compaction;
uninterruptible filesystem I/O may outlive that wait. If close cannot confirm completion, destruction
fails and does not delete the storage directory. A fatal compaction error is logged and disables
that task until the writer restarts. Continue monitoring WAL growth when compaction is deferred,
paused, or disabled.

**Mitigation:**

- Let finished jobs expire: `history-job-expire-minutes` removes finished-job records from the
  IMaps, which stops them from being persisted again.
- Monitor the namespace directory on the master node:

```bash
du -sh /tmp/seatunnel/imap/   # replace with the namespace you configured in hazelcast.yaml (local file storage, i.e. fs.defaultFS starts with file:///)
hadoop fs -du -s -h <fs-uri>/<namespace>   # for HDFS or object-store backed MapStore
```

Do not delete MapStore files selectively: there are no job-scoped files to pick out, and removing
files by hand can corrupt IMap replay on the next master start. Size the namespace volume instead,
and wipe the whole namespace only while the cluster is stopped and when losing all running-job
IMap state is acceptable.

---

## 5. History Job Expiration

### What `history-job-expire-minutes` does and does NOT do

```yaml
seatunnel:
  engine:
    history-job-expire-minutes: 1440   # 24 hours
```

| Action | Covered by expire? |
|---|---|
| Remove from `engine_finishedJobState` IMap | Yes |
| Remove from `engine_finishedJobMetrics` IMap | Yes |
| Keep the job removed after a cluster restart (IMap persistence enabled) | Yes (the expiration time is persisted with the entry, so an expired job is not loaded again and a job that has not expired yet keeps its remaining time) |
| Delete MapStore persistence files for that job | **No** (regional compaction also retains the latest expired mutation per key) |
| Delete checkpoint storage directories | **No** |
| Delete savepoint data | **No** |

**Key takeaway**: `history-job-expire-minutes` only cleans up the job metadata stored in the
finished-job IMaps. Checkpoint and savepoint directories on HDFS / S3 / local are **never**
touched by this setting. You must manage them separately.

---

## 6. Capacity Planning for Long-Running CDC Jobs

### Checkpoint size estimation

| Source | Typical per-checkpoint size |
|---|---|
| MySQL CDC (1 table, low volume) | 1–10 KB (binlog offset + split state) |
| MySQL CDC (multi-table, 100 splits) | 100 KB – 1 MB |
| MySQL CDC (full snapshot phase) | 10–500 MB (snapshot split states) |
| PostgreSQL CDC (logical replication) | 1–50 KB per table |
| Oracle CDC (LogMiner) | 50 KB – 2 MB |

Formula: `checkpoint_size ≈ N_tables × avg_splits × state_per_split` (only one checkpoint is in flight at a time, so no concurrency factor applies)

### Storage sizing rule of thumb

Retain **at least 3 checkpoints** per job at all times. Allocate:

```
storage_needed = checkpoint_size × 3 × safety_factor(1.5)
```

### IMap storage sizing

Each running CDC job stores approximately:

- 50–200 bytes per pipeline of job state
- 1–2 KB per pipeline per metrics flush

For a cluster running 100 CDC jobs this is in the order of a few MB of IMap data. The MapStore
namespace disk usage grows with the state transition history; plan a few GB per long-running
cluster and monitor it with:

```bash
du -sh /tmp/seatunnel/imap/   # local file storage (fs.defaultFS starts with file:///)
hadoop fs -du -s -h <fs-uri>/<namespace>   # for HDFS or object-store backed MapStore
```

---

## 7. Troubleshooting

### Checkpoint directory growing unboundedly

**Symptom**: HDFS / S3 usage grows continuously even after jobs complete.

**Diagnosis**:

```bash
# List checkpoint directories by job ID
hadoop fs -ls /seatunnel/checkpoint/
# Or for local storage
ls -lh /tmp/seatunnel/checkpoint/
```

**Root cause**: SeaTunnel does not have a built-in TTL on checkpoint directories. Each new
checkpoint adds directories; old ones are only removed if the job completes cleanly and its
state is rotated out.

**Fix**:

1. Query finished job metadata through REST API v2:
   ```bash
   curl "http://<master>:8080/finished-jobs/FINISHED?page=1&rows=100"
   curl "http://<master>:8080/finished-jobs/CANCELED?page=1&rows=100"
   curl "http://<master>:8080/finished-jobs/FAILED?page=1&rows=100"
   curl "http://<master>:8080/finished-jobs/SAVEPOINT_DONE?page=1&rows=100"
   curl "http://<master>:8080/finished-jobs/UNKNOWABLE?page=1&rows=100"
   ```
2. For job IDs not in the response, their checkpoint directories are orphaned and safe to delete.

---

### MapStore namespace directory growing

**Symptom**: The configured MapStore `namespace` directory fills the disk on the master node.

**Diagnosis**:

```bash
du -sh /tmp/seatunnel/imap/   # replace with the namespace you configured in hazelcast.yaml (local file storage, i.e. fs.defaultFS starts with file:///)
hadoop fs -du -s -h <fs-uri>/<namespace>   # for HDFS or object-store backed MapStore
```

**Root cause candidates**:

- Finished jobs are not expiring (`history-job-expire-minutes` is not set or too large)
- Too many running jobs continuously updating their state and metrics

**Fix**:

Enable/tune `history-job-expire-minutes` in `seatunnel.yaml`. MapStore region files cannot be
trimmed per job; reclaiming their space requires stopping the cluster and wiping the whole
namespace, which discards the IMap state of all jobs.

---

### "State not found" error on job restart

**Symptom**: Job fails immediately on restart with `checkpoint state not found` or
`restore pipeline state failed`.

**Cause**: The checkpoint directory was deleted or the storage path was changed.

**Fix**:

1. Verify the checkpoint path in `seatunnel.yaml` matches the actual storage location.
2. If the checkpoint is gone, submit the job fresh (no `--restore` flag). For CDC jobs, decide
   whether to restart from `startup.mode=initial` (re-snapshot) or `startup.mode=latest` (skip
   missed data).

---

### Safe cleanup checklist

Before deleting any state directory:

- [ ] Confirm the job is in `FINISHED`, `CANCELED`, or `FAILED` terminal state
- [ ] Confirm you will not restore from checkpoint or savepoint
- [ ] Confirm the job ID is not referenced in any monitoring or alerting rule
- [ ] For checkpoint storage: delete `<namespace>/<job-id>/` recursively
- [ ] For MapStore data: only a full namespace wipe (cluster stopped) is safe; selective per-job deletion is not supported

---

## See Also

- [Checkpoint Storage Configuration](checkpoint-storage.md)
- [REST API v2](rest-api-v2.md) — query job state and metrics via API
