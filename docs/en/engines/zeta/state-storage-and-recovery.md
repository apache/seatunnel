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

SeaTunnel Engine also creates a short-lived internal map named `engine_gracefulMemberRemoval`.
When Hazelcast emits `SHUTTING_DOWN` for an intentional in-process shutdown, SeaTunnel writes the
departing server member's address into this map before Hazelcast disables distributed-object proxies.
This works with Hazelcast's default `TERMINATE` shutdown-hook policy as well as `GRACEFUL`; abrupt
process loss such as `kill -9`, an OOM kill, or a network partition does not publish a marker.

Keep worker and master clocks synchronized. Hazelcast expires the entry after five minutes. The
coordinator also checks the shutdown timestamp to reject stale markers for a reused address. If
the timestamp differs from the coordinator's clock by more than five minutes in either direction,
the coordinator ignores the marker even if it is still in the map.

After notifying the affected tasks, a stable coordinator tries to remove the matching marker.
During recovery it skips this cleanup so restored tasks can still read the marker until it expires.
If the master fails after cleanup, its in-memory classification is lost. A new master that finds
the worker missing without a valid marker logs the offline task failure at `ERROR`.

- If the marker is present and still valid, the resulting `deployed node offline` task failure is
  logged at `WARN`.
- If the marker is absent, expired, or never written, the same offline failure remains at `ERROR`.
- Both paths report the task as `FAILED`. The log level does not change the failure details in job history.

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

In separated cluster mode only the Master node stores IMap data, so this configuration takes effect
on the Master node.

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
`namespace`. Entries of all jobs are appended into the same region files, so the files keep growing
while jobs keep running.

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
| Delete MapStore persistence files for that job | **No** (the expired records stay in the IMap storage files) |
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
