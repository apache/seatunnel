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

### Savepoint after master loss

A stop-with-savepoint request sent through the SeaTunnel Engine client (CLI `-s <job-id>` and
`SeaTunnelClient#savePointJob`) is **not replayed automatically when the connection to the member
that owns the request is lost**. The request is sent to the master that owns the savepoint operation;
if that member is lost while the request is in flight, the caller receives an error instead of the
client quietly replaying the same request on the newly elected master. This flag is the per-request
default; enabling the Hazelcast client's global `redo-operation` overrides it and restores
replay-on-disconnect for this request as well.

**The REST `stop-job` endpoint is not covered by this flag.** A REST stop-with-savepoint request
never goes through the client codec: the receiving node either forwards `SavePointJobOperation` to
the master or, on the master itself, calls `CoordinatorService#savePoint` directly, so the
non-retryable flag does not apply and the server cannot tell a resubmission from a lost request
either. A REST caller must inspect the job as described below before issuing another request.

**A failed call does not prove that the savepoint was not persisted.** The error may be a
client-side connection error rather than a savepoint failure: the savepoint may have failed before
it started, it may have completed while its response was lost, or it may still have been in
progress when the master disappeared. Because the client lost the connection to the member that
owned the operation, it cannot tell these outcomes apart.

**Do not resubmit the stop/savepoint blindly.** After a master loss the job is usually restored on
the surviving master and can be running again; replaying the stop-with-savepoint then drives the
recovered job into another savepoint and stops it a second time, although the earlier savepoint may
already be complete. Resubmitting for a job that has already stopped fails as well, so a retry loop
does not tell you which outcome you got. Inspect the job first, then retry explicitly only if it is
still needed:

1. Job status: `$SEATUNNEL_HOME/bin/seatunnel.sh -j <job-id>`. `SAVEPOINT_DONE` means the savepoint
   completed and the job finished; `RUNNING` means the job is running again, typically restored on
   the surviving master; `DOING_SAVEPOINT` means a savepoint is still in progress and should be left
   to finish or fail.
2. Checkpoint records: `$SEATUNNEL_HOME/bin/seatunnel.sh --checkpoint-history <job-id>` lists the
   job's checkpoint history, where a savepoint appears as `SAVEPOINT_TYPE`. The latest savepoint per
   pipeline is also reported by the REST API `GET /jobs/checkpoints/:jobId` (`latestSavepoint`, see
   [job checkpoint overview](rest-api-v2.md#get-job-checkpoint-overview)), and the savepoint data
   itself is under the job's checkpoint directory (see
   [Savepoint path layout](#savepoint-path-layout)).
3. Only if the job is still running and no completed savepoint matches what you need, issue a
   **new** stop-with-savepoint explicitly. Treat it as a new request, not as a replay of the lost
   one: it writes another savepoint and stops the job again, and older checkpoints remain subject
   to `checkpoint.storage.max-retained`. Wait until the restored job has settled in `RUNNING`
   before submitting it. The server cannot tell a manual resubmission from the automatic replay
   this change removes, so a request that reaches the new master while the job is still being
   restored puts it back into `DOING_SAVEPOINT`, its checkpoint is never acknowledged and the job
   fails after `checkpoint.timeout` instead of being saved and stopped a second time.

**Version scope.** Both the request protocol definition and its generated client codec carry the
non-retryable flag, so the behavior applies to the SeaTunnel Engine client (CLI and Java client)
built from a release that contains this correction; see the release notes of the first release that
includes it. Client artifacts from older releases still mark the request retryable and keep their
previous behavior, and a mixed-version client/cluster pair follows the client's own retry policy.
This is a retry-policy correction, not a promise of consistent behavior for mixed-version clients.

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
