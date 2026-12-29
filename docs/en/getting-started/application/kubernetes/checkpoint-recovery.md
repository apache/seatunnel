---
sidebar_position: 6
title: Checkpoint Recovery
---

# Kubernetes checkpoint recovery

Recovery creates a new Kubernetes Job. Checkpoint recovery assigns fresh Zeta job IDs. Savepoint recovery reuses the original IDs. This release does not provide automatic master failover or Job restart.

## Choose storage

Supported choices include:

- a caller-owned PVC mounted at `/opt/seatunnel/checkpoints` in the master;
- HDFS;
- object stores supported by native checkpoint storage, including OSS, S3, and COS.

:::note
Remote storage does not require `kubernetes.checkpoint-pvc`. The image must contain the
corresponding filesystem implementation and dependencies.
:::

## Use a PVC

Create a claim:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: seatunnel-checkpoints
  namespace: seatunnel-apps
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 10Gi
```

Add the deployment option:

```hocon
kubernetes.checkpoint-pvc = "seatunnel-checkpoints"
```

Configure native storage in the `seatunnel.yaml` stored in the runtime ConfigMap:

```yaml
seatunnel:
  engine:
    checkpoint:
      interval: 5000
      timeout: 60000
      storage:
        type: hdfs
        max-retained: 3
        plugin-config:
          storage.type: hdfs
          fs.defaultFS: file:///
          namespace: /opt/seatunnel/checkpoints/orders/
```

:::caution
The provider mounts the PVC and configures application metadata persistence. Native checkpoint storage interprets the backend and namespace.
The master user must be able to write to the volume. The application never deletes this PVC.
:::

## Use remote storage

Configure the complete `seatunnel.engine.checkpoint.storage.plugin-config` in the runtime ConfigMap's `seatunnel.yaml`. Application Mode does not parse checkpoint URIs or maintain a backend allowlist. See [Checkpoint Storage](../../../engines/zeta/checkpoint-storage.md) for HDFS, OSS, S3, COS, endpoint, and authentication settings.

## Submit a recovery job

Enable periodic checkpoints and retain the Zeta job ID printed during the original submission:

```hocon
env {
  job.mode = "STREAMING"
  checkpoint.interval = 5000
  checkpoint.retain-after-job-cancelled = true
}
```

After the original application has stopped and a completed checkpoint exists:

```bash
bin/seatunnel-application.sh submit --target kubernetes \
  --config job.conf --application-config kubernetes.conf \
  --restore-job-id PREVIOUS_JOB_ID
```

:::caution
The new submission uses a new job ID and loads the historical job's latest eligible checkpoint.
A missing checkpoint fails the job on the master (the `submit` command has already returned)
instead of silently starting over.
:::

Keep topology, connector versions, state format, and parallelism compatible. Replay after the checkpoint and sink delivery guarantees depend on connector semantics.

## Resume an application and append jobs

Repeat `-c` on the initial submission. To stop manually, choose one of the following commands.

```bash
bin/seatunnel-application.sh stop -t kubernetes -a kubernetes.conf --id OLD_APP_ID
bin/seatunnel-application.sh stop -t kubernetes -a kubernetes.conf --id OLD_APP_ID --savepoint
```

Plain `stop` deletes the application like `cancel`. Recovery uses existing durable checkpoints.
`stop --savepoint` requires network access to the master Pod’s Hazelcast port and all unfinished jobs to be `RUNNING`.
Savepoints are independent and may partially succeed. Use `status --wait` to confirm completion before resubmitting.

```bash
bin/seatunnel-application.sh submit -t kubernetes -a kubernetes.conf \
  --restore-application-id OLD_APP_ID --add-config payments.conf
```

Omit `--add-config` to resume only existing jobs. Repeat it to append more jobs.
Reuse the durable storage and namespace.
Only `--restore-application-id` loads a previous application’s job plan. Fresh submissions and `--restore-job-id` never read an old plan.
Stop the original application before restoring. Submission does not query its Kubernetes Job or Pods, so recovery works after Kubernetes removes them.

- Finished jobs are skipped. Jobs stopped with savepoints resume from those savepoints under their original IDs.
- Failed or canceled jobs receive fresh IDs and load their latest eligible checkpoints by historical ID.
- Added jobs start fresh by default. The master logs the assigned IDs. Missing metadata or required state fails the application.

:::caution
The master stores the original job documents and IDs in `engine_application_job_plans` by application ID. It stores successful results in `engine_application_job_results` by application ID and job ID.
With `kubernetes.checkpoint-pvc`, FileMapStore defaults to the `imap/` directory on the mounted volume. An existing MapStore takes precedence.
For other storage, enable [MapStore persistence](../../../engines/zeta/state-storage-and-recovery.md) for these maps in the master’s Hazelcast configuration.
Keep the same storage namespace and MapStore `clusterName` across deployments. In-memory IMaps disappear when the cluster shuts down.

Restrict access and reference Secrets through `${VAR}`. Literal credentials in the files are persisted.
:::
