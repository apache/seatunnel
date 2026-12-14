---
sidebar_position: 9
---

# Upgrade SeaTunnel (Zeta)

## Overview

This guide describes how to upgrade a SeaTunnel Engine (Zeta) installation from one released version to another. The approach is stop-and-restore: take a savepoint of each running streaming job, stop the cluster, install the new version, start it, and restore the jobs from their savepoints.

The worked example upgrades from **3.0.0** to **3.1.0**.

Scope: Zeta engine, streaming jobs. This guide does not cover the Flink and Spark engines, clusters that run two versions at the same time, or Kubernetes and YARN specifics. See [Evidence and Limitations](#evidence-and-limitations) for what was tested.

:::caution Warning
Whether a savepoint can be restored depends on the connectors a job uses. Read the incompatible changes for every connector in your jobs before you upgrade.
:::

## Before You Upgrade

1. **Read the incompatible changes** for every version between your current version and the target, in [Incompatible Changes](../../introduction/concepts/incompatible-changes.md). For 3.0.0 to 3.1.0, pay particular attention to the entries on runtime requirements, runtime metric counters after a restore, the `-i` variable syntax, the native CLI help exit code, REST API pagination validation, and the Helm chart REST API default.

2. **Check the Java version on every node.** 3.0.0 is built for Java 8, and 3.1.0 requires Java 11 or newer. On Java 8, the 3.1.0 start scripts stop with `Error: SeaTunnel requires Java 11 or newer, but Java 8 was detected.` Review any custom `jvm_options` files for flags that Java 11 removed, because the JVM refuses to start on an unknown flag.

3. **Record the running jobs**: their job IDs and the configuration files used to submit them. Restoring a job needs the same job ID and its configuration file. See [User Command](user-command.md) for listing jobs.

4. **Back up** the `config` directory, the connector jars you installed, and the checkpoint storage directory. See [Checkpoint Storage](checkpoint-storage.md) and [State Storage and Recovery](state-storage-and-recovery.md) for where each kind of state is stored.
If you persist the IMap with a file-based MapStore (configured in `hazelcast.yaml`), back up that directory as well.

5. **Prepare the new package in a separate directory.** Do not overwrite the running installation, so that you can roll back.

6. **Install the connectors your jobs use into the new package.** The release package does not contain every connector. A job restored without its connectors fails with an error such as `Plugin PluginIdentifier{engineType='seatunnel', pluginType='source', pluginName='LocalFile'} not found`.

7. **Carry your configuration over deliberately.** Compare your `seatunnel.yaml`, `hazelcast*.yaml` and `jvm_*options` files with the new version's defaults, and copy only your own settings. Configure the new installation with the same checkpoint storage as the old one, because the restore reads the savepoint from it.

## Upgrade Procedure

1. **Take a savepoint of each streaming job** on the old version:

   ```shell
   ${SEATUNNEL_HOME}/bin/seatunnel.sh -s <jobId>
   ```

   The job stops when the savepoint completes. The client that submitted the job reports `Job (<jobId>) end with state SAVEPOINT_DONE`. If the REST API is enabled, you can also list finished jobs in that state, as described in [State Storage and Recovery](state-storage-and-recovery.md).

   :::caution Warning
   Do not cancel a job to stop it before the upgrade. Canceling deletes the job's breakpoint information, and the job can no longer be restored with `-r`. See [User Command](user-command.md).
   :::

2. **Stop all cluster nodes** of the old version. See *Stop cluster* in [User Command](user-command.md).

3. **Start the new version** from its own directory, on Java 11 or newer, with the connectors and configuration prepared in the previous section. See *Start cluster* in [User Command](user-command.md). Wait until the node has registered before submitting anything.

4. **Restore each job** with the same configuration file and job ID:

   ```shell
   ${SEATUNNEL_HOME}/bin/seatunnel.sh --config <the job's configuration file> -r <jobId>
   ```

   The client reports `Start with SAVEPOINT, load checkpoint state from job client`, and the job runs under its original job ID.

Batch jobs are not covered by this procedure. Let them finish before you stop the cluster.

## Verify the Upgrade

1. **Check the job status.** Each restored job should move from `PENDING` to `RUNNING`. See *Viewing The Job Status* in [User Command](user-command.md).
2. **Check the output.** Compare what the restored job writes with what you expect, for example row counts or sample records in the target. Do not rely on runtime metric counters alone, because they can restart from zero after a restore. See [Incompatible Changes](../../introduction/concepts/incompatible-changes.md).
3. **Check the logs** of the new nodes for errors, especially `not found` errors for plugins.

## Roll Back

:::caution Warning
The steps in this section were not tested. They follow from how savepoints and installations work. Try them in a test environment before you rely on them.
:::

Keep the old installation directory and the backup of the checkpoint storage until you are sure the upgrade succeeded.

1. Stop the new cluster nodes.
2. Restore the backed-up checkpoint storage directory, so that the savepoints are in the state they had before the upgrade.
3. Start the old installation with its original configuration and connectors, on its original Java version.
4. Restore the jobs with `-r <jobId>` and the original configuration files.
5. If you configured file-based IMap persistence, restore its backed-up directory too. The [Incompatible Changes](../../introduction/concepts/incompatible-changes.md) entry on file-based IMap storage says that persisted WAL data written by a newer version may not be readable by older releases, so a downgrade can require deleting or rewriting that data. Whether this affects your version pair was not tested.

Data that a restored job already wrote to the target stays there. Plan for duplicates or reconcile the target if jobs ran on the new version.

## Evidence and Limitations

| Step | Evidence |
|---|---|
| The new version requires Java 11 and fails clearly on Java 8 | Tested: started the 3.1.0 cluster script on Java 1.8.0_514 |
| A savepoint stops the job | Tested on 3.0.0, and described in [State Storage and Recovery](state-storage-and-recovery.md) |
| Connectors must be installed in the new package | Tested: the restore failed without them |
| Restore with the same configuration file and job ID | Tested 3.0.0 to 3.1.0 with a `FakeSource` to `LocalFile` job; the repository's upgrade compatibility scenarios in `tools/upgrade_compatibility` cover a similar flow |
| Output check after the restore | Tested with an `Assert` job |
| Roll back | Not tested |
| File-based IMap persistence when rolling back | From Incompatible Changes, not tested |

Not covered by any test here: a multi-node cluster, checkpoint storage on HDFS or S3, Kubernetes and YARN, CDC connectors, and running the old node on Java 8 and the new node on Java 11 (both ran on Java 11).
