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

1. **Read the incompatible changes** for every version between your current version and the target, in [Incompatible Changes](../../introduction/concepts/incompatible-changes.md). For 3.0.0 to 3.1.0, pay particular attention to the entries on runtime requirements, runtime metric counters after a restore, the `-i` variable syntax, the native CLI help exit code, REST API pagination validation, and the Helm chart REST API default. These entries are listed under the `dev` section of that page: there is no separate 3.1.0 section, and the section also collects changes added after 3.1.0.

2. **Check the Java version on every node.** 3.0.0 is built for Java 8, and 3.1.0 requires Java 11 or newer. On Java 8, the 3.1.0 start scripts stop with `Error: SeaTunnel requires Java 11 or newer, but Java 8 was detected.` Review any custom `jvm_options` files for flags that Java 11 removed, because the JVM refuses to start on an unknown flag.

3. **Record the running jobs**: their job IDs and the configuration files used to submit them. Restoring a job needs the same job ID and its configuration file. See [User Command](user-command.md) for listing jobs.

4. **Back up** the `config` directory, the connector jars you installed, and the checkpoint storage directory. See [Checkpoint Storage](checkpoint-storage.md) and [State Storage and Recovery](state-storage-and-recovery.md) for where each kind of state is stored. If you persist the IMap with a file-based MapStore (configured in `hazelcast.yaml`), back up that directory as well.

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

   :::caution Task cancellation during a rolling upgrade
   A delayed cancellation can stop a restored task group that reuses the same `TaskGroupLocation` if either the master or the worker runs an older version. An older worker returns Boolean `true` for a running task group, so even an upgraded master sends a cancellation by location alone. An older master also cancels by location alone.

   Upgrade all masters and workers to a version that supports cancellation by `executionId` before restoring jobs. When both peers support it, the master reuses the original execution ID on every retry and the worker ignores requests for earlier executions.
   :::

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
The steps in this section are unverified. They follow from how savepoints and installations work. Try them in a test environment before you rely on them.
:::

Keep the old installation directory and the backup of the checkpoint storage until you are sure the upgrade succeeded.

1. Stop the new cluster nodes.
2. Restore the backed-up checkpoint storage directory, so that the savepoints are in the state they had before the upgrade.
3. Start the old installation with its original configuration and connectors, on its original Java version.
4. Restore the jobs with `-r <jobId>` and the original configuration files.
5. If you configured file-based IMap persistence, restore its backed-up directory too. The [Incompatible Changes](../../introduction/concepts/incompatible-changes.md) entry on file-based IMap storage notes that persisted WAL data written by a newer version may not be readable by older releases. The job status classes that entry is about already live in the same package in 3.0.0, so it is not expected to affect this version pair, but this is unverified. The entry is included in the 3.1.0 release docs, under the `dev` section.

Data that a restored job already wrote to the target stays there. Plan for duplicates or reconcile the target if jobs ran on the new version.

## Evidence and Limitations

The tests behind this guide used the following environment:

- **Packages:** `apache-seatunnel-3.0.0-bin.tar.gz` (SHA-512 `2825b9ef0708dcbb3c2cab238b8ed39b41fce0eb4d01582c026c57cec8cef9b047875c38ea5a03b6483737213cd49f8c6130f59c2ad6b689669ccb10cd5356e6`) and `apache-seatunnel-3.1.0-bin.tar.gz` (SHA-512 `ca855b7934c375146cdaec9ff0f86e030350210b1391c4fbebea10d472008046b4ca7d05bc4decd5fd2e5f8e57bcde22de79f26ad21bf2d00efbc018c5b613d8`), from the Apache download site.
- **Connectors:** `connector-fake`, `connector-file-local` and `connector-assert`, version 3.0.0 on the old node and version 3.1.0 on the new node. The 3.1.0 package ships `connector-fake`, `connector-console` and `connector-cdc-base`, but not `connector-file-local` or `connector-assert`. The test harness installed any missing connectors of the scenario from Maven Central into the 3.0.0 package, and the two missing ones were copied by hand into the 3.1.0 package.
- **Java:** Temurin 11.0.33.1 on both nodes. The Java 8 check used OpenJDK 1.8.0_514.
- **System:** Ubuntu 24.04, x86_64.
- **Scenario:** `generic-fake-localfile` from `tools/upgrade_compatibility/scenarios`: a streaming `FakeSource` to transactional `LocalFile` job, parallelism 1, checkpoint interval 3000 ms, local file checkpoint storage, one node running master and worker. The output was checked with a batch `Assert` job.
- **Command:** `OLD_SEATUNNEL_VERSION=3.0.0 CURRENT_DIST_ARCHIVE=<3.1.0 package with the two connectors added> bash tools/upgrade_compatibility/run_upgrade_compatibility.sh`

Verification status of each step:

| Step | Evidence |
|---|---|
| The new version requires Java 11 and fails clearly on Java 8 | Tested: started the 3.1.0 cluster script on Java 1.8.0_514 |
| A savepoint stops the job | Tested on 3.0.0, and described in [State Storage and Recovery](state-storage-and-recovery.md) |
| Connectors must be installed in the new package | Tested: the restore failed without them |
| Restore with the same configuration file and job ID | Tested 3.0.0 to 3.1.0 with a `FakeSource` to `LocalFile` job; the repository's upgrade compatibility scenarios in `tools/upgrade_compatibility` cover a similar flow |
| Output check after the restore | Tested with an `Assert` job |
| Roll back | Unverified |
| File-based IMap persistence when rolling back | From Incompatible Changes and the 3.0.0 source layout; unverified |

Not covered by any test here: a multi-node cluster, checkpoint storage on HDFS or S3, Kubernetes and YARN, CDC connectors, and running the old node on Java 8 and the new node on Java 11 (both ran on Java 11).
