---
sidebar_position: 13
---

# Client Command Line Tool

The SeaTunnel Engine provides a command line tool for managing the jobs of the SeaTunnel Engine. You can use the command line tool to submit, stop, savepoint, restore jobs, view job status and monitoring metrics, etc. (There is no dedicated command for deleting jobs; finished job records are removed automatically after `history-job-expire-minutes` elapses.)

You can obtain the help information of the command line tool through the following command:

```shell
sh bin/seatunnel.sh -h
```

The output is as follows:

```

Usage: seatunnel.sh [options]
  Options:
    --async                                     Run the job asynchronously. When the job is submitted, the client will exit (default: false).
    -can, --cancel, --cancel-job                Cancel the job(s) by JobId.
    -f, --force-cancel, --force-cancel-job      Force Cancel job(s) by JobId.
    --check                                     Whether to check the config (default: false).
    --checkpoint-history                        Get checkpoint history by JobId.
    --checkpoint-history-limit                  Limit checkpoint history size (default: 20).
    --checkpoint-history-pipeline               Filter checkpoint history by pipeline id.
    --checkpoint-history-status                 Filter checkpoint history by status: COMPLETED,FAILED,CANCELED.
    --checkpoint-overview                       Get checkpoint overview by JobId.
    -cj, --close, --close-job                   Close the client and the task will also be closed (default: true).
    -cn, --cluster                              The name of the cluster.
    -c, --config                                Config file.
    --decrypt                                   Decrypt the config file. When both --decrypt and --encrypt are specified, only --encrypt will take effect (default: false).
    -d, --dry-run                               Validate or preview without running sinks. Supported modes: [static, connect, sample].
    -m, --master, -e, --deploy-mode             SeaTunnel job submit master, support [local, cluster] (default: cluster).
    --encrypt                                   Encrypt the config file. When both --decrypt and --encrypt are specified, only --encrypt will take effect (default: false).
    --format                                    Validation output format. Supported values: [text, json] (default: text).
    --get_running_job_metrics                   Get metrics for running jobs (default: false).
    -h, --help                                  Show the usage message.
    -j, --job-id                                Get the job status by JobId.
    -l, --list                                  List the job status (default: false).
    --metrics                                   Get the job metrics by JobId.
    -n, --name                                  The SeaTunnel job name (default: SeaTunnel).
    -r, --restore, --restore-job                Restore from the latest savepoint by jobId.
    --restore-with-checkpoint                   Restore from the latest completed checkpoint by jobId.
    -s, --savepoint, --savepoint-job            Savepoint the job by jobId.
    --sample-limit                              Maximum rows forwarded from each source by sample dry-run mode (default: 10, max: 10000).
    --sample-print-data                         Print sampled row values to persistent logs (default: false).
    --set-job-id                                Set custom job id for job.
    -i, --variable                              Variable substitution, such as -i city=beijing, or -i date=20190318. We use ',' as a separator. When inside "", ',' are treated as normal characters instead of delimiters. (default: []).

```

## Submitting Jobs

```shell
sh bin/seatunnel.sh --config $SEATUNNEL_HOME/config/v2.batch.config.template
```

The `--config` file can be HOCON (`.conf`), JSON (`.json`) or SQL (`.sql`); the file extension
selects the parser. See
[Supported Formats And Custom Adapters](../../introduction/concepts/config.md#supported-formats-and-custom-adapters).

Without `--async`, the client waits for the final job result. If a job keeps failing during
task startup or automatic recovery, for example because a Paimon source lacks `SELECT` permission, the job
returns `FAILED` after exhausting the configured retries and the client exits with a nonzero
status.

The **--async** parameter allows the job to run in the background. When the job is submitted, the client will exit.

```shell
sh bin/seatunnel.sh --config $SEATUNNEL_HOME/config/v2.batch.config.template --async
```

The **-n** or **--name** parameter can specify the name of the job.

```shell
sh bin/seatunnel.sh --config $SEATUNNEL_HOME/config/v2.batch.config.template --async -n myjob
```

### Submitting to a running Zeta cluster over HTTP

Set `SEATUNNEL_REST_URL` in the calling environment to enable lightweight submission from
`bin/seatunnel.sh`. The endpoint may include the Zeta HTTP context path. Install Python 3.6 or
later on the submission host and install the job's plugins on the cluster.

```bash
export SEATUNNEL_REST_URL=https://zeta.example.net:8080
bash bin/seatunnel.sh -c job.conf
bash bin/seatunnel.sh -c job.conf --async
```

For standalone HOCON configurations, the HTTP client prints the job ID to standard output
after Zeta confirms submission. Synchronous submission waits for the terminal result without
a job deadline. Failed jobs return a nonzero exit code. Interrupting a synchronous submission
after confirmation requests cancellation. With `--async`, the client exits after printing
the ID. If a submission response is lost, check the cluster before submitting again. Set
`--set-job-id` when the caller needs to know the ID before submission.

Before synchronous REST submission, the launcher checks whether the server supports
`GET /job-info/{id}?statusOnly=true`. It uses the Java launcher when the server lacks this
capability. After REST submission, it backs off to one status request every five seconds.
If status remains unavailable for five minutes, the launcher exits with a nonzero code and
reports the confirmed job ID. Check that job on the cluster before retrying.

For Basic authentication over HTTPS, set `SEATUNNEL_REST_USERNAME` and
`SEATUNNEL_REST_PASSWORD` in the calling environment. The client uses normal HTTPS certificate
verification.

With no endpoint or Python executable, the launcher uses the existing Java path. That path
also handles local execution (`-m local` and its aliases), commands such as `--dry-run`,
`--list` and restore, and configurations that use client-side variable substitution or
includes. Select the HTTP endpoint for the same cluster you use with the Java client. Configure
paths read by remote connectors on the nodes where the connectors run.

## Validating Configuration (Dry Run)

```shell
sh bin/seatunnel.sh --config $SEATUNNEL_HOME/config/v2.batch.config.template --dry-run static
```

The `--dry-run static` (or `--check`) option validates the configuration file **without submitting a job** (for example HOCON/JSON/SQL syntax, plugin loadability, DAG topology, missing required options, and unknown connector keys). It does not run the full data pipeline. Plugin loading may read local JARs, so this is offline validation of the configuration file, not a strict zero-I/O sandbox.

For machine-readable validation, add `--format json` to `--check`, `--dry-run static`, or `--dry-run connect`. The validation result is written as one JSON document to standard output on both success and validation failure; a failed validation exits with status 1. The supplied Bash launcher and client logging configuration send diagnostics to standard error in this mode. Other launchers must set `-Dseatunnel.console.target=SYSTEM_ERR` before starting the JVM; custom logging configurations must also keep diagnostics off standard output.

The JSON stdout contract is covered by the Bash launcher integration test; native Windows launchers are not covered by that test. In both text and JSON modes, validation failures use sanitized messages and omit the original exception cause to avoid exposing credentials through stack traces. A missing exception message is reported as `Validation failed`.

The JSON contract contains `schemaVersion`, `valid`, `phase` (`static` or `connectivity`), and `errors`. Each entry in `errors` has `location`, `plugin`, `optionPath`, `ruleCategory`, and a sanitized `message`; unavailable fields are `null`.

```shell
sh bin/seatunnel.sh --config $SEATUNNEL_HOME/config/v2.batch.config.template --check --format json
```

```shell
sh bin/seatunnel.sh --config $SEATUNNEL_HOME/config/v2.batch.config.template --dry-run connect
```

The `--dry-run connect` option runs the static checks first, then uses connector dry-run hooks to infer source schemas, validate sink schema compatibility, and check connector connectivity. It may connect to external systems to validate credentials, permissions, and source or sink existence, but the framework does not create source/sink runtime instances, submit a job, read source records, create sink writers, execute save-mode logic, or write target data. Please note that dry-run validation is provided exclusively via the CLI.

**Connectivity validation is connector opt-in.** Only connectors that implement the `SupportSourceDryRunValidation` / `SupportSinkDryRunValidation` interfaces are actually validated against their external systems. Currently supported connectors:

| Connector | Source | Sink |
|-----------|--------|------|
| Jdbc      | Yes (connectivity + schema inference) | Yes (connectivity + table existence + field compatibility) |
| Kafka     | Yes ([topic metadata + runtime output schema](../../connectors/source/Kafka.md#connectivity-dry-run), not consumer/group permissions) | Yes ([metadata + local serializer checks](../../connectors/sink/Kafka.md#connectivity-dry-run); dynamic topics have limited checks, Produce/transaction permissions are not checked) |
| FakeSource | Yes (schema inference only, no external system) | - |
| Cassandra | Yes ([prepared SELECT metadata](../../connectors/source/Cassandra.md#connectivity-dry-run); no application-row reads) | No |
| Clickhouse | No | Yes ([initial-host connectivity + target metadata](../../connectors/sink/Clickhouse.md#connectivity-dry-run); no write permission or field compatibility check) |
| MongoDB | Yes ([collection visibility + configured schema](../../connectors/source/MongoDB.md#connectivity-dry-run), MongoDB 4.0+, not document-read permissions) | Yes ([connectivity + configured authentication](../../connectors/sink/MongoDB.md#connectivity-dry-run); no collection, schema, write permission or transaction checks) |
| Neo4j | Yes ([driver connectivity + configured schema; not database/query validation](../../connectors/source/Neo4j.md#connectivity-dry-run)) | No |
| RabbitMQ | Yes ([existing-queue metadata + configured schema; not consumer permissions](../../connectors/source/Rabbitmq.md#connectivity-dry-run)) | No |
| S3File | Yes (metadata connectivity + inline schema, single-table text/csv/json/xml; see [supported scope](../../connectors/source/S3File.md#connectivity-dry-run)) | - |
| Redis | Yes ([connectivity + authentication](../../connectors/source/Redis.md#connectivity-dry-run) + configured schema; no key access) | Yes ([connectivity + authentication](../../connectors/sink/Redis.md#connectivity-dry-run); no field compatibility or write permission check) |

Every plugin in the job is reported in a validation summary with one of two statuses:

- `VALIDATED` – the connector performed real connectivity and/or schema validation.
- `SKIPPED` – the connector does not support connect dry-run validation. **A successful `--dry-run connect` result does NOT verify credentials or reachability for `SKIPPED` plugins.** For sources without dry-run support, the schema fields declared in the config (`schema` / `tableConfigs` / `table_list` with `fields` or `columns`) are still used for downstream schema checks; if the config does not declare schema fields either, downstream transform/sink schema checks for that pipeline are also reported as `SKIPPED` instead of being validated against a placeholder schema.

### Previewing Sample Rows

```shell
sh bin/seatunnel.sh --master local --config $SEATUNNEL_HOME/config/v2.batch.config.template --dry-run sample --sample-limit 10 --sample-print-data
```

The `--dry-run sample` mode has the following behavior:

- Runs the configured sources and transforms locally and prints their table paths and physical row schemas. Connector options and credentials are not included in schema output.
- Prints bounded source and transform row values only when `--sample-print-data` is set. Row values are hidden by default because persistent engine logs may expose sensitive data.
- Uses parallelism `1` for every action, including sources configured with higher parallelism, so the row limit is source-wide and the preview output is deterministic.
- Forwards at most `10` rows from each source into the sample pipeline by default, with a maximum `--sample-limit` of `10000`. A source reader may finish its active poll or batch before it stops.
- Replaces configured sinks with an internal no-op sink, skips sink plugin creation and save-mode actions, and disables checkpoints.
- May read from external sources, but does not write to configured target systems.
- Supports local execution only. Cluster mode, asynchronous submission, restore, savepoint, validation, and job-control operations are rejected. Sample options are also rejected when sample mode is not selected.

## Viewing The Job List

```shell
sh bin/seatunnel.sh -l
```

This command will output the list of all jobs in the current cluster (including completed historical jobs and running jobs).

## Viewing The Job Status

```shell
sh bin/seatunnel.sh -j <jobId>
```

This command will output the status information of the specified job.

## Getting The Monitoring Information Of Running Jobs

```shell
sh bin/seatunnel.sh --get_running_job_metrics
```

This command will output the monitoring information of running jobs.

## Getting the Monitoring Information of a Specified Job

The --metrics parameter can get the monitoring information of a specified job.

```shell
sh bin/seatunnel.sh --metrics <jobId>
```

## Pausing Jobs

```shell
sh bin/seatunnel.sh -s <jobId>
```

This command will pause the specified job. Note that only jobs with checkpoints enabled support pausing jobs (real-time synchronization jobs have checkpoints enabled by default, and batch jobs do not have checkpoints enabled by default and need to configure checkpoint.interval in `env` to enable checkpoints).

Pausing a job is in the smallest unit of split. That is, after pausing a job, it will wait for the currently running split to finish running and then pause. After the task is resumed, it will continue to run from the paused split.

## Resuming Jobs

```shell
sh bin/seatunnel.sh -r <jobId> -c $SEATUNNEL_HOME/config/v2.batch.config.template
```

This command will resume the specified job. Note that only jobs with checkpoints enabled support resuming jobs (real-time synchronization jobs have checkpoints enabled by default, and batch jobs do not have checkpoints enabled by default and need to configure checkpoint.interval in `env` to enable checkpoints).

Resuming a job requires the jobId and the configuration file of the job.

Both failed jobs and jobs paused by seatunnel.sh -s &lt;jobId&gt; can be resumed by this command.

## Canceling Jobs

```shell
sh bin/seatunnel.sh -can <jobId1> [<jobId2> <jobId3> ...]
```

This command will cancel the specified job. After canceling the job, the job will be stopped and its status will become `CANCELED`.

Supports batch cancellation of jobs, and can cancel multiple jobs at one time.

All breakpoint information of the canceled job will be deleted and cannot be resumed by seatunnel.sh -r &lt;jobId&gt;.

## Force Canceling Jobs

```shell
sh bin/seatunnel.sh -f <jobId1> [<jobId2> <jobId3> ...]
```

This command forcefully cancels the specified job(s).
After cancellation, the job will be stopped and its status will be set to `CANCELED`.

This command supports batch operations and allows multiple jobs to be force-canceled at once.

All breakpoint information of the canceled job will be deleted and cannot be resumed by seatunnel.sh -r &lt;jobId&gt;.

**Notes:**
- If the job status is `DOING_SAVEPOINT` and the savepoint does not complete successfully, a forced stop (When the `force` option is enabled) will set the job status to `CANCELED`.
- A forced stop may leave checkpoint data incomplete or in an inconsistent state. It should be used only for exceptional or abnormal situations.

## Configure The JVM Options

We can configure the JVM options for the SeaTunnel Engine client in the following ways:

1. Add the JVM options to `$SEATUNNEL_HOME/config/jvm_client_options`.

   Modify the JVM parameters in the `$SEATUNNEL_HOME/config/jvm_client_options` file. Please note that the JVM parameters in this file will be applied to all jobs submitted using `seatunnel.sh`, including Local Mode and Cluster Mode.

2. Add JVM options when submitting jobs. For example, `sh bin/seatunnel.sh --config $SEATUNNEL_HOME/config/v2.batch.config.template -DJvmOption="-Xms2G -Xmx2G"`

# Server Command Line Tool

SeaTunnel Engine provides server management commands for starting, stopping, and managing SeaTunnel Engine cluster nodes.

```shell
sh bin/seatunnel-cluster.sh -h
```

Server commands support the following parameters:

```shell
Usage: seatunnel-cluster.sh [options]
  Options:
    -cn, --cluster      The name of cluster.
    -d, --daemon        The cluster daemon mode.
    -r, --role          The cluster node role, support [master, worker, master_and_worker] (default: master_and_worker).
    -m, --member        Show cluster members information.
    -h, --help          Show the usage message.
```

## Start cluster

You can get help information for server commands with the following command:

```shell
# Start in foreground
sh bin/seatunnel-cluster.sh

# Start in daemon mode
sh bin/seatunnel-cluster.sh -d
```

## Show cluster members information

You can view cluster members information using the following command:

```shell
sh bin/seatunnel-cluster.sh -m -cn my_cluster
```

This command will output detailed information about all members in the cluster, including:
- **Member ID**: Unique identifier for each cluster member
- **Address**: IP address and port of the member
- **Role**: Member role (ACTIVE MASTER, MASTER, or WORKER)
- **Version**: Hazelcast version running on the member

**Example output:**
```
Member ID                            Address              Role                 Version
a1b2c3d4-e5f6-7890-abcd-ef1234567890 192.168.1.100:5801  ACTIVE MASTER        5.1.7
b2c3d4e5-f6a7-8901-bcde-f23456789012 192.168.1.101:5801  MASTER               5.1.7
c3d4e5f6-a7b8-9012-cdef-345678901234 192.168.1.102:5801  WORKER               5.1.7
```

**Note**: You must specify the cluster name with the `-cn` parameter. The cluster must be running for this command to work.

## Stop cluster

SeaTunnel provides a dedicated stop script to shut down cluster nodes:

```shell
sh bin/stop-seatunnel-cluster.sh -h
```

The stop command supports the following parameters:

```shell
Usage: stop-seatunnel-cluster.sh [options]
  Options:
    -cn, --cluster      The name of the cluster to shut down (default: seatunnel_default_cluster)
    -h, --help          Show the usage message
```

### Stop default cluster

```shell
# Stop the default cluster (seatunnel_default_cluster)
sh bin/stop-seatunnel-cluster.sh
```

### Stop specified cluster

```shell
# Stop a cluster with specified name
sh bin/stop-seatunnel-cluster.sh -cn my_cluster
```
