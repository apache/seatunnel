# Job Env Config

This document describes env configuration information. The common parameters can be used in all engines. In order to better distinguish between engine parameters, the additional parameters of other engine need to carry a prefix.
In flink engine, we use `flink.` as the prefix. In the spark engine, we do not use any prefixes to modify parameters, because the official spark parameters themselves start with `spark.`

## Common Parameter

The following configuration parameters are common to all engines.

### job.name

This parameter configures the task name.

### jars

Third-party packages can be loaded via `jars`, like `jars="file://local/jar1.jar;file://local/jar2.jar"`.

### job.mode

You can configure whether the task is in batch or stream mode through `job.mode`, like `job.mode = "BATCH"` or `job.mode = "STREAMING"`

### checkpoint.interval

Gets the interval (milliseconds) in which checkpoints are periodically scheduled.

In `STREAMING` mode, checkpoints is required, if you do not set it, it will be obtained from the application configuration file `seatunnel.yaml`. In `BATCH` mode, you can disable checkpoints by not setting this parameter. In Zeta `STREAMING` mode, if it is not set in `seatunnel.yaml` either, the engine falls back to 300000 milliseconds (5 minutes); note that the default `seatunnel.yaml` shipped with SeaTunnel already sets it to 10000 milliseconds, so most installations see 10-second checkpoints.

### checkpoint.timeout

The timeout (in milliseconds) for a checkpoint. If the checkpoint is not completed before the timeout, the job will fail. In Zeta, the default value is 30000 milliseconds.

### min-pause

The minimum pause (in milliseconds) between two consecutive checkpoints. When the previous checkpoint completes, the next one is not triggered before this pause has elapsed, even if `checkpoint.interval` is shorter. Set to `-1` (default) to disable the minimum pause. Only works in the Zeta engine. This is the job-level counterpart of `min-pause` under `seatunnel.engine.checkpoint` in `seatunnel.yaml`.

### checkpoint.retain-after-job-cancelled

Whether to retain completed checkpoint data after this job is cancelled, so the job can be restored from it later. If configured, this job-level option overrides the cluster default `retain-after-job-cancelled` (in `seatunnel.yaml` under `seatunnel.engine.checkpoint`). Only works in the Zeta engine. See [State Storage and Recovery](../../engines/zeta/state-storage-and-recovery.md) for the cluster-level default and restore behavior.

### metalake_enabled

Turn on metadata lake, default `false`. When enabled, the engine fetches data source credentials stored in the metadata lake and replaces `${}` placeholders in the job config at runtime. See [METALAKE](./metalake.md).

### metalake_type

The metadata lake type, for example `gravitino` (default). Only takes effect when `metalake_enabled` is `true`.

### metalake_url

The HTTP path of the metadata lake, for example `http://localhost:8090/api/metalakes/laowang_test/catalogs/`. Required when `metalake_enabled` is `true`.

### parallelism

This parameter configures the parallelism of source and sink.

### read_limit.rows_per_second

The per-parallelism sustained row rate for reading data from the source. When set in `env`, each source reader throttles how fast it collects rows with a permit-based rate limiter set to this rate, so this is a sustained reader rate rather than a strict per-second ceiling: short bursts can exceed it. Not set (default) means no row-rate limit.

### read_limit.bytes_per_second

The per-parallelism sustained byte rate for reading data from the source. When set in `env`, each source reader charges the estimated size of every collected row to a permit-based rate limiter set to this rate. The counted bytes are the estimated row size at the collector, not raw input bytes, and a row whose estimated size is zero consumes no byte budget. Not set (default) means no bytes-rate limit.

### shade.identifier

Specify the method of encryption, if you didn't have the requirement for encrypting or decrypting config files, this option can be ignored.

For more details, you can refer to the documentation [Config Encryption Decryption](./config-encryption-decryption.md)

## Zeta Engine Parameter

### job.retry.times

Used by the default `fixed-delay` strategy to control the number of retries when a job fails. The default value is 3, and it only works in the Zeta engine.

This counter accumulates for the life of the pipeline; an intermediate successful recovery does not reset it. For example, with `job.retry.times = 5`: if the pipeline fails, retries, and recovers on attempt #3, then later fails again, only 2 retries remain (attempts #4 and #5) before the job is marked permanently failed — the budget does not refresh back to 5. The one exception is an active-master failover in a Zeta cluster, which rebuilds the pipeline execution plan (and its retry counter) from scratch. Use the `failure-rate` strategy if the retry budget should be refreshed after a period of stability.

### job.retry.interval.seconds

Used by the default `fixed-delay` strategy to control the retry interval when a job fails. The default value is 3 seconds, and it only works in the Zeta engine.

### job.retry.strategy

The pipeline restart strategy used when a job fails. The default value is `fixed-delay`, and it only works in the Zeta engine.

- `fixed-delay`: retries at most `job.retry.times` times for the whole lifetime of the pipeline, waiting `job.retry.interval.seconds` before each attempt.
- `failure-rate`: retries while the number of failures within `job.retry.failure-rate.interval.seconds` is below `job.retry.failure-rate.max-failures-per-interval`. A pipeline that stays healthy for a full window gets a fresh budget, so long-running jobs with occasional recoveries are not failed permanently by old failures. As with `fixed-delay`, an active-master failover rebuilds the pipeline execution plan, so the newly elected master starts with an empty failure-rate window.
- `none`: disables pipeline restarts.

For example, fail a job only when it fails 5 times within 10 minutes (waiting 5 seconds before each attempt):

```hocon
env {
  job.retry.strategy = "failure-rate"
  job.retry.failure-rate.max-failures-per-interval = 5
  job.retry.failure-rate.interval.seconds = 600
  job.retry.failure-rate.delay.seconds = 5
}
```

### job.retry.failure-rate.max-failures-per-interval

The maximum number of pipeline failures allowed within `job.retry.failure-rate.interval.seconds` before the job is marked as failed. The default value is 3, and it is only used by the `failure-rate` strategy.

### job.retry.failure-rate.interval.seconds

The sliding window length (in seconds) used by the `failure-rate` strategy. Failures older than this window no longer count against the retry budget. The default value is 600 seconds, and it is only used by the `failure-rate` strategy.

### job.retry.failure-rate.delay.seconds

The delay (in seconds) before each restart attempt of the `failure-rate` strategy. The default value is 3 seconds, and it is only used by the `failure-rate` strategy.

### savemode.execute.location

This parameter is used to specify the location of the savemode when the job is executed in the Zeta engine.
The default value is `CLUSTER`, which means that the savemode is executed on the cluster. If you want to execute the savemode on the client,
you can set it to `CLIENT`. Please use `CLUSTER` mode as much as possible, because when there are no problems with `CLUSTER` mode, we will remove `CLIENT` mode.

### sink.flush.interval

Interval (ms) at which the engine injects a `FlushSignal` into the pipeline to drive a flush at the Sink. `0` or unset (default) means disabled. Only works in the Zeta engine.

Values below 100ms are not recommended — excessive signals consume pipeline queue capacity, crowding out normal data records, and trigger empty flushes when no data has been buffered yet, increasing Sink I/O overhead.

### tag_filter

A map of worker tags that restricts which Zeta workers the job's tasks can be scheduled on, for example `tag_filter = { region = "us-west", env = "prod" }`. A worker matches only when, for every configured key, its registered tag attribute exists and has exactly the same value. When no worker matches, resource application fails with `NoEnoughResourceException`. Unset (default) means every registered worker is eligible. Only works in the Zeta engine. See [Resource Isolation](../../engines/zeta/resource-isolation.md) for how to tag workers and combine this option with the cluster tag strategy.

## Flink Engine Parameter

Here are some SeaTunnel parameter names corresponding to the names in Flink, not all of them. Please refer to the official [Flink Documentation](https://flink.apache.org/).

|    Flink Configuration Name     |     SeaTunnel Configuration Name      |
|---------------------------------|---------------------------------------|
| pipeline.max-parallelism        | flink.pipeline.max-parallelism        |
| execution.checkpointing.mode    | flink.execution.checkpointing.mode    |
| execution.checkpointing.timeout | flink.execution.checkpointing.timeout |
| ...                             | ...                                   |

## Spark Engine Parameter

Because Spark configuration items have not been modified, they are not listed here, please refer to the official [Spark Documentation](https://spark.apache.org/).
