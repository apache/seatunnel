# SeaTunnel Benchmarks

This module contains isolated micro and full-pipeline benchmarks for Apache SeaTunnel.

The benchmark module is intentionally excluded from the default Maven reactor. It is only enabled
through the `benchmark` profile, so benchmark-only dependencies such as JMH do not affect
SeaTunnel's normal build, release, or runtime classpath.

The build creates two independent artifacts:

- `target/benchmarks.jar`: shaded JMH runner for JVM micro benchmarks.
- `target/seatunnel-benchmark-plugins.jar`: lightweight Source, Transform, and Sink plugins for
  Zeta full-pipeline benchmarks.

## Run micro benchmarks

Build the benchmark module and its dependencies:

```bash
./mvnw -Pbenchmark -pl seatunnel-benchmarks -am -DskipTests package
```

Quickly verify that the runner and `SeaTunnelRow` benchmark work:

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar \
  'SeaTunnelRowBenchmark.copyPlainRow' \
  -f 1 -wi 1 -i 1 -w 1s -r 1s
```

Run all benchmarks with their configured forks and iterations:

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar \
  'org.apache.seatunnel.benchmark.*'
```

Run only the `SeaTunnelRow` benchmarks:

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar SeaTunnelRowBenchmark
```

Run only the `ProtoStuffSerializer` benchmarks:

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar ProtoStuffSerializerBenchmark
```

Run only the `IncrementalSourceRecordEmitter` benchmark.

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar IncrementalSourceRecordEmitterBenchmark
```

The default uses 20 columns and covers INSERT/UPDATE with exactly-once disabled/enabled (4 cases).
Override the row width with `-p columns=40`.

Run the `MultiTableSink` record handoff benchmark without starting an engine or database:

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar 'MultiTableSinkBenchmark.recordHandoff$' \
  -p replicaNum=1,5,15
```

The score measures bounded record handoff throughput with per-writer sequence checks; final
draining and count verification run outside the timed iteration.

Run the `MultiTableSink` timer flush benchmark.

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar 'MultiTableSinkBenchmark.timerFlush$'
```

Write JSON results:

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar SeaTunnelRowBenchmark \
  -rf json \
  -rff seatunnel-benchmarks/target/benchmark-result.json
```

Run only the `JdbcRowConverter` benchmarks.

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar JdbcRowConverterBenchmark
```

The default uses a mixed 20-column row covering booleans, integers, floating-point numbers, decimals,
strings, binary, temporal and NULL values. It measures both conversion directions (2 cases).
Override the row width with `-p columns=40`.

## Run job process IPC and admission benchmarks

```bash
JAR=seatunnel-benchmarks/target/benchmarks.jar
java -jar "$JAR" 'JobProcessIpcBenchmark.ipc(RoundTrip|NestedCall)$' \
  -t 8 -p messageBytes=1024,65536 -bm sample -tu us -foe true
java -jar "$JAR" 'JobProcessIpcBenchmark.leaseIdle$' \
  -t 1 -p segmentKiB=64,256 -bm sample -tu us -foe true
java -jar "$JAR" 'JobProcessIpcBenchmark.leaseDuringCheckpoint$' \
  -t 1 -p checkpointMiB=16,48 -p segmentKiB=64,256 -p checkpointFormat=BYTES,TASK_ACK \
  -bm sample -tu us -foe true
java -jar "$JAR" 'JobProcessIpcBenchmark.checkpointTransfer$' \
  -t 1 -p checkpointMiB=16,48 -p segmentKiB=64,256 -p checkpointFormat=BYTES,TASK_ACK \
  -bm thrpt -tu s -foe true
java -jar "$JAR" ProcessAdmissionBenchmark -p activeJobs=1,10,50,100 -foe true
java -jar "$JAR" 'JobProcessIpcBenchmark.concurrentTaskAcknowledgements$' -p producers=1,4,8,16 -p totalMiB=8,48 -bm sample -tu ms -foe true
java -jar "$JAR" 'ProcessDeploymentBenchmark.*' -p groupCount=1,8 -foe true
java -jar "$JAR" 'ProcessSlot(Grant|Release)Benchmark.*' -p batchSize=16,64,256 -foe true
java -jar "$JAR" '(PipelineSlotLookup|ProcessOwnership)Benchmark.*' -p groupCount=16,64,256 -prof gc -foe true
java -jar "$JAR" 'WorkerProfileBenchmark.*' -p slotCount=64,256 -p activeJobs=1,8 -foe true
java -jar "$JAR" 'ProcessTaskMetricsBenchmark.*' -p tasksPerGroup=1,2,8 -p workerGroups=1,64,512 -foe true
```

Both benchmarks default to average time in ns/op with one caller and three JMH forks.
Each fork pre-touches a 4 GiB G1 heap. IPC trials also start a peer JVM with a 2 GiB heap limit.
The examples override `-bm` and `-tu` for latency percentiles in µs and throughput in ops/s.
Keep `-t 1` when comparing idle leases with leases queued behind a checkpoint segment.
`BYTES` (default) sends a byte array. `TASK_ACK` sends the same data as 64 KiB blocks in a
`TaskAcknowledgeOperation`. Both use synthetic responses. The JMH parent initiates each upload,
reversing the production process direction. Compare lease p99 alongside checkpoint MiB/s.
Admission measures the decision to accept a new job or reuse an existing allocation, excluding
process startup. See the
[measurement details](../docs/en/engines/zeta/benchmark.md#job-process-ipc-and-admission).

## Run the checkpoint acknowledgement benchmark

Measure one complete set of decoded task acknowledgements in ns per checkpoint. The timed
operation includes progress reads after every report and completion of the last ACK.

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar \
  'CheckpointAcknowledgementBenchmark.aggregateAcknowledgements$' \
  -p parallelism=1,64,1024 -foe true
```

## Run Zeta full-pipeline benchmarks

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar SeaTunnelPipelineBenchmark
```

## Run Zeta storage benchmarks

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar CheckpointStorageBenchmark
java -jar seatunnel-benchmarks/target/benchmarks.jar IMapJobStorageBenchmark
java -jar seatunnel-benchmarks/target/benchmarks.jar IMapDagStorageBenchmark
java -jar seatunnel-benchmarks/target/benchmarks.jar IMapWalStorageBenchmark
```

## Install async-profiler

CPU, wall-clock, and lock profiling require async-profiler's library and bundled `jfrconv`.
Set `ASYNC_PROFILER_HOME` to the complete installation. On macOS with Homebrew:

```bash
brew install async-profiler
export ASYNC_PROFILER_HOME="$(brew --prefix async-profiler)"
```

On Linux x64:

```bash
SEATUNNEL_ASYNC_PROFILER_VERSION=4.5
SEATUNNEL_ASYNC_PROFILER_HOME="${PWD}/seatunnel-benchmarks/target/async-profiler"
SEATUNNEL_ASYNC_PROFILER_ARCHIVE="${SEATUNNEL_ASYNC_PROFILER_HOME}.tar.gz"

curl --fail --location --retry 5 --retry-all-errors \
  --output "${SEATUNNEL_ASYNC_PROFILER_ARCHIVE}" \
  "https://github.com/async-profiler/async-profiler/releases/download/v${SEATUNNEL_ASYNC_PROFILER_VERSION}/async-profiler-${SEATUNNEL_ASYNC_PROFILER_VERSION}-linux-x64.tar.gz"
echo "89546fbb9ee0fc5496c7edd4099b0709489bc78b0d8057ccbb4b801f6b032b62  ${SEATUNNEL_ASYNC_PROFILER_ARCHIVE}" \
  | sha256sum --check --strict
mkdir -p "${SEATUNNEL_ASYNC_PROFILER_HOME}"
tar --extract --gzip \
  --file "${SEATUNNEL_ASYNC_PROFILER_ARCHIVE}" \
  --directory "${SEATUNNEL_ASYNC_PROFILER_HOME}" \
  --strip-components=1
export ASYNC_PROFILER_HOME="${SEATUNNEL_ASYNC_PROFILER_HOME}"
```

## Profile one benchmark

```bash
bash tools/benchmarks/profile_benchmarks.sh profile cpu \
  --benchmark 'IntermediateQueueBenchmark.disruptorRecordHandoff$'

bash tools/benchmarks/profile_benchmarks.sh profile wall \
  --benchmark 'IntermediateQueueBenchmark.disruptorRecordHandoff$'

bash tools/benchmarks/profile_benchmarks.sh profile lock \
  --benchmark 'IntermediateQueueBenchmark.disruptorRecordHandoff$'

bash tools/benchmarks/profile_benchmarks.sh profile gc \
  --benchmark 'IntermediateQueueBenchmark.disruptorRecordHandoff$'

bash tools/benchmarks/profile_benchmarks.sh capture jfr \
  --benchmark 'IntermediateQueueBenchmark.disruptorRecordHandoff$'
```

GC and JFR use JMH's built-in profilers and do not require async-profiler. Override JMH warmup and
measurement settings after `--`:

```bash
bash tools/benchmarks/profile_benchmarks.sh profile gc \
  --benchmark 'IntermediateQueueBenchmark.disruptorRecordHandoff$' \
  -- -wi 1 -i 1 -w 1s -r 1s
```

The profiling script accepts exactly one benchmark method and always uses one fork.

See the [Zeta benchmark guide](../docs/en/engines/zeta/benchmark.md) for workflow reports, IntelliJ
IDEA setup, benchmark parameters, metrics, result interpretation, and contribution guidance.
