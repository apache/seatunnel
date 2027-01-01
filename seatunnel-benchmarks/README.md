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

### IPC over process pipes

The [core suite](../tools/benchmarks/suites/benchmarks_core.txt) includes all four IPC methods
with their default parameter combinations. Each JMH thread starts one peer JVM per trial.
The peer checksums each payload and sends back the frame ID and CRC32. A sample ends only
after the sender verifies the receipt.

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar 'IpcBenchmark\.' \
  -t 1 -f 1 -wi 1 -i 2 -w 500ms -r 500ms -foe true
```

- `roundTrip` sends 1 KiB, 64 KiB and 1 MiB payloads by default.
- `forward` replaces a 128-byte prefix on a 1 MiB or 16 MiB body. Each sample includes building
  the outgoing message and verifying the peer's checksum. `SINGLE` uses one array, `PAGES` uses
  wire-sized pages, and `MIXED` alternates 4 KiB and 12 KiB arrays with a final short tail.
- `priorityIdle` measures a small probe on an otherwise idle connection.
- `priorityDuringTransfer` pauses a 1 MiB or 16 MiB transfer before its first full segment.
  The timed call enqueues the probe, releases the writer and waits for the probe receipt.
  The probe must arrive first. Teardown verifies the full transfer before the next sample.

Run with `-prof gc` to compare sender allocations for `transferOwnership=false,true`. Both paths
prepare identical input bytes once per trial. The default writer copies them into channel buffers.
The transfer path writes directly from immutable arrays. For `forward`, it creates a fresh slice
and composite on each invocation. The pipe and receiving JVM still transfer and store bytes.
The sender JVM's allocation measurement excludes the peer process.

```bash
java -jar seatunnel-benchmarks/target/benchmarks.jar 'IpcBenchmark.forward$' \
  -p bodyMiB=1,16 -p layout=SINGLE,PAGES,MIXED -p transferOwnership=false,true -prof gc
```

Use `-p segmentKiB=16,64` to compare insertion intervals. Keep the segment smaller than the
competing transfer. The short run above checks the setup. Use longer runs and multiple forks
for performance comparisons.

#### Forwarding a buffered message

The built-in decoder exposes an immutable `IpcPayload` that can outlive the read callback.
After validating the old prefix length, a handler can replace it and reuse the body.

```java
IpcPayload input = frame.bufferedPayload().orElseThrow();
IpcPayload body = input.slice(oldPrefixLength, input.length() - oldPrefixLength);
IpcPayload output = IpcPayload.compose(IpcPayload.takeOwnership(newPrefix), body);
channel.write(new OutboundFrame(id, type, output));
```

`takeOwnership` accepts a single array or a nonempty list of differently sized arrays. Stop
modifying or recycling all transferred arrays, even if enqueue fails. Use a regular payload
writer for pooled scratch space. Composition shares the underlying bytes. A slice keeps only
overlapping arrays and copies an edge if it would use less than half of that array. This limits
retained array storage to twice the logical slice length. Each send still reserves the full
logical length. Account for retained payloads separately in any asynchronous handler queue.

Local array boundaries are independent of wire segmentation. Encode any required field lengths
in the application protocol. A receiver cannot infer them from `segmentCount()`.

### Connector and pipeline benchmarks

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
