# Experimental Source Progress Contract

A source can describe its runtime progress through two experimental snapshot types in
`org.apache.seatunnel.api.source`. A reader reports what it has read, an enumerator reports what it
has planned and assigned, and neither infers the other's state. Batch and CDC sources use the same
two shapes and differ only in the values they put in them.

The contract is for observation. It does not change checkpoint or restore behavior, and it is not a
stable connector API yet.

These types carry structured state such as a phase and a position. Numeric counters and meters keep
going through `MetricsContext`.

## Public surface

| Type | Kind | Responsibility |
| --- | --- | --- |
| `SourceReader#getReaderMetrics()` | default method, returns `null` | Reader-owned facts |
| `SourceSplitEnumerator#getEnumeratorMetrics()` | default method, returns `null` | Enumerator-owned facts |
| `SourceReaderMetrics` | immutable class | Phase, active split, position, timestamps, details |
| `SourceEnumeratorMetrics` | immutable class | Phase, split counts, details |
| `MetricValue<T>` and `MetricAccuracy` | immutable class and enum | A value and how much it can be trusted |
| `SourcePosition` | immutable class | Connector-native coordinates under a named family |

There is no capability marker and no provider interface. A reader or enumerator that does not
override its method returns `null` and is not observed.

## Rules for implementations

Both methods are called from an engine thread, at any time, concurrently with every other method
of the component.

- **Non-blocking.** Return a snapshot the component already maintains, typically from a `volatile`
  field. Never do source, network, checkpoint or other blocking I/O, never take a lock that record
  processing or split assignment holds, and never walk a live collection.
- **Cheap on the read path.** The read path updates local state and replaces the snapshot. A
  reader may do that at a bounded rate instead of once per record. It must then also replace the
  snapshot when it changes split or phase, goes idle or completes, so that the last emitted record
  does not stay unreported.
- **Immutable.** A snapshot and everything in it never changes after construction. Maps are copied.
- **Truthful.** A value is `EXACT` only when the component's own state proves it. A missing value
  is reported as missing, never as zero or a guess.
- **No secrets.** Split ids, coordinates and details never contain credentials, connection URLs,
  signed query strings or other authentication material. Engines ship snapshots between cluster
  members and store them.
- **No exceptions.** The methods do not throw. `null` means no report yet.
- **Never fail the job.** The constructors validate their input and can throw. That failure must
  not reach record processing or split assignment: the component keeps its previous snapshot.
- **One writer.** Replace the snapshot from one thread at a time, while holding the lock that
  guards the state it is built from.

## Value accuracy

Every count and the position are a `MetricValue<T>`:

| Accuracy | Payload | Meaning |
| --- | --- | --- |
| `EXACT` | non-null | Current runtime state proves the value. |
| `BEST_EFFORT` | non-null | Useful for diagnosis; precision is not guaranteed. |
| `UNSUPPORTED` | none | This source cannot provide the value. |
| `UNAVAILABLE` | none | Supported, but not available for this observation. |

## Reader metrics

| Field | Meaning |
| --- | --- |
| `phase` | `UNKNOWN`, `READING`, `COMPLETED`, or a source-specific refinement of `READING`. |
| `position` | Position of the last record the reader emitted. |
| `activeSplitId` | The split that produced `position`. While no position is reported: the split being read, or `null`. |
| `lastPositionChangeAt` | Epoch milliseconds of the last position change, `0` if it has not changed yet. |
| `lastSourceEventAt` | Source event time of the last emitted record, `null` when that record has none. |
| `details` | Connector-specific entries, opaque to the engine. |

Phases:

| Phase | Meaning |
| --- | --- |
| `UNKNOWN` | The reader holds no split yet. |
| `READING` | The reader holds a split and is reading. Finishing one split while another waits is still `READING`. |
| `COMPLETED` | The reader was told that no more splits follow and has drained every split it holds. |

A source may report a finer phase in place of `READING`. A consumer treats a phase it does not know
as `READING`.

Position rules:

- The position and `activeSplitId` always describe the same record. When the reader moves on to
  another split, both keep describing the last emitted record until the first record of the new
  split is emitted.
- Only an emitted record advances the position. A heartbeat or a filtered event does not.
- `lastPositionChangeAt` moves only when the position moves. Publishing the same position again on
  idle or on completion keeps the earlier time, so an idle source shows an old timestamp.
- A reader that has not emitted any record yet may report the start position of its split as
  `BEST_EFFORT`, or no position.
- `SourcePosition` and `MetricValue` compare by value, so a reader can tell whether its position
  moved.
- The position is what the reader observed. It is not a checkpointed position, and checkpoint
  state stays the only recovery position.

## Enumerator metrics

Every split is counted once, by its split id:

| Count | Meaning |
| --- | --- |
| `unsplitUnitCount` | Discovered units (tables, files, partitions) not turned into splits yet. |
| `pendingSplitCount` | Splits that wait for a reader. |
| `assignedSplitCount` | Splits currently assigned to a reader, completed or not. |
| `completedSplitCount` | Assigned splits the enumerator was told are complete. `UNSUPPORTED` when it is never told. |
| `inFlightSplitCount` | Assigned splits the enumerator has not been told are complete. |

- A split returned through `addSplitsBack()` leaves `assigned` and `inFlight` and is pending again.
  Assigning it a second time does not count it twice. This also holds for an enumerator that
  discards the returned split and creates it again for the next reader.
- The counts describe the splits the enumerator tracks now. They are not totals for the job: when
  an enumerator stops tracking a group of splits, those splits leave every count.
- Present counts are never negative. Among `EXACT` counts, `inFlight` and `completed` never exceed
  `assigned`, and when all three are exact, `assigned == inFlight + completed`. The constructor
  rejects anything else.
- An enumerator that reports `completed` as `UNSUPPORTED` is never told that a split is complete,
  so its exact `inFlight` equals its exact `assigned`. The constructor rejects anything else.
- Counts are `EXACT` only when they were read together under the lock that guards the split
  state. Counts read without it are `BEST_EFFORT`, which the constructor does not cross-check.

Phases:

| Phase | Meaning |
| --- | --- |
| `DISCOVERING` | Units are still being discovered or turned into splits. |
| `ASSIGNING` | Splits wait for a reader. |
| `COMPLETED` | Discovery and assignment are done. It says nothing about readers; `inFlight` does. The enumerator returns to `ASSIGNING` when a split comes back. |

A consumer must not treat a phase it does not know as `COMPLETED`.

## Positions

A `SourcePosition` keeps the connector's own coordinates under a family (for example
`MYSQL_BINLOG` or `FILE`) and a schema version. Positions are comparable only within one family.
Keys can differ within a family between a `BEST_EFFORT` and an `EXACT` value: a start position
configured as a timestamp carries only that timestamp until the first record replaces it with full
coordinates.

A coordinate value is never `null`. A coordinate the source has no value for is left out, and a
position with no coordinate left is reported as `UNAVAILABLE`.

## Limits

| Item | Limit |
| --- | --- |
| `phase` | 1 to 64 characters |
| `activeSplitId` | 1 to 1024 UTF-16 code units when present |
| `details` | 32 entries. Keys and values allow up to 256 characters and exclude ISO control characters. |
| `SourcePosition` coordinates | 1 to 32 entries; family and key up to 256 characters |

Phase names, families, keys and split IDs must contain visible text and must exclude control
characters. For a longer native ID, use a stable opaque ID that identifies the same split throughout
its lifetime. Truncating IDs can make distinct splits indistinguishable.

Coordinate values are not limited by the API, because some are long by nature, such
as a GTID set. An engine may bound them when it transports a snapshot. It then reports a position
it cannot carry as `UNAVAILABLE` instead of truncating it, because a truncated position is a wrong
position.

## Example: a file source

The enumerator replaces its snapshot wherever its split state changes, so the getter never reads
the live sets. No reader tells it that a file is finished, so it reports completion as
`UNSUPPORTED` instead of guessing.

```java
private volatile SourceEnumeratorMetrics metrics;      // null until splits are planned

// Call after open(), assignment and addSplitsBack(), while holding the lock that guards both sets.
private void publishMetrics() {
    int pending = pendingSplits.size();                // what currentUnassignedSplitSize() returns
    int assigned = assignedSplits.size();
    metrics = new SourceEnumeratorMetrics(
            pending == 0 ? SourceEnumeratorMetrics.PHASE_COMPLETED
                         : SourceEnumeratorMetrics.PHASE_ASSIGNING,
            MetricValue.exact(pending),
            MetricValue.exact(assigned),
            MetricValue.exact(assigned),               // in flight: completion is never reported
            MetricValue.unsupported(),                 // completed
            MetricValue.exact(0),                      // a file is a split
            Collections.emptyMap());
}

@Override
public SourceEnumeratorMetrics getEnumeratorMetrics() {
    return metrics;
}
```

The reader keeps the last emitted row and publishes it:

```java
private volatile SourceReaderMetrics metrics;

// Call from the read path only: after emitting, when a file is opened, on idle and on completion.
private void publishMetrics(String phase) {
    MetricValue<SourcePosition> position = MetricValue.unavailable();
    String activeSplitId = currentSplitId;             // nothing emitted yet: the file being read
    if (lastEmittedSplitId != null) {
        Map<String, String> coordinates = new LinkedHashMap<>();
        coordinates.put("path", lastEmittedSplitId);
        coordinates.put("rows", Long.toString(lastEmittedRow));
        position = MetricValue.exact(new SourcePosition("FILE", 1, coordinates));
        activeSplitId = lastEmittedSplitId;            // the position and its split stay together
    }
    metrics = new SourceReaderMetrics(
            phase, activeSplitId, position, lastEmittedAt, null, Collections.emptyMap());
}

@Override
public SourceReaderMetrics getReaderMetrics() {
    return metrics;
}
```

One reader that is given `a.csv` and then `b.csv`:

| Event | phase | activeSplitId | position | lastPositionChangeAt |
| --- | --- | --- | --- | --- |
| no split yet | `UNKNOWN` | `null` | `UNAVAILABLE` | `0` |
| `a.csv` opened, no row yet | `READING` | `a.csv` | `UNAVAILABLE` | `0` |
| first row of `a.csv` emitted | `READING` | `a.csv` | `EXACT {path=a.csv, rows=1}` | t1 |
| `a.csv` finished, `b.csv` opened, no row yet | `READING` | `a.csv` | `EXACT {path=a.csv, rows=1200}` | unchanged |
| first row of `b.csv` emitted | `READING` | `b.csv` | `EXACT {path=b.csv, rows=1}` | advances |
| no more splits, all drained | `COMPLETED` | `b.csv` | `EXACT {path=b.csv, rows=800}` | unchanged |

`SourceMetricsAdoptionExampleTest` in `seatunnel-api` runs a reader and an enumerator with this
logic, including the idle and completion cases.

## Example: CDC sources

`connector-cdc-base` is the first planned implementation. The tables below define what it reports,
so that every startup mode is described by the same fields. CDC refines `READING` into:

| Phase | Meaning |
| --- | --- |
| `SNAPSHOT` | Reading a snapshot split. The position is `UNAVAILABLE`. |
| `CATCH_UP` | Reading the change stream, with snapshot high watermarks still to pass. |
| `INCREMENTAL` | Reading only the change stream. |

Reader, per startup mode:

| Startup mode | Phase sequence | Position before → after the first record |
| --- | --- | --- |
| `initial` | `UNKNOWN` → `SNAPSHOT` → `CATCH_UP` → `INCREMENTAL`. A reader that gets no change-stream split ends with `SNAPSHOT` → `COMPLETED`. | `UNAVAILABLE` during snapshot → `BEST_EFFORT` (minimum snapshot watermark) → `EXACT` |
| `snapshot-only` | `UNKNOWN` → `SNAPSHOT` → `COMPLETED` | `UNAVAILABLE` throughout |
| `earliest`, `latest`, `specific`, `timestamp`, `committed-offset` | `UNKNOWN` → `INCREMENTAL` | `BEST_EFFORT` (configured or resolved start offset) → `EXACT` |

With a bounded `stop.mode` the change-stream split ends, and the reader goes from `INCREMENTAL` to
`COMPLETED` once it is told that no more splits follow.

`CATCH_UP` appears only after a snapshot phase, and is skipped when the change-stream start offset
already equals the maximum snapshot high watermark. After a restore the phase is derived from the
restored split in the same way, and a restored start position is `BEST_EFFORT` until the first
record.

Enumerator, per startup mode:

| Startup mode | Phase sequence | Counts |
| --- | --- | --- |
| `initial` | `DISCOVERING` → `ASSIGNING` → `COMPLETED` | Snapshot splits while the snapshot phase runs, all `EXACT`; `unsplit` is tables not chunked yet. Afterwards the change-stream splits, as in the last row. |
| `snapshot-only` | `DISCOVERING` → `ASSIGNING` → `COMPLETED` | Snapshot splits, all `EXACT`. |
| `earliest`, `latest`, `specific`, `timestamp`, `committed-offset` | `ASSIGNING` → `COMPLETED` | `pending`, `assigned` and `inFlight` are `EXACT`; `completed` is `UNSUPPORTED`, because the enumerator is never told when a change-stream split ends. |

`initial` mode with one table, four snapshot chunks and a change-stream split that is returned and
assigned again:

| Event | phase | pending | assigned | inFlight | completed | unsplit |
| --- | --- | --- | --- | --- | --- | --- |
| 4 chunks created, 2 assigned | `ASSIGNING` | 2 | 2 | 2 | 0 | 0 |
| all 4 assigned and reported complete, change-stream split due | `ASSIGNING` | 1 | 4 | 0 | 4 | 0 |
| change-stream split assigned | `COMPLETED` | 0 | 5 | 1 | 4 | 0 |
| its reader reports the snapshot phase finished | `COMPLETED` | 0 | 1 | 1 | `UNSUPPORTED` | 0 |
| its reader fails, `addSplitsBack()` | `ASSIGNING` | 1 | 0 | 0 | `UNSUPPORTED` | 0 |
| split created again and assigned to another reader | `COMPLETED` | 0 | 1 | 1 | `UNSUPPORTED` | 0 |

`connector-cdc-base` creates a change-stream split when a reader asks for it and does not keep a
returned one: it creates the split again under the same id. A change-stream split that is due
counts as pending until it is assigned.

The reader that takes over reports `INCREMENTAL` with a `BEST_EFFORT` position from the restored
start offset, which becomes `EXACT` with its first emitted record.

MySQL reports the `MYSQL_BINLOG` family (`file`, `pos`, `gtids`). Other connectors built on
`connector-cdc-base` use their plugin name as the family until they define one. An offset entry
without a value is left out of the coordinates. `details` stays empty.

## How an engine collects

An engine reads the two methods on a sampling thread and never calls into the read path:

```java
SourceReaderMetrics metrics = reader.getReaderMetrics();
if (metrics != null) {
    batch.add(envelope(taskLocation, attempt, sequence, observedAt, metrics));
}
```

The engine adds task identity, execution attempt, a per-attempt sequence and the observation time,
keeps the latest snapshot per task, and drops a snapshot from a lower attempt or with a
non-increasing sequence. A method that throws despite the contract counts as no report. Because
the two shapes are fixed, an engine transports them without loading connector classes.

## Current limitations

- The contract is experimental and may change until a second source family has adopted it.
- `connector-cdc-base` publishes reader samples and split counts. The reader retains the last emitted coordinates locally and
  publishes once per second, including on idle polls, and on completion. Intervening emissions mark the previous
  sample as `BEST_EFFORT`. A snapshot without a stream offset reports `UNAVAILABLE`.
- Use the same Zeta version on all masters and workers. If a progress request or report
  cannot be decoded, collection can fail while records continue to flow. A missing report
  does not mean the source is idle. Follow the [coordinated upgrade guidance](../introduction/concepts/incompatible-changes.md).
- Zeta samples readers at `job-metrics-backup-interval` and enumerators at
  `print-execution-info-interval`. The coordinator checks the task, worker and execution
  attempt against the active deployment before retaining the latest report. A coordinate over 65,536 UTF-16 code
  units makes the position `UNAVAILABLE` in transit. Other reports in the batch are preserved.
  Flink and Spark do not collect these metrics.
- Checkpoint and restore positions are not part of the reader snapshot.
- There is no universal lag number; a consumer compares positions within one family.
