---
sidebar_position: 3
title: Multi-Table Synchronization
---

# Multi-Table Synchronization Architecture

## 1. Overview

### 1.1 Problem Background

Database migration and CDC scenarios often require synchronizing hundreds of tables:

- **Resource Efficiency**: How to avoid creating one job per table?
- **Consistent Snapshot**: How to ensure all tables start from same point in time?
- **Schema Routing**: How to route data to correct target tables?
- **Independent Schemas**: How to handle different schemas per table?
- **Parallel Writing**: How to maximize throughput for multiple tables?

### 1.2 Design Goals

SeaTunnel's multi-table synchronization aims to:

1. **Single Job, Multiple Tables**: Synchronize hundreds of tables in one job
2. **Resource Efficiency**: Share resources across tables
3. **Schema Independence**: Each table maintains its own schema
4. **Dynamic Routing**: Route records to correct sink based on table identity
5. **Horizontal Scalability**: Support replica writers for high throughput

### 1.3 Use Cases

**Database Migration**:
```hocon
source {
  MySQL-CDC {
    # Capture all tables in database
    database-names = ["my_db"]
    table-pattern = ".*" # Regex: all tables
  }
}

sink {
  JDBC {
    # Write to PostgreSQL
    url = "jdbc:postgresql://..."
  }
}
```

**Multi-Table CDC**:
```hocon
source {
  MySQL-CDC {
    table-pattern = "order_.*|user_.*|product_.*" # Multiple table patterns
  }
}

sink {
  Elasticsearch {
    # Different indices per table
  }
}
```

## 2. Core Abstractions

### 2.1 TablePath

Unique identifier for routing records to tables.

```java
public class TablePath implements Serializable {
    private final String databaseName;
    private final String schemaName;
    private final String tableName;

    // Unique string representation
    public String getFullName() {
        return String.join(".", databaseName, schemaName, tableName);
    }
}
```

**Example**:
```java
TablePath orderTable = TablePath.of("my_db", "public", "orders");
TablePath userTable = TablePath.of("my_db", "public", "users");
```

### 2.2 SeaTunnelRow with TableId

Records carry table identity for routing.

```java
public class SeaTunnelRow {
    private final String tableId; // TablePath serialized
    private final SeaTunnelRowKind rowKind; // INSERT, UPDATE, DELETE
    private final Object[] fields;

    public TablePath getTablePath() {
        return TablePath.deserialize(tableId);
    }
}
```

### 2.3 SinkIdentifier

Unique identifier for sink writers (table + replica index).

```java
public class SinkIdentifier implements Serializable {
    private final String tableIdentifier; // Table identifier
    private final int index; // Replica index

    // For multi-table: one identifier per table per replica
    // Example: (orders, 0), (orders, 1), (users, 0), (users, 1)
}
```

## 3. MultiTableSource Architecture

How a multi-table source is implemented depends on the connector (for example, CDC
connectors usually emit changes at the database/table level).

To let downstream route rows by table, the core requirements are:
- Every emitted `SeaTunnelRow` must carry a `tableId` (usually the serialized string of `TablePath`)
- In change-stream scenarios it must also carry `rowKind` (INSERT/UPDATE/DELETE, etc.) so downstream can apply the correct semantics

Whether a connector internally maintains a TablePath-to-reader/enumerator mapping,
how it fairly schedules multiple tables, and whether it shares underlying
connections are implementation choices of the connector itself; the framework does
not mandate a fixed source-side structure.

## 4. MultiTableSink Architecture

### 4.1 Structure

```java
public class MultiTableSink
    implements SeaTunnelSink<
            SeaTunnelRow,
            MultiTableState,
            MultiTableCommitInfo,
            MultiTableAggregatedCommitInfo>,
        SupportSchemaEvolutionSink {

    // Underlying sinks (one per table)
    private final Map<TablePath, SeaTunnelSink> sinks;

    // Number of writer replicas per table
    private final int replicaNum;

    // Failure policy and retry settings for failed tables
    private final MultiTableFailurePolicy failurePolicy;
    private final List<MultiTableFailedTable> initialFailedTables;
    private final int tableRetryTimes;
    private final int tableRetryIntervalSeconds;
}
```

### 4.2 Writer: Multi-Table Writing with Replicas

`MultiTableSinkWriter` does not write rows inline. Each row is routed to one of
`blockingQueues`, and a `MultiTableWriterRunnable` worker drains that queue and writes
through the sub-writers assigned to it. The queue index *is* the replica index.

The listing below keeps the real class, field, and method names so it can be read
side by side with
`seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/multitablesink/MultiTableSinkWriter.java`.
It is **simplified**: schema-change short-circuiting, quarantine checks, retry, and
exception wrapping are elided. It is not a copy of the source.

```java
public class MultiTableSinkWriter
        implements SinkWriter<SeaTunnelRow, MultiTableCommitInfo, MultiTableState>,
                SupportSchemaEvolutionSinkWriter {

    // Sub-writers, keyed by (table identifier, replica index)
    private final Map<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>> sinkWriters;

    // Primary-key field index per table id. An empty Optional means "table has no
    // primary key"; a missing key means "no sub-writer is registered for this table".
    private final ConcurrentMap<String, Optional<Integer>> sinkPrimaryKeys;

    // One queue per writer thread. The queue index is the replica index.
    private final List<BlockingQueue<MultiTableWriterRunnable.QueueElement>> blockingQueues;

    // Sub-writers grouped by queue index; each runnable owns exactly one group
    private final List<ConcurrentMap<SinkIdentifier, SinkWriter<SeaTunnelRow, ?, ?>>>
            sinkWritersWithIndex;

    private final List<MultiTableWriterRunnable> runnable;
    private final Random random = new Random();
    private final MultiTableFailurePolicy failurePolicy;

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        ensureQueueWorkersSubmitted();
        subSinkErrorCheck();

        // 1. Rows carry the table id, not a TablePath
        String tableId = element.getTableId();
        Optional<Integer> primaryKey = tableId == null ? null : sinkPrimaryKeys.get(tableId);

        if ((primaryKey == null && sinkPrimaryKeys.size() == 1)
                || (primaryKey != null && !primaryKey.isPresent())) {
            // 2a. No primary key to route on: spread rows across queues.
            //     No per-key ordering guarantee.
            int index = random.nextInt(blockingQueues.size());
            offerRowElement(index, element);

        } else if (primaryKey == null) {
            // 2b. No sub-writer registered for this table. Quarantine it and keep the
            //     other tables running, or fail the job, per the failure policy.
            if (failurePolicy.continueOtherTables()) {
                handleTableFailure(tableId, MultiTableFailurePhase.RUNTIME_WRITE, ...);
                return;
            }
            throw new RuntimeException("multi table sink can not write table: " + tableId);

        } else {
            // 2c. Primary key present: route by its hash so equal keys always reach the
            //     same queue, which is what preserves per-key ordering.
            Object object = element.getField(primaryKey.get());
            int index = 0;
            if (object != null) {
                // Clear the sign bit rather than using Math.abs: Math.abs(Integer.MIN_VALUE)
                // returns Integer.MIN_VALUE unchanged, which would yield a negative index.
                index = (object.hashCode() & Integer.MAX_VALUE) % blockingQueues.size();
            }
            offerRowElement(index, element);
        }
    }
}
```

Because rows are queued rather than written inline, the checkpoint methods must first
drain the queues. Both `prepareCommit(long)` and `snapshotState(long)` begin with
`checkQueueRemain()`, then call the corresponding method on every sub-writer while
holding that sub-writer's `MultiTableWriterRunnable` lock. Their real bodies are
dominated by parallel task submission, per-table retry, and failure-policy handling,
and are not reproduced here.

### 4.3 Committer: Multi-Table Commit Coordination

```java
public class MultiTableSinkCommitter<CommitInfoT>
    implements SinkCommitter<CommitInfoT> {

    // Committers per table
    private final Map<TablePath, SinkCommitter<CommitInfoT>> committers;

    @Override
    public List<CommitInfoT> commit(List<CommitInfoT> commitInfos) throws IOException {
        List<CommitInfoT> failed = new ArrayList<>();

        // Group commit infos by table
        Map<TablePath, List<CommitInfoT>> groupedInfos = groupByTable(commitInfos);

        // Commit per table
        for (Map.Entry<TablePath, List<CommitInfoT>> entry : groupedInfos.entrySet()) {
            TablePath tablePath = entry.getKey();
            List<CommitInfoT> tableCommitInfos = entry.getValue();

            SinkCommitter<CommitInfoT> committer = committers.get(tablePath);

            // Commit for this table
            List<CommitInfoT> tableFailed = committer.commit(tableCommitInfos);
            failed.addAll(tableFailed);
        }

        return failed;
    }

    private Map<TablePath, List<CommitInfoT>> groupByTable(List<CommitInfoT> commitInfos) {
        Map<TablePath, List<CommitInfoT>> grouped = new HashMap<>();

        for (CommitInfoT commitInfo : commitInfos) {
            TablePath tablePath = extractTablePath(commitInfo);
            grouped.computeIfAbsent(tablePath, k -> new ArrayList<>()).add(commitInfo);
        }

        return grouped;
    }
}
```

## 5. Replica Mechanism

### 5.1 Why Replicas?

**Problem**: Single writer per table becomes bottleneck for high-throughput tables.

**Solution**: Multiple replica writers per table for parallel writing.

| Mode | Write layout | Effect |
|------|--------------|--------|
| Without replicas | `orders` table → single writer | A single writer becomes the bottleneck |
| `replicaNum = 4` | `orders` table → writer `0/1/2/3`, each handling about `250 writes/sec` | Throughput is spread across replicas |

### 5.2 Replica Configuration

```hocon
sink {
  JDBC {
    url = "..."

    # Multi-table configuration
    multi_table_sink_replica = 4 # replicas per table (applies to all tables)
  }
}
```

### 5.3 Replica Selection Strategies

Both strategies select a queue index in `[0, blockingQueues.size())`. See
`MultiTableSinkWriter.write(SeaTunnelRow)` for the full branch structure.

**Hash-based (primary key available)** — the same key always reaches the same queue,
which is what preserves ordering for that key:

```java
int index = (object.hashCode() & Integer.MAX_VALUE) % blockingQueues.size();
```

:::note

The sign bit is cleared with `& Integer.MAX_VALUE` rather than with `Math.abs`, because
`Math.abs(Integer.MIN_VALUE)` returns `Integer.MIN_VALUE` unchanged — still negative. A key
whose hash is exactly `Integer.MIN_VALUE` would otherwise produce a negative index whenever
the queue count is not a power of two, and the subsequent `blockingQueues.get(index)` would
throw `IndexOutOfBoundsException`. Masking is branch-free and correct for every input.
Tracked as [#11720](https://github.com/apache/seatunnel/issues/11720).

:::

**Random (no primary key available)** — spreads load, with no stable routing guarantee:

```java
int index = random.nextInt(blockingQueues.size());
```

`random.nextInt(bound)` is used rather than a time-derived expression such as
`System.nanoTime() % n`. `System.nanoTime()` is documented as possibly negative, so that
expression can produce a negative index for the same reason the hash is masked above.

## 6. Schema Management in Multi-Table

### 6.1 Independent Schemas

Each table maintains its own schema. `MultiTableSink` does not keep a separate schema
registry: each per-table `SeaTunnelSink` in its `sinks` map (`Map<TablePath, SeaTunnelSink>`)
is created from that table's `CatalogTable` and carries the schema of exactly one table.
Schema changes are applied to the matching sub-sink through the writer path described in
[6.2](#62-schema-evolution-routing).

### 6.2 Schema Evolution Routing

A schema change is not applied by looping over sub-writers directly. It is enqueued as a
**barrier** onto every queue, so each worker applies it at the same position in its own
row stream and no row crosses the change out of order. Simplified, with the failure
collection and post-enqueue error recheck elided:

```java
public class MultiTableSinkWriter implements SupportSchemaEvolutionSinkWriter {

    @Override
    public void applySchemaChange(SchemaChangeEvent event) throws IOException {
        subSinkErrorCheck();

        // Events for tables this writer does not serve return immediately,
        // without waking the queue workers.
        if (!hasSourceMatchedWriter(event)) {
            return;
        }

        ensureQueueWorkersSubmitted();
        subSinkErrorCheck();
        enqueueSchemaChangeBarrier(event);
    }

    private void enqueueSchemaChangeBarrier(SchemaChangeEvent event) throws IOException {
        // One barrier shared by all workers; it releases once every worker has arrived.
        SchemaChangeBarrier barrier =
                new SchemaChangeBarrier(
                        event,
                        runnable.size(),
                        e -> dispatchSchemaChangeToTargets(e, schemaChangeFailures));

        for (BlockingQueue<MultiTableWriterRunnable.QueueElement> queue : blockingQueues) {
            offerQueueElement(queue, MultiTableWriterRunnable.schemaChangeRequest(barrier));
        }
    }
}
```

## 7. Data Flow Example

### 7.1 Full Pipeline

```mermaid
flowchart TD
    source["MySQL CDC Source<br/>Capture changes from many tables<br/>Tag each row with TablePath"]
    row["SeaTunnelRow<br/>tableId = my_db.public.orders<br/>fields = [1, order-001, 99.99]"]
    writer["MultiTableSinkWriter<br/>Extract TablePath<br/>Select replica by hash or random<br/>Route to the correct writer"]
    orders["orders writers<br/>Writer 0 / 1 / 2 / 3"]
    users["users writers<br/>Writer 0 / 1"]
    products["products writers<br/>Writer 0 / 1"]
    pgOrders["PostgreSQL orders"]
    pgUsers["PostgreSQL users"]
    pgProducts["PostgreSQL products"]

    source --> row --> writer
    writer --> orders --> pgOrders
    writer --> users --> pgUsers
    writer --> products --> pgProducts

    classDef layerBlue fill:#0f1d33,stroke:#5db8e2,stroke-width:2px,color:#f8fbff;
    classDef layerCyan fill:#0c2530,stroke:#2dd4bf,stroke-width:2px,color:#f8fbff;
    classDef layerPurple fill:#1f1a34,stroke:#8d7cf6,stroke-width:2px,color:#f8fbff;

    class source,row layerBlue;
    class writer,orders,users,products layerCyan;
    class pgOrders,pgUsers,pgProducts layerPurple;
    linkStyle default stroke:#5db8e2,stroke-width:2px;
```

### 7.2 Write Flow

```mermaid
sequenceDiagram
    participant Source as MySQL CDC
    participant Writer as MultiTableSinkWriter
    participant OrderWriter as Order Writer (Replica 0)
    participant UserWriter as User Writer (Replica 0)
    participant PG as PostgreSQL

    Source->>Writer: Row(tableId="orders", data=[...])
    Writer->>Writer: Extract TablePath("orders")
    Writer->>Writer: Select replica (hash) → 0
    Writer->>OrderWriter: write(row)
    OrderWriter->>PG: INSERT INTO orders ...

    Source->>Writer: Row(tableId="users", data=[...])
    Writer->>Writer: Extract TablePath("users")
    Writer->>Writer: Select replica (hash) → 0
    Writer->>UserWriter: write(row)
    UserWriter->>PG: INSERT INTO users ...
```

### 7.3 Checkpoint Flow

```mermaid
sequenceDiagram
    participant CP as CheckpointCoordinator
    participant Writer as MultiTableSinkWriter
    participant W1 as Order Writer 0
    participant W2 as Order Writer 1
    participant W3 as User Writer 0

    CP->>Writer: triggerBarrier(checkpointId)

    Writer->>W1: prepareCommit(checkpointId)
    W1-->>Writer: CommitInfo(orders, replica=0)

    Writer->>W2: prepareCommit(checkpointId)
    W2-->>Writer: CommitInfo(orders, replica=1)

    Writer->>W3: prepareCommit(checkpointId)
    W3-->>Writer: CommitInfo(users, replica=0)

    Writer->>CP: ACK([CommitInfo1, CommitInfo2, CommitInfo3])
```

## 8. Performance Optimization

### 8.1 Replica Sizing

**Rule of Thumb**:
Use this sizing heuristic:

- `replicaNum = ceil(table write rate / single writer throughput)`
- Example: if `orders` writes at `10,000 writes/sec` and one writer sustains `2,500 writes/sec`, choose `replicaNum = 4`

### 8.2 Table-Specific Replicas

```java
// Future enhancement: different replicas per table
Map<TablePath, Integer> replicaConfig = Map.of(
    TablePath.of("orders"), 4,      // High-throughput table
    TablePath.of("users"), 2,       // Medium-throughput
    TablePath.of("config"), 1       // Low-throughput
);
```

### 8.3 Batch Writing

```java
public class MultiTableSinkWriter {
    private final Map<SinkIdentifier, List<SeaTunnelRow>> buffers;
    private static final int BATCH_SIZE = 1000;

    @Override
    public void write(SeaTunnelRow row) {
        SinkIdentifier identifier = selectWriter(row);

        List<SeaTunnelRow> buffer = buffers.computeIfAbsent(
            identifier,
            k -> new ArrayList<>()
        );

        buffer.add(row);

        if (buffer.size() >= BATCH_SIZE) {
            flushBuffer(identifier, buffer);
        }
    }
}
```

## 9. Monitoring and Observability

### 9.1 Key Metrics

Multi-table jobs report the standard job metrics, broken down per table (table id comes
from the upstream `TablePath`):

**Per-Table Counters and Rates** (exposed through the job-info REST response `metrics`
field and the Web UI):
- `TableSourceReceivedCount` / `TableSourceReceivedQPS`: Records received per table
- `TableSinkWriteCount` / `TableSinkWriteQPS`: Records written per table
- `TableSinkWriteBytes` / `TableSinkWriteBytesPerSeconds`: Bytes written per table
- `TableSinkCommittedCount` / `TableSinkCommittedQPS`: Records committed per table

These metric names are defined by the engine (`RestConstant`, `MetricNames`); there are no
separate `table.{tableName}.*` or `multitable.*` metric families.

### 9.2 Monitoring Dashboard

```
Multi-Table Job: mysql-to-postgres

Tables: 100
Writers: 250 (avg 2.5 replicas per table)
Throughput: 50,000 records/sec

Top Tables by Throughput:
  1. orders: 15,000 rec/sec (4 replicas)
  2. events: 10,000 rec/sec (4 replicas)
  3. users: 5,000 rec/sec (2 replicas)
  ...

Replica Distribution:
  orders:
    Replica 0: 3,750 rec/sec (25%)
    Replica 1: 3,800 rec/sec (25.3%)
    Replica 2: 3,700 rec/sec (24.7%)
    Replica 3: 3,750 rec/sec (25%)
```

## 10. Best Practices

### 10.1 Table Selection

Table include/exclude patterns are connector-specific. Please refer to the specific Source connector documentation for the supported option keys and formats.

### 10.2 Replica Configuration

**Start Conservative**:
```hocon
sink {
  JDBC {
    # Start with 1 replica, increase if bottleneck
    multi_table_sink_replica = 1
  }
}
```

**Monitor and Tune**:
```bash
# Check if single replica is bottleneck
# If write latency high → increase replicas
multi_table_sink_replica = 2  # Double capacity
```

### 10.3 Schema Management

**Pre-create Target Tables**:
```sql
-- Better: pre-create all target tables
CREATE TABLE orders (...);
CREATE TABLE users (...);
CREATE TABLE products (...);
```

**Enable Auto-Create (Carefully)**:
```hocon
sink {
  JDBC {
    # Auto-create missing tables on job start
    schema_save_mode = "CREATE_SCHEMA_WHEN_NOT_EXIST"
  }
}
```

Note: runtime schema changes are driven by the CDC source's `schema-changes.enabled` option,
not by a sink-side `schema-evolution` block (which does not exist).

### 10.4 Error Handling

Error tolerance and retry policies are typically connector-specific. Avoid relying on undocumented `multi-table.*` option keys unless they are defined by the connector you use.

SeaTunnel also provides a framework-level failure policy for multi-table jobs:

```hocon
env {
  multi_table {
    failure_policy = "CONTINUE_OTHER_TABLES"
  }
}
```

When `failure_policy` is set to `CONTINUE_OTHER_TABLES`:

- table-scoped failures during table discovery, sink initialization, save mode handling, or `MultiTableSink` runtime writes are recorded and printed with `table`, `phase`, `plugin`, `exception`, and summarized `reason`
- healthy tables continue to run instead of being blocked by a small number of abnormal tables
- batch jobs still finish as `FAILED` if any table was isolated
- streaming jobs keep running while healthy tables remain active

Shared failures such as source connection loss, checkpoint coordinator failures, plugin loading failures, or OOM conditions still abort the whole job.

## 11. Limitations and Considerations

### 11.1 Current Limitations

**Shared Parallelism**:
- All tables share same parallelism
- Cannot set different parallelism per table

**Fixed Replicas**:
- Same replica count for all tables
- High-throughput and low-throughput tables treated equally

**Memory Overhead**:
- Each writer maintains separate buffer
- 100 tables × 4 replicas = 400 writers in memory

### 11.2 Workarounds

**High-Throughput Tables**:
```hocon
# Option 1: Separate job for hot tables
job-1 { source { table-names = ["my_db.orders"] } } # Dedicated job

job-2 { source { table-pattern = "user_.*|product_.*" } } # Rest
```

**Memory Optimization**:
```hocon
# Reduce buffer size per writer
sink {
  JDBC {
    batch-size = 500 # Smaller batches
  }
}
```

## 12. Future Enhancements

### 12.1 Dynamic Replicas

Per-table replica overrides are not supported by the current `multi_table_sink_replica` option (it applies to all tables). If you need per-table replicas, it requires additional connector/framework capabilities.

### 12.2 Adaptive Replicas

```java
// Auto-adjust replicas based on throughput
if (table.getWriteRate() > threshold) {
    increaseReplicas(table);
} else if (table.getWriteRate() < lowThreshold) {
    decreaseReplicas(table);
}
```

## 13. Related Resources

- [CatalogTable and Metadata](../api-design/catalog-table.md)
- [Sink Architecture](../api-design/sink-architecture.md)
- [DAG Execution](../engine/dag-execution.md)
- [Schema Evolution](../../introduction/configuration/schema-evolution.md)

## 14. References

### Key Source Files

- [MultiTableSink.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/multitablesink/MultiTableSink.java)
- [SinkIdentifier.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/sink/multitablesink/SinkIdentifier.java)
- [TablePath.java](../../../../seatunnel-api/src/main/java/org/apache/seatunnel/api/table/catalog/TablePath.java)

### Example Implementations

- MySQL CDC Source: `seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/`
- JDBC Sink: `seatunnel-connectors-v2/connector-jdbc/`
