/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtScan.Page;
import org.apache.seatunnel.connectors.seatunnel.sqlserver.changetracking.SqlServerCtSource.Split;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Publishes decoded changes and checkpoints only fully emitted synchronization cycles.
 *
 * <p>Blocking JDBC work never runs under the engine's checkpoint lock. A restored reader re-queries
 * from the last completed watermark in a new database snapshot.
 */
final class SqlServerCtReader implements SourceReader<SeaTunnelRow, Split> {
    static final int ROWS_PER_POLL = 32;

    private final SqlServerCtConfig config;
    private final List<SqlServerCtTable> tables;
    private final String scope;
    private final Context context;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    task -> {
                        Thread thread = new Thread(task, "seatunnel-sqlserver-ct");
                        thread.setDaemon(true);
                        return thread;
                    });

    private Split position;
    private SqlServerCtScan scan;
    private List<SeaTunnelRow> buffered = List.of();
    private int bufferOffset;
    private long cycleDeadline;
    private long nextCycle;
    private boolean eof;
    private volatile boolean noMore;
    private volatile Future<Page> pending;
    private volatile SqlServerCtDatabase database;

    SqlServerCtReader(
            SqlServerCtConfig config,
            List<SqlServerCtTable> tables,
            String scope,
            Context context) {
        this.config = config;
        this.tables = tables;
        this.scope = scope;
        this.context = context;
    }

    @Override
    public void open() {}

    /**
     * Emits a bounded prefix after the worker has decoded a page successfully.
     *
     * <p>The elapsed time check covers network I/O and the lifetime of the pinned snapshot while
     * data is being consumed downstream.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws IOException {
        synchronized (collector.getCheckpointLock()) {
            synchronized (progress) {
                if (closed.get() || eof) {
                    return;
                }
                if (position == null && noMore || position != null && position.finished) {
                    eof = true;
                    context.signalNoMoreElement();
                    return;
                }
                if (position == null) {
                    return;
                }
                if (scan != null && cycleDeadline - System.nanoTime() <= 0) {
                    cancel();
                    throw error("snapshot_timeout_ms expired");
                }
                if (bufferOffset < buffered.size()) {
                    publish(collector);
                    return;
                }
                if (load()) {
                    publish(collector);
                }
            }
        }
    }

    /**
     * Starts a snapshot from the last completed baselines or polls its pending page. The caller
     * must drain the previous page before asking the worker for more rows or a commit result.
     */
    private boolean load() throws IOException {
        if (scan == null) {
            if (nextCycle != 0 && nextCycle - System.nanoTime() > 0) {
                return false;
            }
            database = new SqlServerCtDatabase(config);
            cycleDeadline =
                    System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.snapshotTimeout);
            scan = new SqlServerCtScan(config, database, tables, position.baselines);
            if (closed.get()) {
                database.close();
                return false;
            }
        }
        if (pending == null) {
            try {
                pending = worker.submit(scan::next);
            } catch (RejectedExecutionException ignored) {
                if (!closed.get()) {
                    throw error("could not schedule a snapshot page");
                }
                return false;
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Future<Page> completed = pending;
        pending = null;
        Page result;
        try {
            result = completed.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            return false;
        } catch (CancellationException ignored) {
            return false;
        } catch (ExecutionException failure) {
            if (closed.get()) {
                return false;
            }
            Throwable cause = failure.getCause();
            throw error(
                    cause instanceof SqlServerCtDatabase.Failure
                            ? cause.getMessage()
                            : "snapshot worker failed");
        }
        if (closed.get()) {
            return false;
        }
        if (result.completeVersion != null) {
            finishCycle(result.completeVersion);
            return false;
        }
        buffered = result.rows;
        bufferOffset = 0;
        return !buffered.isEmpty();
    }

    /**
     * Publishes one chunk under the checkpoint lock. Page offsets remain local to this snapshot, so
     * restoring before commit can replay the chunk from the preceding completed version.
     */
    private void publish(Collector<SeaTunnelRow> collector) {
        int end = Math.min(bufferOffset + ROWS_PER_POLL, buffered.size());
        while (bufferOffset < end && !closed.get()) {
            collector.collect(buffered.get(bufferOffset));
            bufferOffset++;
        }
        if (bufferOffset == buffered.size()) {
            buffered = List.of();
            bufferOffset = 0;
        }
    }

    /**
     * Advances all table baselines together only after the last row has been emitted and the worker
     * has committed the read transaction. A bounded split is now terminal. A streaming reader opens
     * a fresh snapshot after the polling delay.
     */
    private void finishCycle(long completeVersion) {
        position =
                new Split(
                        scope,
                        Collections.nCopies(tables.size(), completeVersion),
                        config.scanOnce);
        scan = null;
        database = null;
        nextCycle = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.pollInterval);
    }

    /**
     * Captures the completed watermark without referring to any loaded or partially emitted batch.
     *
     * <p>Any open cycle may replay net changes on restore, even when some of its rows were emitted.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            return position == null ? List.of() : List.of(position);
        }
    }

    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (position != null || splits.size() != 1) {
                throw SqlServerCtConfig.invalid("expected a single synchronization split");
            }
            SqlServerCtSource.validate(scope, config.scanOnce, tables.size(), splits.get(0));
            position = splits.get(0);
        }
    }

    @Override
    public void handleNoMoreSplits() {
        noMore = true;
    }

    /**
     * The source is read-only and has no provider-side offset acknowledgement.
     *
     * <p>SeaTunnel already owns the completed watermark captured by snapshotState.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Aborts pending JDBC work without waiting for a collector or holding a progress lock.
     *
     * <p>Late worker results cannot publish after cancellation.
     */
    @Override
    public void cancel() {
        if (closed.compareAndSet(false, true)) {
            SqlServerCtDatabase active = database;
            if (active != null) {
                active.close();
            }
            Future<Page> request = pending;
            if (request != null) {
                request.cancel(true);
            }
            worker.shutdownNow();
        }
    }

    @Override
    public void close() {
        cancel();
        synchronized (progress) {
            buffered = List.of();
        }
    }

    private static IOException error(String error) {
        return new IOException("SQL Server Change Tracking " + error);
    }
}
