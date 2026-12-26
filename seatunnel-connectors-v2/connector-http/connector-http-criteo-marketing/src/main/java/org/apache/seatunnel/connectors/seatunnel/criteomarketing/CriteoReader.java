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
package org.apache.seatunnel.connectors.seatunnel.criteomarketing;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoApi.Page;
import org.apache.seatunnel.connectors.seatunnel.criteomarketing.CriteoApi.Row;

import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Reads bounded Criteo Marketing responses and commits row progress with the engine collector.
 *
 * <p>A separate bounded network worker keeps the poll thread available for checkpoints and
 * cancellation. A restored reader revalidates the entire accepted row sequence before emitting.
 */
final class CriteoReader implements SourceReader<SeaTunnelRow, CriteoSplit> {
    private static final int ROWS_PER_POLL = 32;

    private final CriteoConfig config;
    private final Context context;
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private CriteoSplit progress;
    private Page page;

    // The worker uses these fields for transport only. It never writes checkpoint progress.
    private CriteoHttp http;
    private CriteoApi api;
    private ExecutorService executor;
    private Future<Page> pending;
    private long deadline;

    CriteoReader(CriteoConfig config, Context context) {
        this.config = config;
        this.context = context;
    }

    /**
     * Prepares the active reader without opening a provider connection.
     *
     * <p>Only subtask zero creates the executor and its connector-local TLS context.
     */
    @Override
    public void open() {
        synchronized (lifecycle) {
            if (!closed && executor == null && context.getIndexOfSubtask() == 0) {
                http = new CriteoHttp(config);
                api = new CriteoApi(config, http);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "criteo-marketing-source");
                                    thread.setDaemon(true);
                                    return thread;
                                });
            }
        }
    }

    /**
     * Starts or accepts one response, or emits up to 32 rows under the collector lock.
     *
     * <p>Rows from an overflowing date range are never published.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        synchronized (checkpoint) {
            if (closed || signaled) {
                return;
            }
            if (progress == null ? noMoreSplits : progress.finished()) {
                signaled = true;
                context.signalNoMoreElement();
                return;
            }
            if (progress == null) {
                return;
            }
        }
        CriteoResource resource = config.resources.get(progress.resourceIndex);
        if (page != null) {
            commit(output, () -> emit(output, resource));
            return;
        }
        Page reply = awaitRead(resource, progress.from, progress.through);
        if (reply != null) {
            commit(output, () -> accept(reply));
        }
    }

    private void accept(Page reply) {
        if (progress.digest != null
                && (!progress.digest.equals(reply.digest) || progress.row > reply.rows.size())) {
            throw new CriteoException("checkpoint response changed before replay");
        }
        if (reply.digest == null) {
            progress.narrow();
            return;
        }
        progress.digest = reply.digest;
        page = reply;
        if (progress.row == page.rows.size()) {
            advance();
        }
    }

    private void emit(Collector<SeaTunnelRow> output, CriteoResource resource) {
        int end = Math.min(page.rows.size(), progress.row + ROWS_PER_POLL);
        while (progress.row < end && !closed) {
            Row row = page.rows.get(progress.row);
            SeaTunnelRow emitted =
                    new SeaTunnelRow(
                            new Object[] {
                                resource.key, row.id, row.reportDate, row.record.toString()
                            });
            emitted.setTableId(TablePath.DEFAULT.getFullName());
            output.collect(emitted);
            ++progress.row;
        }
        if (progress.row == page.rows.size()) {
            advance();
        }
    }

    private void advance() {
        progress.advance(config);
        page = null;
    }

    private void commit(Collector<SeaTunnelRow> output, Runnable action) {
        synchronized (output.getCheckpointLock()) {
            synchronized (checkpoint) {
                if (!closed) {
                    action.run();
                }
            }
        }
    }

    /**
     * Gives the engine regular polling opportunities during a bounded provider read.
     *
     * <p>The same future carries the request until its logical deadline or cancellation.
     */
    private Page awaitRead(CriteoResource resource, LocalDate from, LocalDate through)
            throws Exception {
        Future<Page> task;
        synchronized (lifecycle) {
            if (closed) {
                return null;
            }
            if (pending == null) {
                deadline = http.deadline();
                long readDeadline = deadline;
                pending = executor.submit(() -> api.read(resource, from, through, readDeadline));
            }
            task = pending;
        }
        try {
            Page reply = task.get(5, TimeUnit.MILLISECONDS);
            synchronized (lifecycle) {
                pending = null;
                return closed ? null : reply;
            }
        } catch (TimeoutException ex) {
            if (!closed && deadline - System.nanoTime() <= 0) {
                synchronized (lifecycle) {
                    abortWorker();
                }
                throw new CriteoException("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw new CriteoException("provider read was canceled");
        } catch (ExecutionException ex) {
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof CriteoException) {
                throw (CriteoException) ex.getCause();
            }
            throw new CriteoException("provider read failed");
        }
    }

    /**
     * Captures the next row and report window without retaining access tokens or response data.
     *
     * <p>A detached split can be serialized after the poll thread advances.
     */
    @Override
    public List<CriteoSplit> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return progress == null ? List.of() : List.of(progress.copy());
        }
    }

    /**
     * Checks scope and positions before recovering the single active scan.
     *
     * <p>Other subtasks finish when the coordinator signals that their assignments are empty.
     */
    @Override
    public void addSplits(List<CriteoSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new CriteoException("invalid checkpoint split assignment");
            }
            CriteoSplit split = splits.get(0);
            split.validate(config);
            progress = split.copy();
        }
    }

    @Override
    public void handleNoMoreSplits() {
        synchronized (checkpoint) {
            noMoreSplits = true;
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Closes the active socket and prevents subsequent provider responses from being published.
     *
     * <p>Cancellation remains effective when it precedes reader initialization.
     */
    @Override
    public void cancel() {
        synchronized (lifecycle) {
            closed = true;
            abortWorker();
        }
    }

    private void abortWorker() {
        if (http != null) {
            http.close();
        }
        if (pending != null) {
            pending.cancel(true);
        }
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @Override
    public void close() {
        cancel();
    }
}
