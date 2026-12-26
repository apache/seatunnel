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
package org.apache.seatunnel.connectors.seatunnel.curve;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Fetches and publishes one complete Curve record under the engine checkpoint lock.
 *
 * <p>The worker can be canceled while the complete HTTP document is still being read.
 */
final class CurveReader implements SourceReader<SeaTunnelRow, CurveSplit> {
    private final CurveConfig config;
    private final Context context;
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private CurveSplit progress;

    private CurveHttp http;
    private ExecutorService executor;
    private Future<String> pending;
    private long deadline;

    CurveReader(CurveConfig config, Context context) {
        this.config = config;
        this.context = context;
    }

    /**
     * Prepares the source context and worker without contacting the provider.
     *
     * <p>Only the active subtask creates a reader-local transport.
     */
    @Override
    public void open() {
        synchronized (lifecycle) {
            if (!closed && executor == null && context.getIndexOfSubtask() == 0) {
                http = new CurveHttp(config);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "curve-source");
                                    thread.setDaemon(true);
                                    return thread;
                                });
            }
        }
    }

    /**
     * Waits briefly for a fully parsed aggregate, then publishes the row and terminal marker.
     *
     * <p>A savepoint taken during the read records a pending position.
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
        String record = awaitAggregate();
        if (record == null) {
            return;
        }
        synchronized (output.getCheckpointLock()) {
            synchronized (checkpoint) {
                if (!closed) {
                    SeaTunnelRow row =
                            new SeaTunnelRow(
                                    new Object[] {CurveConfig.PROTOCOL, CurveConfig.CHAIN, record});
                    row.setTableId(TablePath.DEFAULT.getFullName());
                    output.collect(row);
                    progress.complete();
                }
            }
        }
    }

    private String awaitAggregate() throws Exception {
        Future<String> task;
        synchronized (lifecycle) {
            if (closed) {
                return null;
            }
            if (pending == null) {
                deadline = http.deadline();
                long expires = deadline;
                pending = executor.submit(() -> http.request(expires));
            }
            task = pending;
        }
        try {
            String result = task.get(5, TimeUnit.MILLISECONDS);
            synchronized (lifecycle) {
                pending = null;
                return closed ? null : result;
            }
        } catch (TimeoutException ex) {
            if (!closed && deadline - System.nanoTime() <= 0) {
                synchronized (lifecycle) {
                    abortWorker();
                }
                throw new CurveException("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw new CurveException("provider read was canceled");
        } catch (ExecutionException ex) {
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof CurveException) {
                throw (CurveException) ex.getCause();
            }
            throw new CurveException("provider read failed");
        }
    }

    /**
     * Saves a copy of the pending or completed state for the aggregate.
     *
     * <p>The original response remains owned by the active reader.
     */
    @Override
    public List<CurveSplit> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return progress == null ? List.of() : List.of(progress.copy());
        }
    }

    /**
     * Recovers the single aggregate under the same endpoint and credential scope.
     *
     * <p>A restored terminal position can finish before making any HTTPS request.
     */
    @Override
    public void addSplits(List<CurveSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new CurveException("invalid checkpoint split assignment");
            }
            CurveSplit split = splits.get(0);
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
     * Stops the HTTPS worker and releases its socket.
     *
     * <p>Cancellation prevents a completed response from being collected during shutdown.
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
