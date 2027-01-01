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
package org.apache.seatunnel.connectors.seatunnel.coinapi;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiApi.Page;
import org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiApi.Row;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Scans CoinAPI resource time slices and publishes verified market records.
 *
 * <p>Network work stays off the poll thread. Accepted pages and emitted rows advance under the
 * collector checkpoint lock.
 */
final class CoinApiReader implements SourceReader<SeaTunnelRow, CoinApiSplit> {
    private final CoinApiConfig config;
    private final Context context;
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();
    private Page page;

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private CoinApiSplit progress;

    // One worker owns the socket and never modifies the traversal position.
    private CoinApiHttp http;
    private CoinApiApi api;
    private ExecutorService executor;
    private Future<Page> pending;
    private long expires;

    CoinApiReader(CoinApiConfig config, Context context) {
        this.config = config;
        this.context = context;
    }

    /**
     * Prepares the HTTPS worker without contacting CoinAPI.
     *
     * <p>Only the active subtask owns transport state.
     */
    @Override
    public void open() {
        synchronized (lifecycle) {
            if (!closed && executor == null && context.getIndexOfSubtask() == 0) {
                http = new CoinApiHttp(config);
                api = new CoinApiApi(config, http);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "coinapi-source");
                                    thread.setDaemon(true);
                                    return thread;
                                });
            }
        }
    }

    /**
     * Loads a window, emits one row, or advances the time and resource position.
     *
     * <p>A restored reader checks the saved raw window before resuming its row index.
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

        CoinApiResource resource = config.resources.get(progress.resourceIndex);
        if (page == null) {
            fetch(output, resource);
            return;
        }
        commit(
                output,
                () -> {
                    if (progress.row == page.rows.size()) {
                        progress.advance(config);
                        page = null;
                        return;
                    }
                    Row row = page.rows.get(progress.row);
                    SeaTunnelRow emitted =
                            new SeaTunnelRow(
                                    new Object[] {
                                        resource.name,
                                        row.id,
                                        config.symbol,
                                        row.eventTime,
                                        row.record
                                    });
                    emitted.setTableId(TablePath.DEFAULT.getFullName());
                    output.collect(emitted);
                    ++progress.row;
                });
    }

    /**
     * Confirms a complete response or subdivides its window when the raw limit was reached.
     *
     * <p>Publication starts only after a response under the limit, and restore first checks the raw
     * fingerprint, including any bars outside the selected interval.
     */
    private void fetch(Collector<SeaTunnelRow> output, CoinApiResource resource) throws Exception {
        if (progress.digest == null && progress.windowsRead >= config.maxWindows) {
            throw resource.failure("scan exceeds max_windows_per_scan");
        }
        Page reply = awaitRead(resource, () -> api.read(resource, progress.current, expires));
        if (reply == null) {
            return;
        }
        if (progress.digest != null
                && (!progress.digest.equals(reply.digest)
                        || reply.saturated
                        || progress.row > reply.rows.size())) {
            throw resource.failure("checkpoint window changed before replay");
        }
        commit(
                output,
                () -> {
                    if (progress.digest == null) {
                        ++progress.windowsRead;
                    }
                    if (reply.saturated) {
                        progress.bisect(resource);
                        return;
                    }
                    progress.digest = reply.digest;
                    page = reply;
                });
    }

    /**
     * Lets the engine poll and checkpoint while one bounded provider request is in flight.
     *
     * <p>The reader re-enters the same stage until its request has returned or been canceled.
     */
    private Page awaitRead(CoinApiResource resource, Callable<Page> request) throws Exception {
        Future<Page> task;
        synchronized (lifecycle) {
            if (closed) {
                return null;
            }
            if (pending == null) {
                expires = http.deadline();
                pending = executor.submit(request);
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
            if (!closed && expires - System.nanoTime() <= 0) {
                synchronized (lifecycle) {
                    abortWorker();
                }
                throw resource.failure("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw resource.failure("provider read was canceled");
        } catch (ExecutionException ex) {
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof CoinApiResource.Failure) {
                throw (CoinApiResource.Failure) ex.getCause();
            }
            throw resource.failure("provider read failed");
        }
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
     * Captures the active traversal without saving response bytes or credentials.
     *
     * <p>A restore verifies the pinned page before continuing.
     */
    @Override
    public List<CoinApiSplit> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return progress == null ? List.of() : List.of(progress.copy());
        }
    }

    /**
     * Validates the recovered scope before accepting a split.
     *
     * <p>Only subtask zero receives the bounded scan split.
     */
    @Override
    public void addSplits(List<CoinApiSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new CoinApiResource.Failure("checkpoint", "invalid split assignment");
            }
            CoinApiSplit split = splits.get(0);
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
     * Cancels the network worker and closes the active socket outside the checkpoint lock.
     *
     * <p>Any in-flight reply becomes ineligible for collection.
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
