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
package org.apache.seatunnel.connectors.seatunnel.dixa;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.dixa.DixaException.SizeLimit;
import org.apache.seatunnel.connectors.seatunnel.dixa.DixaHttp.Window;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Reads and publishes one Dixa export window at a time, with cancellable network work.
 *
 * <p>Partial pages retain a complete digest and an exact emitted row position in checkpoints.
 */
final class DixaReader implements SourceReader<SeaTunnelRow, DixaSplit>, AutoCloseable {
    private static final int ROWS_PER_POLL = 32;

    private final DixaConfig config;
    private final Context context;
    // The engine can snapshot independently of the network worker.
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private DixaSplit progress;
    private Window page;

    private DixaHttp http;
    private ExecutorService executor;
    private Future<Window> pending;
    private long deadline;

    DixaReader(DixaConfig config, Context context) {
        this.config = config;
        this.context = context;
    }

    /**
     * Initializes the active subtask's transport without starting a provider request.
     *
     * <p>Idle and canceled readers can finish without allocating a network worker.
     */
    @Override
    public void open() {
        synchronized (lifecycle) {
            if (!closed && executor == null && context.getIndexOfSubtask() == 0) {
                http = new DixaHttp(config);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "dixa-source");
                                    thread.setDaemon(true);
                                    return thread;
                                });
            }
        }
    }

    /**
     * Publishes a bounded chunk and advances its state under the collector checkpoint lock.
     *
     * <p>Network waits happen without holding either checkpoint lock.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        DixaSplit request = null;
        boolean finished;
        synchronized (checkpoint) {
            if (closed || signaled) {
                return;
            }
            finished = progress == null ? noMoreSplits : progress.from == progress.scanEnd;
            if (finished) {
                signaled = true;
            } else if (progress == null) {
                return;
            } else if (page == null) {
                if (progress.windowsRead >= config.maxWindows) {
                    throw new DixaException("scan exceeded max_windows");
                }
                request = progress.copy();
            }
        }
        if (finished) {
            context.signalNoMoreElement();
            return;
        }
        Window loaded;
        try {
            loaded = request == null ? null : awaitPage(request);
        } catch (SizeLimit oversized) {
            synchronized (output.getCheckpointLock()) {
                synchronized (checkpoint) {
                    if (!closed) {
                        progress.narrow();
                    }
                }
            }
            return;
        }
        if (request != null && loaded == null) {
            return;
        }
        synchronized (output.getCheckpointLock()) {
            synchronized (checkpoint) {
                if (closed) {
                    return;
                }
                if (loaded != null) {
                    if (progress.row > 0
                            && (!loaded.digest.equals(progress.digest)
                                    || progress.row >= loaded.rows.size())) {
                        throw new DixaException("checkpoint window changed before replay");
                    }
                    page = loaded;
                }
                publish(output);
            }
        }
    }

    private Window awaitPage(DixaSplit position) throws Exception {
        Future<Window> task;
        synchronized (lifecycle) {
            if (closed) {
                return null;
            }
            if (pending == null) {
                deadline = http.deadline();
                long expires = deadline;
                pending = executor.submit(() -> http.request(position, expires));
            }
            task = pending;
        }
        try {
            Window result = task.get(5, TimeUnit.MILLISECONDS);
            synchronized (lifecycle) {
                pending = null;
                return closed ? null : result;
            }
        } catch (TimeoutException ex) {
            if (!closed && deadline - System.nanoTime() <= 0) {
                cancel();
                throw new DixaException("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (InterruptedException ex) {
            cancel();
            throw ex;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw new DixaException("provider read was canceled");
        } catch (ExecutionException ex) {
            synchronized (lifecycle) {
                pending = null;
            }
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof DixaException) {
                throw (DixaException) ex.getCause();
            }
            throw new DixaException("provider read failed");
        }
    }

    private void publish(Collector<SeaTunnelRow> output) {
        int end = Math.min(page.rows.size(), progress.row + ROWS_PER_POLL);
        while (!closed && progress.row < end) {
            output.collect(page.rows.get(progress.row));
            ++progress.row;
            progress.digest = page.digest;
        }
        if (closed || progress.row != page.rows.size()) {
            return;
        }
        progress.advance(config);
        page = null;
    }

    /**
     * Captures a copy of the exact published progress without retaining provider rows.
     *
     * <p>Empty snapshots are valid before assignment and for idle readers.
     */
    @Override
    public List<DixaSplit> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return progress == null ? List.of() : List.of(progress.copy());
        }
    }

    /**
     * Assigns or restores the single scan within the original date and token scope.
     *
     * <p>Terminal restoration is recognized before submitting any network work.
     */
    @Override
    public void addSplits(List<DixaSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new DixaException("invalid checkpoint split assignment");
            }
            DixaSplit split = splits.get(0);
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
     * Cancels the active exchange and makes future polls quiescent.
     *
     * <p>The transport closes its socket before the pending future is interrupted.
     */
    @Override
    public void cancel() {
        synchronized (lifecycle) {
            closed = true;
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
    }

    @Override
    public void close() {
        cancel();
    }
}
