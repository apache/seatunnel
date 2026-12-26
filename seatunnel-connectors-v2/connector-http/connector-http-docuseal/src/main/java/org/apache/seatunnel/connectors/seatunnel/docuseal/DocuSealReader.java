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
package org.apache.seatunnel.connectors.seatunnel.docuseal;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.docuseal.DocuSealApi.Page;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Reads and publishes one DocuSeal page at a time, with cancellable network work.
 *
 * <p>Partial pages retain a complete digest and an exact emitted row position in checkpoints.
 */
final class DocuSealReader implements SourceReader<SeaTunnelRow, DocuSealSplit> {
    private static final int ROWS_PER_POLL = 32;

    private final DocuSealConfig config;
    private final Context context;
    // The engine can snapshot independently of the network worker.
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private DocuSealSplit progress;
    private Page page;

    private DocuSealHttp http;
    private DocuSealApi api;
    private ExecutorService executor;
    private Future<Page> pending;
    private long deadline;

    DocuSealReader(DocuSealConfig config, Context context) {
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
                http = new DocuSealHttp(config);
                api = new DocuSealApi(config, http);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "docuseal-source");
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
        DocuSealSplit request = null;
        boolean finished;
        synchronized (checkpoint) {
            if (closed || signaled) {
                return;
            }
            finished =
                    progress == null
                            ? noMoreSplits
                            : progress.resourceIndex == config.resources.size();
            if (finished) {
                signaled = true;
            } else if (progress == null) {
                return;
            } else if (page == null) {
                request = progress.copy();
            }
        }
        if (finished) {
            context.signalNoMoreElement();
            return;
        }
        Page loaded = request == null ? null : awaitPage(request);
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
                        throw new DocuSealException("checkpoint page changed before replay");
                    }
                    page = loaded;
                }
                publish(output);
            }
        }
    }

    private Page awaitPage(DocuSealSplit position) throws Exception {
        Future<Page> task;
        synchronized (lifecycle) {
            if (closed) {
                return null;
            }
            if (pending == null) {
                deadline = http.deadline();
                long expires = deadline;
                pending = executor.submit(() -> api.read(position, expires));
            }
            task = pending;
        }
        try {
            Page result = task.get(5, TimeUnit.MILLISECONDS);
            synchronized (lifecycle) {
                pending = null;
                return closed ? null : result;
            }
        } catch (TimeoutException ex) {
            if (!closed && deadline - System.nanoTime() <= 0) {
                cancel();
                throw new DocuSealException("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (InterruptedException ex) {
            cancel();
            throw ex;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw new DocuSealException("provider read was canceled");
        } catch (ExecutionException ex) {
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof DocuSealException) {
                throw (DocuSealException) ex.getCause();
            }
            throw new DocuSealException("provider read failed");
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
        if (page.next != null) {
            progress.afterId = page.next;
            progress.direction = page.direction;
            ++progress.pageCount;
        } else {
            ++progress.resourceIndex;
            progress.afterId = null;
            progress.direction = 0;
            progress.pageCount = 0;
        }
        progress.row = 0;
        progress.digest = null;
        page = null;
    }

    /**
     * Captures a copy of the exact published progress without retaining provider rows.
     *
     * <p>Empty snapshots are valid before assignment and for idle readers.
     */
    @Override
    public List<DocuSealSplit> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return progress == null ? List.of() : List.of(progress.copy());
        }
    }

    /**
     * Assigns or restores the single scan within the original tenant and token scope.
     *
     * <p>Terminal restoration is recognized before submitting any network work.
     */
    @Override
    public void addSplits(List<DocuSealSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new DocuSealException("invalid checkpoint split assignment");
            }
            DocuSealSplit split = splits.get(0);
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
