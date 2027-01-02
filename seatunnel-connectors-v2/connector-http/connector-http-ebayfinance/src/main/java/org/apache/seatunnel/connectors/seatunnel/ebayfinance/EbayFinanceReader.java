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
package org.apache.seatunnel.connectors.seatunnel.ebayfinance;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.ebayfinance.EbayFinanceApi.Page;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publishes bounded chunks from complete native seller-finance pages.
 *
 * <p>A restored page is verified before publication resumes inside its original frozen date slice.
 */
final class EbayFinanceReader implements SourceReader<SeaTunnelRow, EbayFinanceSplit> {
    private static final int ROWS_PER_POLL = 32;

    private final EbayFinanceConfig config;
    private final Context context;
    // The engine can snapshot independently of the network worker.
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private EbayFinanceSplit progress;
    private Page page;

    private EbayFinanceHttp http;
    private EbayFinanceApi api;
    private ExecutorService executor;
    private Future<Page> pending;
    private long deadline;

    EbayFinanceReader(EbayFinanceConfig config, Context context) {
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
                http = new EbayFinanceHttp(config);
                api = new EbayFinanceApi(config, http);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "ebayfinance-source");
                                    thread.setDaemon(true);
                                    return thread;
                                });
            }
        }
    }

    /**
     * Publishes a validated page chunk and advances its exact slice state under the output lock.
     *
     * <p>Pending HTTPS work never holds the engine checkpoint lock.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        EbayFinanceSplit request;
        boolean finished;
        synchronized (checkpoint) {
            if (closed || signaled) return;
            finished =
                    progress == null
                            ? noMoreSplits
                            : progress.resourceIndex == config.resources.size();
            if (finished) signaled = true;
            if (!finished && progress == null) return;
            request = finished || page != null ? null : progress.copy();
        }
        if (finished) {
            context.signalNoMoreElement();
            return;
        }
        Page loaded = request == null ? null : awaitPage(request);
        if (request != null && loaded == null) return;
        synchronized (output.getCheckpointLock()) {
            synchronized (checkpoint) {
                if (closed) return;
                if (loaded != null) {
                    if (progress.digest != null
                            && (!progress.digest.equals(loaded.digest)
                                    || progress.row >= loaded.rows.size()))
                        throw new EbayFinanceException("checkpoint page changed before replay");
                    page = loaded;
                }
                int stop = Math.min(page.rows.size(), progress.row + ROWS_PER_POLL);
                while (!closed && progress.row < stop) {
                    output.collect(page.rows.get(progress.row));
                    ++progress.row;
                    progress.digest = page.digest;
                }
                if (!closed && progress.row == page.rows.size()) finishPage();
            }
        }
    }

    private void finishPage() {
        ++progress.pageCount;
        progress.row = 0;
        progress.digest = null;
        if (page.next >= 0) progress.offset = page.next;
        else {
            progress.offset = 0;
            Instant upper = progress.sliceEnd(config);
            if (upper.isBefore(progress.end)) progress.sliceStart = upper;
            else {
                ++progress.resourceIndex;
                progress.pageCount = 0;
                progress.sliceStart = config.start;
            }
        }
        page = null;
    }

    private Page awaitPage(EbayFinanceSplit request) throws Exception {
        Future<Page> task;
        synchronized (lifecycle) {
            if (closed) {
                return null;
            }
            if (pending == null) {
                deadline = http.deadline();
                long expires = deadline;
                pending = executor.submit(() -> api.read(request, expires));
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
                throw new EbayFinanceException("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (InterruptedException ex) {
            cancel();
            throw ex;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw new EbayFinanceException("provider read was canceled");
        } catch (ExecutionException ex) {
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof EbayFinanceException) {
                throw (EbayFinanceException) ex.getCause();
            }
            throw new EbayFinanceException("provider read failed");
        }
    }

    /**
     * Captures a copy of the exact published progress without retaining provider rows.
     *
     * <p>Empty snapshots are valid before assignment and for idle readers.
     */
    @Override
    public List<EbayFinanceSplit> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return progress == null ? List.of() : List.of(progress.copy());
        }
    }

    /**
     * Assigns or restores the single scan within its original seller and date scope.
     *
     * <p>Terminal restoration is recognized before submitting any network work.
     */
    @Override
    public void addSplits(List<EbayFinanceSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new EbayFinanceException("invalid checkpoint split assignment");
            }
            EbayFinanceSplit split = splits.get(0);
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
