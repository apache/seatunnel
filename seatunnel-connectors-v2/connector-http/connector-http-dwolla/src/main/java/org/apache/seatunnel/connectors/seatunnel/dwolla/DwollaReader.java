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
package org.apache.seatunnel.connectors.seatunnel.dwolla;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.dwolla.DwollaApi.Page;
import org.apache.seatunnel.connectors.seatunnel.dwolla.DwollaSplit.Position;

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
 * Publishes bounded chunks from Dwolla HAL pages and customer-scoped funding pages.
 *
 * <p>Checkpoint progress includes the verified parent page before a funding-source cursor is
 * resumed.
 */
final class DwollaReader implements SourceReader<SeaTunnelRow, DwollaSplit> {
    private static final int ROWS_PER_POLL = 32;

    private final DwollaConfig config;
    private final Context context;
    // The engine can snapshot independently of the network worker.
    private final Object checkpoint = new Object();
    private final Object lifecycle = new Object();

    private volatile boolean closed;
    private boolean noMoreSplits;
    private boolean signaled;
    private DwollaSplit progress;
    private Page topPage;
    private Page childPage;

    private DwollaHttp http;
    private DwollaApi api;
    private ExecutorService executor;
    private Future<Page> pending;
    private long deadline;

    DwollaReader(DwollaConfig config, Context context) {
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
                http = new DwollaHttp(config);
                api = new DwollaApi(config, http);
                executor =
                        Executors.newSingleThreadExecutor(
                                task -> {
                                    Thread thread = new Thread(task, "dwolla-source");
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
        Read request = null;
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
            } else {
                request = nextRead();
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
                    accept(request, loaded);
                }
                if (isFunding()) {
                    publishFunding(output);
                } else if (publishRows(output, progress.top, topPage)) {
                    finishTopPage();
                }
            }
        }
    }

    private Page awaitPage(Read request) throws Exception {
        Future<Page> task;
        synchronized (lifecycle) {
            if (closed) {
                return null;
            }
            if (pending == null) {
                deadline = http.deadline();
                long expires = deadline;
                pending =
                        executor.submit(
                                () ->
                                        api.read(
                                                request.resource,
                                                request.offset,
                                                request.limit,
                                                request.pageCount,
                                                request.parent,
                                                request.parentLookup,
                                                request.end,
                                                expires));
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
                throw new DwollaException("HTTPS operation deadline exceeded");
            }
            return null;
        } catch (InterruptedException ex) {
            cancel();
            throw ex;
        } catch (CancellationException ex) {
            if (closed) {
                return null;
            }
            throw new DwollaException("provider read was canceled");
        } catch (ExecutionException ex) {
            if (closed) {
                return null;
            }
            if (ex.getCause() instanceof DwollaException) {
                throw (DwollaException) ex.getCause();
            }
            throw new DwollaException("provider read failed");
        }
    }

    private boolean isFunding() {
        return config.resources.get(progress.resourceIndex) == DwollaResource.FUNDING_SOURCES;
    }

    private Read nextRead() {
        if (topPage == null) {
            DwollaResource resource = config.resources.get(progress.resourceIndex);
            boolean parentLookup = resource == DwollaResource.FUNDING_SOURCES;
            return new Read(
                    parentLookup ? DwollaResource.CUSTOMERS : resource,
                    progress.top,
                    null,
                    parentLookup,
                    progress.end);
        }
        if (isFunding() && progress.customerId != null && childPage == null) {
            return new Read(
                    DwollaResource.FUNDING_SOURCES,
                    progress.child,
                    progress.customerId,
                    false,
                    progress.end);
        }
        return null;
    }

    /**
     * Validates readback at an existing checkpoint before publishing any row or reading a child.
     *
     * <p>An active child may have a cursor even when no row from its current page was emitted.
     */
    private void accept(Read request, Page loaded) {
        boolean child = request.resource == DwollaResource.FUNDING_SOURCES;
        Position position = child ? progress.child : progress.top;
        if (position.digest != null
                && (!loaded.digest.equals(position.digest) || position.row >= loaded.rows.size())) {
            throw new DwollaException(
                    isFunding() && !child
                            ? "checkpoint parent page changed before replay"
                            : "checkpoint page changed before replay");
        }
        if (child) {
            childPage = loaded;
        } else {
            if (progress.customerId != null
                    && !progress.customerId.equals(parentId(loaded, position.row))) {
                throw new DwollaException("checkpoint parent page changed before replay");
            }
            topPage = loaded;
        }
    }

    private boolean publishRows(Collector<SeaTunnelRow> output, Position position, Page page) {
        int end = Math.min(page.rows.size(), position.row + ROWS_PER_POLL);
        while (!closed && position.row < end) {
            output.collect(page.rows.get(position.row));
            ++position.row;
            position.digest = page.digest;
        }
        return !closed && position.row == page.rows.size();
    }

    /**
     * Advances one customer's funding sources before moving to the next customer.
     *
     * <p>The engine may checkpoint a pending child even before that child has emitted a row.
     */
    private void publishFunding(Collector<SeaTunnelRow> output) {
        if (progress.top.row == topPage.rows.size()) {
            finishTopPage();
            return;
        }
        if (progress.customerId == null) {
            if (progress.parentCount >= config.maxCustomerPartitions) {
                throw DwollaResource.FUNDING_SOURCES.failure("exceeded max_customer_partitions");
            }
            progress.customerId = parentId(topPage, progress.top.row);
            progress.top.digest = topPage.digest;
            return;
        }
        if (childPage == null || !publishRows(output, progress.child, childPage)) {
            return;
        }
        if (childPage.next != null) {
            progress.child.advance(childPage.next);
        } else {
            progress.child.clear();
            progress.customerId = null;
            ++progress.parentCount;
            ++progress.top.row;
            if (progress.top.row == topPage.rows.size()) {
                finishTopPage();
            }
        }
        childPage = null;
    }

    private static String parentId(Page page, int row) {
        return (String) page.rows.get(row).getField(1);
    }

    private void finishTopPage() {
        if (topPage.next != null) {
            progress.top.advance(topPage.next);
        } else {
            ++progress.resourceIndex;
            progress.top.clear();
            progress.parentCount = 0;
            progress.skipEmptyWindow(config);
        }
        topPage = null;
    }

    /**
     * Captures immutable request parameters while leaving checkpoint state on the reader thread.
     *
     * <p>The worker receives typed coordinates rather than mutable checkpoint state.
     */
    private static final class Read {
        final DwollaResource resource;
        final long offset;
        final int limit;
        final int pageCount;
        final String parent;
        final boolean parentLookup;
        final Instant end;

        Read(
                DwollaResource resource,
                Position position,
                String parent,
                boolean parentLookup,
                Instant end) {
            this.resource = resource;
            this.offset = position.offset;
            this.limit = position.limit;
            this.pageCount = position.pageCount;
            this.parent = parent;
            this.parentLookup = parentLookup;
            this.end = end;
        }
    }

    /**
     * Captures a copy of the exact published progress without retaining provider rows.
     *
     * <p>Empty snapshots are valid before assignment and for idle readers.
     */
    @Override
    public List<DwollaSplit> snapshotState(long checkpointId) {
        synchronized (checkpoint) {
            return progress == null ? List.of() : List.of(progress.copy());
        }
    }

    /**
     * Assigns or restores the single scan within its original application and date scope.
     *
     * <p>Terminal restoration is recognized before submitting any network work.
     */
    @Override
    public void addSplits(List<DwollaSplit> splits) {
        synchronized (checkpoint) {
            if (splits.isEmpty()) {
                return;
            }
            if (splits.size() != 1 || progress != null || context.getIndexOfSubtask() != 0) {
                throw new DwollaException("invalid checkpoint split assignment");
            }
            DwollaSplit split = splits.get(0);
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
