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

package org.apache.seatunnel.connectors.seatunnel.copper;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperJson.Item;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperJson.Page;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperSource.Cursor;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperSource.Split;
import org.apache.seatunnel.connectors.seatunnel.copper.CopperSource.Window;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/**
 * Walks a bounded, ordered Copper search and partitions filters close to the native result cap.
 *
 * <p>HTTPS runs off the engine task thread. Progress enters the checkpoint only along with accepted
 * search responses and rows.
 */
final class CopperReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final CopperConfig config;
    private final Context context;
    private final String table;
    private final CopperHttp http;
    private final Deque<Window> remaining = new ArrayDeque<>();
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-copper-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMoreSplits;
    private boolean assigned;
    private boolean eof;
    private long upper;
    private int acceptedPages;
    private Cursor cursor;
    private Page page;

    CopperReader(CopperConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new CopperHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Publishes rows and their raw offset under the checkpoint lock.
     *
     * <p>Requests in flight do not block this poll or advance the recorded position.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws IOException {
        synchronized (collector.getCheckpointLock()) {
            synchronized (progress) {
                if (closed.get() || eof) {
                    return;
                }
                if (assigned && remaining.isEmpty() || !assigned && noMoreSplits) {
                    eof = true;
                    context.signalNoMoreElement();
                    return;
                }
                if (assigned) {
                    try {
                        if (load()) {
                            publish(collector);
                        }
                    } catch (Failure failure) {
                        if (!closed.get()) {
                            throw new IOException(
                                    "Copper resource "
                                            + config.resource.id
                                            + ": "
                                            + failure.getMessage());
                        }
                    }
                }
            }
        }
    }

    /**
     * Accepts a fully validated page, or subdivides a capped window before publishing its first
     * row.
     *
     * <p>Short pages take priority over an inflated count estimate. A replayed page neither spends
     * a second page credit nor changes the already committed time window.
     */
    private boolean load() throws Failure {
        if (page != null) {
            return true;
        }
        Window window = remaining.getFirst();
        Cursor request = cursor;
        if (pending == null) {
            if (request.digest == null && acceptedPages >= config.maxPages) {
                throw CopperJson.failure("max_pages exhausted before completing the search");
            }
            try {
                pending =
                        worker.submit(
                                () -> http.fetch(window, request.page, request.previousCreated));
            } catch (RejectedExecutionException ignored) {
                throw CopperJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page fetched = result(pending);
        pending = null;
        if (request.rawOffset > fetched.rows.size()
                || request.digest != null && !request.digest.equals(fetched.digest)) {
            throw CopperJson.failure("checkpointed search page changed before replay");
        }
        if (fetched.digest.equals(request.previousDigest)) {
            throw CopperJson.failure("search repeated the previous page");
        }
        if (request.digest == null
                && request.page == 1
                && fetched.rows.size() == config.pageSize
                && fetched.total >= CopperConfig.SEARCH_LIMIT
                && window.first < window.last) {
            acceptedPages++;
            subdivide(window);
            return false;
        }
        long scanned = ((long) request.page - 1) * config.pageSize + fetched.rows.size();
        if (scanned >= CopperConfig.SEARCH_LIMIT) {
            throw CopperJson.failure(
                    window.first == window.last
                            ? "search reached the 100000-record limit within one creation second"
                            : "search reached the 100000-record limit before the window could be partitioned");
        }
        if (request.digest == null) {
            acceptedPages++;
            cursor = request.withOffset(request.rawOffset, fetched.digest);
        }
        page = fetched;
        return true;
    }

    /**
     * Isolates capped search results using inclusive intervals with no shared second.
     *
     * <p>The left window is searched first and the original upper bound remains frozen.
     */
    private void subdivide(Window original) {
        long middle = original.first + (original.last - original.first) / 2;
        remaining.removeFirst();
        remaining.addFirst(new Window(middle + 1, original.last));
        remaining.addFirst(new Window(original.first, middle));
        cursor = new Cursor();
    }

    private void publish(Collector<SeaTunnelRow> collector) {
        int offset = cursor.rawOffset;
        int end = Math.min(page.rows.size(), offset + ROWS_PER_POLL);
        while (offset < end && !closed.get()) {
            Item item = page.rows.get(offset);
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {item.id, item.created, item.data});
            row.setTableId(table);
            collector.collect(row);
            offset++;
        }
        if (offset < page.rows.size()) {
            cursor = cursor.withOffset(offset, page.digest);
            return;
        }
        if (page.rows.size() < config.pageSize) {
            remaining.removeFirst();
            cursor = remaining.isEmpty() ? null : new Cursor();
        } else {
            cursor = new Cursor(cursor.page + 1, 0, null, page.lastCreated, page.digest);
        }
        page = null;
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw CopperJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw CopperJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw CopperJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures pending intervals and the next or partially published search page.
     *
     * <p>Checkpoint state contains no provider row values or authentication headers.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            if (!assigned) {
                return List.of();
            }
            return List.of(
                    new Split(config.scope, upper, acceptedPages, List.copyOf(remaining), cursor));
        }
    }

    /** Read progress is captured in the split. There is no external offset to commit. */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Restores one ordered split after checking its scope and possible search position.
     *
     * <p>The stored ordered digest is checked again before skipping previously published rows.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (assigned || splits.size() != 1) {
                throw new IllegalArgumentException("Copper source: expected one search split");
            }
            Split split = splits.get(0);
            validate(config, split);
            upper = split.upper;
            acceptedPages = split.acceptedPages;
            remaining.addAll(split.windows);
            cursor = split.cursor;
            assigned = true;
        }
    }

    /**
     * Checks bounded checkpoint shape before any HTTPS request.
     *
     * <p>The remaining windows form one contiguous suffix inside the original frozen range.
     */
    static void validate(CopperConfig config, Split split) {
        if (split == null
                || !config.scope.equals(split.scope)
                || split.upper < config.minimumCreated
                || split.upper > CopperConfig.MAX_CREATED_SECOND
                || config.maximumCreated != null && split.upper != config.maximumCreated
                || split.acceptedPages < 0
                || split.acceptedPages > config.maxPages
                || split.windows == null
                || split.windows.size() > CopperSource.MAX_WINDOWS
                || split.windows.isEmpty() != (split.cursor == null)) {
            throw invalidState();
        }
        if (split.windows.isEmpty()) {
            return;
        }
        long previousEnd = -1;
        for (Window window : split.windows) {
            if (window == null
                    || window.first < config.minimumCreated
                    || window.last < window.first
                    || window.last > split.upper
                    || previousEnd != -1 && window.first != previousEnd + 1) {
                throw invalidState();
            }
            previousEnd = window.last;
        }
        if (previousEnd != split.upper) {
            throw invalidState();
        }

        Cursor position = split.cursor;
        Window active = split.windows.get(0);
        if (position.page < 1
                || ((long) position.page - 1) * config.pageSize >= CopperConfig.SEARCH_LIMIT
                || position.rawOffset < 0
                || position.rawOffset >= config.pageSize
                || (position.digest == null
                        ? position.rawOffset != 0
                        : !validDigest(position.digest))
                || (position.page == 1
                        ? position.previousCreated != -1 || position.previousDigest != null
                        : position.previousCreated < active.first
                                || position.previousCreated > active.last
                                || !validDigest(position.previousDigest))
                || split.acceptedPages < position.page - 1 + (position.digest == null ? 0 : 1)) {
            throw invalidState();
        }
    }

    private static boolean validDigest(String value) {
        return value != null && DIGEST.matcher(value).matches();
    }

    private static IllegalArgumentException invalidState() {
        return new IllegalArgumentException(
                "Copper source: checkpoint scope or search position is invalid");
    }

    /**
     * Records that the single traversal will never receive another split.
     *
     * <p>An assigned traversal still completes its own pending windows.
     */
    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    /**
     * Aborts the socket and cancels pending work without waiting for checkpoint publication.
     *
     * <p>A canceled search cannot become an accepted page.
     */
    @Override
    public void cancel() {
        if (closed.compareAndSet(false, true)) {
            http.close();
            Future<Page> task = pending;
            if (task != null) {
                task.cancel(true);
            }
            worker.shutdownNow();
        }
    }

    @Override
    public void close() {
        cancel();
    }
}
