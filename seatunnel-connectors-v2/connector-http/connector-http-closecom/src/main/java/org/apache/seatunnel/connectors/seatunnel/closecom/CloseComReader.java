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

package org.apache.seatunnel.connectors.seatunnel.closecom;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComJson.Page;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComJson.Record;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComResource.Paging;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSource.Position;
import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComSource.Split;

import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

/**
 * Fetches and validates a page outside the engine lock, then publishes bounded raw-row chunks.
 *
 * <p>Checkpoint state includes the consumed raw offset, so filtered rows and short provider pages
 * cannot shift pagination on restore.
 */
final class CloseComReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");
    private final CloseComConfig config;
    private final Context context;
    private final String table;
    private final CloseComHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    action -> {
                        Thread thread = new Thread(action, "seatunnel-closecom-reader");
                        thread.setDaemon(true);
                        return thread;
                    });
    private final Set<String> seen = new LinkedHashSet<>();

    private volatile Future<Page> pending;
    private volatile boolean noMoreSplits;
    private boolean assigned;
    private boolean finished;
    private boolean eof;
    private int pages;
    private Instant ceiling;
    private Page loaded;
    private long skip;
    private String cursor;
    private int rawOffset;
    private String digest;
    private String previous;

    CloseComReader(CloseComConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new CloseComHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Publishes rows and updates the corresponding offset under the same checkpoint lock.
     *
     * <p>Restored terminal or unassigned exhausted readers report completion without fetching.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws IOException {
        synchronized (collector.getCheckpointLock()) {
            synchronized (progress) {
                if (closed.get() || eof) {
                    return;
                }
                if (finished || !assigned && noMoreSplits) {
                    eof = true;
                    context.signalNoMoreElement();
                    return;
                }
                if (assigned) {
                    try {
                        poll(collector);
                    } catch (Failure error) {
                        if (!closed.get()) {
                            throw new IOException(
                                    "Close.com resource "
                                            + config.resource.id
                                            + ": "
                                            + error.getMessage());
                        }
                    }
                }
            }
        }
    }

    private void poll(Collector<SeaTunnelRow> collector) throws Failure {
        if (config.lower != null && ceiling == null) {
            ceiling = config.end == null ? Instant.now() : config.end;
            if (ceiling.isBefore(config.lower)) {
                finish();
                return;
            }
        }
        if (!load()) {
            return;
        }
        int end = Math.min(loaded.rows.size(), rawOffset + ROWS_PER_POLL);
        while (rawOffset < end && !closed.get()) {
            Record record = loaded.rows.get(rawOffset);
            if (record != null) {
                SeaTunnelRow row =
                        new SeaTunnelRow(new Object[] {record.id, record.cursor, record.data});
                row.setTableId(table);
                collector.collect(row);
            }
            rawOffset++;
        }
        if (rawOffset == loaded.rows.size()) {
            advance();
        }
    }

    private void advance() {
        if (loaded.nextSkip < 0 && loaded.nextCursor == null) {
            finish();
            return;
        }
        if (loaded.nextCursor != null) {
            cursor = loaded.nextCursor;
            seen.add(cursorDigest(cursor));
        } else {
            skip = loaded.nextSkip;
            previous = loaded.content;
        }
        rawOffset = 0;
        digest = null;
        loaded = null;
    }

    private void finish() {
        finished = true;
        pages = 0;
        ceiling = null;
        loaded = null;
        skip = 0;
        cursor = null;
        rawOffset = 0;
        digest = null;
        previous = null;
        seen.clear();
    }

    /**
     * Starts a request or takes a fully validated page without awaiting unfinished network work.
     *
     * <p>Restored accepted pages are re-fetched for digest validation without being counted twice.
     */
    private boolean load() throws Failure {
        if (loaded != null) {
            return true;
        }
        if (pending == null) {
            if (digest == null && pages >= config.maxPages) {
                throw CloseComJson.failure("max_pages exhausted before reaching end of input");
            }
            long pageSkip = skip;
            String pageCursor = cursor;
            Instant upper = ceiling;
            try {
                pending =
                        worker.submit(
                                () ->
                                        CloseComJson.page(
                                                http.fetch(target(pageSkip, pageCursor, upper)),
                                                config,
                                                pageSkip,
                                                upper));
            } catch (RejectedExecutionException ignored) {
                throw CloseComJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page page = result(pending);
        pending = null;
        if (rawOffset > page.rows.size() || digest != null && !digest.equals(page.digest)) {
            throw CloseComJson.failure("checkpointed page contents changed before replay");
        }
        if (!page.rows.isEmpty() && page.content.equals(previous)) {
            throw CloseComJson.failure("provider repeated the preceding offset page");
        }
        if (page.nextCursor != null && seen.contains(cursorDigest(page.nextCursor))) {
            throw CloseComJson.failure("provider repeated an event cursor");
        }
        if (digest == null) {
            pages++;
            digest = page.digest;
        }
        loaded = page;
        return true;
    }

    private String target(long pageSkip, String pageCursor, Instant upper) {
        CloseComResource resource = config.resource;
        List<String> query = new ArrayList<>(6);
        if (resource.paging == Paging.OFFSET) {
            query.add("_skip=" + pageSkip);
        }
        if (resource.paging != Paging.ONCE) {
            query.add("_limit=" + config.pageSize);
        }
        if (pageCursor != null) {
            query.add("_cursor=" + encode(pageCursor));
        }
        if (resource == CloseComResource.OPPORTUNITIES) {
            query.add("_order_by=date_updated");
        }
        if (resource.type != null && resource.paging == Paging.OFFSET) {
            query.add("_type=" + resource.type);
            query.add("_order_by=date_created");
        }
        if (config.lower != null && resource.window.serverFilter(pageCursor)) {
            query.add(resource.window.field + "__gt=" + encode(config.lower.toString()));
            query.add(resource.window.field + "__lte=" + encode(upper.toString()));
        }
        return query.isEmpty() ? resource.path : resource.path + "?" + String.join("&", query);
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8)
                .replace("+", "%20")
                .replace("*", "%2A")
                .replace("%7E", "~");
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw CloseComJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw CloseComJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw CloseComJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures the position and digest of any partially published page.
     *
     * <p>A response still in flight has not advanced the position.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            if (!assigned) {
                return List.of();
            }
            Position position =
                    new Position(skip, cursor, rawOffset, digest, previous, new ArrayList<>(seen));
            return List.of(new Split(config.scope, ceiling, pages, position, finished));
        }
    }

    /** Read progress is captured in the split. There is no external offset to commit. */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Accepts one traversal assignment and validates restore scope without network I/O.
     *
     * <p>Data is fetched only after the assigned reader is polled.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (assigned || splits.size() != 1) {
                throw new IllegalArgumentException(
                        "Close.com source: expected one traversal split");
            }
            Split split = splits.get(0);
            validate(config, split);
            Position position = split.position;
            ceiling = split.ceiling;
            pages = split.pages;
            skip = position.skip;
            cursor = position.cursor;
            rawOffset = position.rawOffset;
            digest = position.digest;
            previous = position.previous;
            seen.addAll(position.seen);
            finished = split.finished;
            assigned = true;
        }
    }

    /**
     * Rejects incompatible or internally inconsistent state before it can drive a request.
     *
     * <p>Saved tags identify positions only. Actual contents must still match their page digest.
     */
    static void validate(CloseComConfig config, Split split) {
        if (split == null
                || !config.scope.equals(split.scope)
                || split.pages < 0
                || split.pages > config.maxPages
                || !validPosition(config, split.position, split.pages)
                || split.ceiling != null
                        && (config.lower == null
                                || split.ceiling.isBefore(config.lower)
                                || config.end != null && !config.end.equals(split.ceiling))
                || config.lower != null && split.pages > 0 && split.ceiling == null
                || split.finished
                        && (!split.position.empty() || split.pages != 0 || split.ceiling != null)) {
            throw new IllegalArgumentException(
                    "Close.com source: checkpoint scope or page position is invalid");
        }
    }

    private static boolean validPosition(CloseComConfig config, Position position, int pages) {
        int limit =
                config.resource.paging == Paging.ONCE
                        ? CloseComJson.MAX_UNPAGED_ROWS
                        : config.pageSize;
        if (position == null
                || position.seen == null
                || position.skip < 0
                || position.skip > config.resource.maxSkip
                || position.rawOffset < 0
                || position.rawOffset > limit
                || (position.digest == null
                        ? position.rawOffset != 0
                        : !isDigest(position.digest))) {
            return false;
        }
        int current = position.digest == null ? 0 : 1;
        if (config.resource.paging == Paging.CURSOR) {
            List<String> accepted = position.seen;
            return position.skip == 0
                    && position.previous == null
                    && accepted.size() + current == pages
                    && (position.cursor == null
                            ? accepted.isEmpty()
                            : !accepted.isEmpty()
                                    && CloseComJson.validCursor(position.cursor)
                                    && cursorDigest(position.cursor)
                                            .equals(accepted.get(accepted.size() - 1)))
                    && accepted.stream().allMatch(CloseComReader::isDigest)
                    && new HashSet<>(accepted).size() == accepted.size();
        }
        return position.cursor == null
                && position.seen.isEmpty()
                && (position.skip == 0
                        ? position.previous == null && pages == current
                        : isDigest(position.previous) && pages > current);
    }

    private static boolean isDigest(String value) {
        return value != null && DIGEST.matcher(value).matches();
    }

    private static String cursorDigest(String token) {
        return CloseComJson.fingerprint(List.of(token));
    }

    /**
     * Records coordinator exhaustion for an unassigned worker.
     *
     * <p>An assigned worker continues until it consumes its own traversal.
     */
    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    /**
     * Closes transport and wakes the asynchronous request without taking a checkpoint lock.
     *
     * <p>No further page can be published once cancellation is observed.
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
