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

package org.apache.seatunnel.connectors.seatunnel.coda;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.coda.CodaJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.coda.CodaJson.Item;
import org.apache.seatunnel.connectors.seatunnel.coda.CodaJson.Page;
import org.apache.seatunnel.connectors.seatunnel.coda.CodaSource.Position;
import org.apache.seatunnel.connectors.seatunnel.coda.CodaSource.Split;

import java.io.IOException;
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
 * Reads one selected collection with a depth-first traversal of any required parent pages.
 *
 * <p>HTTPS and complete page validation are asynchronous. Publication and raw-row progress share
 * the engine checkpoint lock.
 */
final class CodaReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final CodaConfig config;
    private final Context context;
    private final String table;
    private final CodaHttp http;
    private final List<CodaResource> resources;
    private final List<Frame> path = new ArrayList<>();
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    action -> {
                        Thread thread = new Thread(action, "seatunnel-coda-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMoreSplits;
    private boolean assigned;
    private boolean finished;
    private boolean eof;
    private int pages;

    CodaReader(CodaConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        resources = config.resource.traversal();
        http = new CodaHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Publishes one bounded chunk and commits its raw positions under the same checkpoint lock.
     *
     * <p>Terminal assignments and exhausted workers without a split require no provider traffic.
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
                                    "Coda resource "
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
        String doc = null;
        String child = null;
        for (int depth = 0; depth < resources.size(); depth++) {
            CodaResource resource = resources.get(depth);
            Frame frame = path.get(depth);
            boolean selected = depth == resources.size() - 1;
            String scopePath = resource.path(doc, child);
            if (!load(frame, resource, scopePath, selected)) {
                return;
            }
            if (selected) {
                publish(frame, doc, child, collector);
            }
            if (frame.rawOffset == frame.loaded.items.size()) {
                if (path.size() != depth + 1) {
                    throw CodaJson.failure("checkpointed ancestor row no longer resolves");
                }
                advance(frame);
                return;
            }
            if (selected) {
                return;
            }
            String parentId = frame.loaded.items.get(frame.rawOffset).id;
            if (depth == 0) {
                doc = parentId;
            } else {
                child = parentId;
            }
            if (path.size() == depth + 1) {
                path.add(new Frame(new Position()));
            }
        }
    }

    private void publish(Frame frame, String doc, String child, Collector<SeaTunnelRow> collector) {
        String tableId = config.resource == CodaResource.ROWS ? child : null;
        String pageId = config.resource == CodaResource.CONTENT ? child : null;
        int end = Math.min(frame.loaded.items.size(), frame.rawOffset + ROWS_PER_POLL);
        while (frame.rawOffset < end && !closed.get()) {
            Item item = frame.loaded.items.get(frame.rawOffset);
            SeaTunnelRow row =
                    new SeaTunnelRow(new Object[] {item.id, doc, tableId, pageId, item.data});
            row.setTableId(table);
            collector.collect(row);
            frame.rawOffset++;
        }
    }

    private void advance(Frame frame) {
        if (frame.loaded.token != null) {
            frame.token = frame.loaded.token;
            frame.seen.add(tokenDigest(frame.token));
            frame.rawOffset = 0;
            frame.digest = null;
            frame.loaded = null;
            return;
        }
        path.remove(path.size() - 1);
        if (path.isEmpty()) {
            finished = true;
            pages = 0;
        } else {
            path.get(path.size() - 1).rawOffset++;
        }
    }

    /**
     * Starts or observes the one active request without blocking checkpoints.
     *
     * <p>Saved pages are re-fetched and checked before their parent identities or raw offsets can
     * be used. A replayed page does not consume its budget twice.
     */
    private boolean load(Frame frame, CodaResource resource, String scopePath, boolean selected)
            throws Failure {
        if (frame.loaded != null) {
            return true;
        }
        if (pending == null) {
            if (frame.digest == null && pages >= config.maxPages) {
                throw CodaJson.failure("max_pages exhausted before reaching end of input");
            }
            String target = resource.target(scopePath, frame.token, config);
            try {
                pending =
                        worker.submit(
                                () ->
                                        CodaJson.page(
                                                http.fetch(target), resource, scopePath, selected));
            } catch (RejectedExecutionException ignored) {
                throw CodaJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page page = result(pending);
        pending = null;
        if (frame.rawOffset > page.items.size()
                || frame.digest != null && !frame.digest.equals(page.digest)) {
            throw CodaJson.failure("checkpointed page contents changed before replay");
        }
        if (page.token != null && frame.seen.contains(tokenDigest(page.token))) {
            throw CodaJson.failure("provider repeated a page token in the current collection");
        }
        if (frame.digest == null) {
            pages++;
            frame.digest = page.digest;
        }
        frame.loaded = page;
        return true;
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw CodaJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw CodaJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw CodaJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures active path positions without embedding provider records or credentials.
     *
     * <p>An unfinished request does not advance its position.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            if (!assigned) {
                return List.of();
            }
            List<Position> positions = new ArrayList<>(path.size());
            for (Frame frame : path) {
                positions.add(frame.position());
            }
            return List.of(new Split(config.scope, pages, positions, finished));
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // HTTP reads have no external acknowledgment; snapshotState carries progress.
    }

    /**
     * Validates the assigned checkpoint scope before any provider requests can begin.
     *
     * <p>Ancestor and leaf page fingerprints are checked again before their positions are used.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (assigned || splits.size() != 1) {
                throw new IllegalArgumentException("Coda source: expected one traversal split");
            }
            Split split = splits.get(0);
            validate(config, split);
            pages = split.pages;
            for (Position position : split.path) {
                path.add(new Frame(position));
            }
            finished = split.finished;
            assigned = true;
        }
    }

    /**
     * Rejects positions that cannot be reached by this resource traversal.
     *
     * <p>For a nested path, each active ancestor must already refer to a counted page.
     */
    static void validate(CodaConfig config, Split split) {
        List<CodaResource> resources = config.resource.traversal();
        if (split == null
                || !config.scope.equals(split.scope)
                || split.path == null
                || split.pages < 0
                || split.pages > config.maxPages
                || split.finished && (!split.path.isEmpty() || split.pages != 0)
                || !split.finished
                        && (split.path.isEmpty() || split.path.size() > resources.size())) {
            throw invalidState();
        }
        int requiredPages = 0;
        for (int depth = 0; depth < split.path.size(); depth++) {
            Position position = split.path.get(depth);
            if (!validPosition(position, resources.get(depth), split.pages)
                    || depth + 1 < split.path.size() && position.digest == null) {
                throw invalidState();
            }
            requiredPages += position.seen.size() + (position.digest == null ? 0 : 1);
            if (requiredPages > split.pages) {
                throw invalidState();
            }
        }
        if (!split.finished) {
            Position root = split.path.get(0);
            // Only nested reads can have accepted pages from child scopes that already ended.
            if ((resources.size() == 1 || root.token == null && root.digest == null)
                    && requiredPages != split.pages) {
                throw invalidState();
            }
        }
    }

    private static boolean validPosition(Position position, CodaResource resource, int pages) {
        if (position == null
                || position.seen == null
                || position.seen.size() > pages
                || position.rawOffset < 0
                || position.rawOffset > CodaJson.MAX_PAGE_ROWS
                || (position.digest == null
                        ? position.rawOffset != 0
                        : !isDigest(position.digest))) {
            return false;
        }
        if (position.token == null) {
            return position.seen.isEmpty();
        }
        return resource != CodaResource.CATEGORIES
                && CodaJson.validToken(position.token)
                && !position.seen.isEmpty()
                && tokenDigest(position.token).equals(position.seen.get(position.seen.size() - 1))
                && position.seen.stream().allMatch(CodaReader::isDigest)
                && new HashSet<>(position.seen).size() == position.seen.size();
    }

    private static IllegalArgumentException invalidState() {
        return new IllegalArgumentException(
                "Coda source: checkpoint scope or page position is invalid");
    }

    private static boolean isDigest(String value) {
        return value != null && DIGEST.matcher(value).matches();
    }

    private static String tokenDigest(String token) {
        return CodaJson.fingerprint(List.of(token));
    }

    /**
     * Marks coordinator exhaustion so unassigned workers can terminate on their next poll.
     *
     * <p>Assigned workers still finish their own traversal.
     */
    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    /**
     * Stops requests and interruptible waits without taking an engine checkpoint lock.
     *
     * <p>Closing transport interrupts a stalled TLS or HTTP response.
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

    /**
     * Keeps the mutable state of one active collection page.
     *
     * <p>Cursor history is scoped to the frame and discarded when its collection is complete.
     */
    private static final class Frame {
        private final Set<String> seen;
        private String token;
        private int rawOffset;
        private String digest;
        private Page loaded;

        Frame(Position position) {
            token = position.token;
            rawOffset = position.rawOffset;
            digest = position.digest;
            seen = new LinkedHashSet<>(position.seen);
        }

        Position position() {
            return new Position(token, rawOffset, digest, new ArrayList<>(seen));
        }
    }
}
