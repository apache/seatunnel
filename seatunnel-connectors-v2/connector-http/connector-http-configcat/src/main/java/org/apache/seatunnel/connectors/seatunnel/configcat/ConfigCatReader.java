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

package org.apache.seatunnel.connectors.seatunnel.configcat;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatConfig.Resource;
import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatJson.Item;
import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatJson.Page;
import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSource.Position;
import org.apache.seatunnel.connectors.seatunnel.configcat.ConfigCatSource.Split;

import java.io.IOException;
import java.util.ArrayList;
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
 * Reads one ConfigCat collection or walks the inventory that owns a child collection.
 *
 * <p>List requests and validation are asynchronous. Publication and its raw offsets are atomic with
 * respect to the engine checkpoint lock.
 */
final class ConfigCatReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final ConfigCatConfig config;
    private final Context context;
    private final String table;
    private final ConfigCatHttp http;
    private final List<Frame> path = new ArrayList<>(2);
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-configcat-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMoreSplits;
    private boolean assigned;
    private boolean finished;
    private boolean eof;
    private int collections;

    ConfigCatReader(ConfigCatConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new ConfigCatHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Publishes one bounded row chunk and its matching raw positions under the checkpoint lock.
     *
     * <p>Terminal and exhausted unassigned readers require no HTTPS traffic.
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
                    } catch (Failure failure) {
                        if (!closed.get()) {
                            throw new IOException(
                                    "ConfigCat resource "
                                            + config.resource.id
                                            + ": "
                                            + failure.getMessage());
                        }
                    }
                }
            }
        }
    }

    private void poll(Collector<SeaTunnelRow> collector) throws Failure {
        Resource resource = config.resource;
        Frame root = path.get(0);
        if (resource.parent == null) {
            if (load(root, resource, null, true) && publish(root, null, collector)) {
                finish();
            }
            return;
        }
        if (!load(root, resource.parent, null, false)) {
            return;
        }
        if (root.rawOffset == root.loaded.rows.size()) {
            if (path.size() != 1) {
                throw ConfigCatJson.failure("checkpointed parent row no longer resolves");
            }
            finish();
            return;
        }
        String parentId = root.loaded.rows.get(root.rawOffset).id;
        if (path.size() == 1) {
            path.add(new Frame(new Position()));
        }
        Frame child = path.get(1);
        if (load(child, resource, parentId, true) && publish(child, parentId, collector)) {
            path.remove(1);
            root.rawOffset++;
        }
    }

    private boolean publish(Frame frame, String parentId, Collector<SeaTunnelRow> collector) {
        int end = Math.min(frame.loaded.rows.size(), frame.rawOffset + ROWS_PER_POLL);
        while (frame.rawOffset < end && !closed.get()) {
            Item item = frame.loaded.rows.get(frame.rawOffset);
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {item.id, parentId, item.data});
            row.setTableId(table);
            collector.collect(row);
            frame.rawOffset++;
        }
        return frame.rawOffset == frame.loaded.rows.size();
    }

    private void finish() {
        finished = true;
        collections = 0;
        path.clear();
    }

    /**
     * Starts or adopts one completely validated list without waiting on unfinished network work.
     *
     * <p>Replaying a counted response verifies its digest without charging another collection.
     */
    private boolean load(Frame frame, Resource resource, String parentId, boolean selected)
            throws Failure {
        if (frame.loaded != null) {
            return true;
        }
        if (pending == null) {
            if (frame.digest == null && collections >= config.maxCollections) {
                throw ConfigCatJson.failure(
                        "max_collections exhausted before reaching end of input");
            }
            String target = resource.target(parentId);
            try {
                pending =
                        worker.submit(
                                () -> ConfigCatJson.page(http.fetch(target), resource, selected));
            } catch (RejectedExecutionException ignored) {
                throw ConfigCatJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page page = result(pending);
        pending = null;
        if (frame.rawOffset > page.rows.size()
                || frame.digest != null && !frame.digest.equals(page.digest)) {
            throw ConfigCatJson.failure("checkpointed list contents changed before replay");
        }
        if (frame.digest == null) {
            frame.digest = page.digest;
            collections++;
        }
        frame.loaded = page;
        return true;
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw ConfigCatJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw ConfigCatJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw ConfigCatJson.failure("retrieval worker failed");
        }
    }

    /**
     * Records the scoped parent or child raw positions without provider rows or credentials.
     *
     * <p>Unfinished network work has not changed the available checkpoint position.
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
            return List.of(new Split(config.scope, collections, positions, finished));
        }
    }

    /** Read progress is captured in the split. There is no external offset to commit. */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Checks topology and scope before an assignment can cause provider traffic.
     *
     * <p>Its saved ancestors are independently revalidated before child paths are derived.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (assigned || splits.size() != 1) {
                throw new IllegalArgumentException(
                        "ConfigCat source: expected one traversal split");
            }
            Split split = splits.get(0);
            validate(config, split);
            collections = split.collections;
            path.clear();
            for (Position position : split.path) {
                path.add(new Frame(position));
            }
            finished = split.finished;
            assigned = true;
        }
    }

    /**
     * Rejects positions that are outside this resource's possible walk.
     *
     * <p>A hidden parent must already be counted before its child can be pending.
     */
    static void validate(ConfigCatConfig config, Split split) {
        boolean nested = config.resource.parent != null;
        if (split == null
                || !config.scope.equals(split.scope)
                || split.path == null
                || split.collections < 0
                || split.collections > config.maxCollections
                || split.finished && (!split.path.isEmpty() || split.collections != 0)
                || !split.finished
                        && (split.path.isEmpty() || split.path.size() > (nested ? 2 : 1))) {
            throw invalidState();
        }
        if (split.finished) {
            return;
        }
        int counted = 0;
        for (int i = 0; i < split.path.size(); i++) {
            Position position = split.path.get(i);
            if (position == null
                    || position.rawOffset < 0
                    || position.rawOffset > ConfigCatJson.MAX_COLLECTION_ITEMS
                    || (position.digest == null
                            ? position.rawOffset != 0 || i < split.path.size() - 1
                            : !DIGEST.matcher(position.digest).matches())) {
                throw invalidState();
            }
            if (position.digest != null) {
                counted++;
            }
        }
        // Each completed parent offset corresponds to exactly one accepted child list.
        int completedChildren = nested ? split.path.get(0).rawOffset : 0;
        if (counted + completedChildren != split.collections) {
            throw invalidState();
        }
    }

    private static IllegalArgumentException invalidState() {
        return new IllegalArgumentException(
                "ConfigCat source: checkpoint scope or list position is invalid");
    }

    /**
     * Signals that no additional assignment can arrive.
     *
     * <p>An already assigned reader still completes its own traversal.
     */
    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    /**
     * Cancels active HTTPS and wakes retry waits without acquiring a checkpoint lock.
     *
     * <p>An interrupted list cannot become an accepted page.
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
     * Keeps an active list's raw position and transient page.
     *
     * <p>Only the offset and digest enter the split.
     */
    private static final class Frame {
        private int rawOffset;
        private String digest;
        private Page loaded;

        Frame(Position position) {
            rawOffset = position.rawOffset;
            digest = position.digest;
        }

        Position position() {
            return new Position(rawOffset, digest);
        }
    }
}
