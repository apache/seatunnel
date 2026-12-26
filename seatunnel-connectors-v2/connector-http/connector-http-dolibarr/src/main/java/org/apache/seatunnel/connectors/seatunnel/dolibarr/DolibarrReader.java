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

package org.apache.seatunnel.connectors.seatunnel.dolibarr;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrConfig.Resource;
import org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrJson.Item;
import org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrJson.Page;
import org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSource.Position;
import org.apache.seatunnel.connectors.seatunnel.dolibarr.DolibarrSource.Split;

import java.io.IOException;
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
 * Reads one Dolibarr resource and its required product or invoice inventory.
 *
 * <p>Network work runs outside the collector lock. Rows and raw offsets advance together.
 */
final class DolibarrReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final DolibarrConfig config;
    private final Context context;
    private final String table;
    private final DolibarrHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-dolibarr-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMore;
    private Split cursor;
    private Page parentPage;
    private Page leafPage;
    private boolean loadingParent;
    private boolean eof;

    DolibarrReader(DolibarrConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new DolibarrHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Publishes bounded chunks of already validated native records.
     *
     * <p>A restored terminal split finishes before any network task can be created.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws IOException {
        synchronized (collector.getCheckpointLock()) {
            synchronized (progress) {
                if (closed.get() || eof) {
                    return;
                }
                if ((cursor == null && noMore) || (cursor != null && cursor.finished)) {
                    eof = true;
                    context.signalNoMoreElement();
                    return;
                }
                if (cursor == null) {
                    return;
                }
                try {
                    if (load()) {
                        publish(collector);
                    }
                } catch (Failure failure) {
                    if (!closed.get()) {
                        throw new IOException(
                                "Dolibarr resource "
                                        + config.resource.id
                                        + ": "
                                        + failure.getMessage());
                    }
                }
            }
        }
    }

    private boolean load() throws Failure {
        if (leafPage != null) {
            return true;
        }
        if (pending == null) {
            loadingParent = config.resource.parent != null && parentPage == null;
            Position position = loadingParent ? cursor.parent : cursor.leaf;
            if (position.digest == null && cursor.pages >= config.maxPages) {
                throw DolibarrJson.failure("max_pages exhausted before completing the resource");
            }
            Item parentItem =
                    parentPage == null ? null : parentPage.items.get(cursor.parent.offset);
            String parent = parentItem == null ? null : parentItem.id;
            Long parentModified = parentItem == null ? null : parentItem.modified;
            boolean inventory = loadingParent;
            Resource route = inventory ? config.resource.parent : config.resource;
            String target = config.target(route, position.page, parent);
            try {
                pending =
                        worker.submit(
                                () ->
                                        DolibarrJson.page(
                                                http.fetch(target, route.emptyMessage()),
                                                config,
                                                route,
                                                position.page,
                                                inventory,
                                                parent,
                                                parentModified));
            } catch (RejectedExecutionException ignored) {
                throw DolibarrJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page fetched = result(pending);
        pending = null;
        Position position = loadingParent ? cursor.parent : cursor.leaf;
        if (position.digest != null
                && (position.offset >= fetched.items.size()
                        || !position.digest.equals(fetched.digest))) {
            throw DolibarrJson.failure("checkpointed page contents or continuation changed");
        }
        if (loadingParent) {
            parentPage = fetched;
            moveParent(position.offset, cursor.pages + (position.digest == null ? 1 : 0));
            return false;
        }
        leafPage = fetched;
        return true;
    }

    /**
     * Advances raw offsets only after the corresponding row reaches the collector.
     *
     * <p>A checkpoint reuses the same next offset even when earlier rows failed the date filter.
     */
    private void publish(Collector<SeaTunnelRow> collector) {
        int raw = cursor.leaf.offset;
        int limit = Math.min(leafPage.items.size(), raw + ROWS_PER_POLL);
        String parent = parentPage == null ? null : parentPage.items.get(cursor.parent.offset).id;
        while (raw < limit && !closed.get()) {
            Item item = leafPage.items.get(raw++);
            if (item != null) {
                SeaTunnelRow row =
                        new SeaTunnelRow(new Object[] {item.id, parent, item.modified, item.data});
                row.setTableId(table);
                collector.collect(row);
            }
        }
        if (closed.get()) {
            return;
        }
        int count = cursor.pages + (cursor.leaf.digest == null ? 1 : 0);
        if (raw < leafPage.items.size()) {
            cursor = step(cursor.parent, cursor.leaf.advanced(raw, leafPage.digest), count);
            return;
        }
        if (leafPage.next) {
            cursor = step(cursor.parent, cursor.leaf.next(), count);
        } else if (parentPage != null) {
            moveParent(cursor.parent.offset + 1, count);
        } else {
            cursor = Split.finished(config.scope);
        }
        leafPage = null;
    }

    private void moveParent(int offset, int count) {
        while (offset < parentPage.items.size() && parentPage.items.get(offset) == null) {
            offset++;
        }
        if (offset < parentPage.items.size()) {
            boolean sameParent = cursor.parent.digest != null && cursor.parent.offset == offset;
            cursor =
                    step(
                            cursor.parent.advanced(offset, parentPage.digest),
                            sameParent ? cursor.leaf : Position.first(),
                            count);
            return;
        }
        if (!parentPage.next) {
            cursor = Split.finished(config.scope);
        } else {
            cursor = step(cursor.parent.next(), Position.first(), count);
        }
        parentPage = null;
    }

    private Split step(Position parent, Position leaf, int count) {
        return new Split(config.scope, parent, leaf, count, false);
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw DolibarrJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw DolibarrJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw DolibarrJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures only progress that is already coordinated with row publication.
     *
     * <p>In-flight page reads have yet to change the split.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            return cursor == null ? List.of() : List.of(cursor);
        }
    }

    /**
     * Validates the complete restored position before allowing new I/O.
     *
     * <p>A resumed partial page is revalidated before any saved offset is applied.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (cursor != null || splits.size() != 1) {
                throw DolibarrConfig.invalid("expected one resource split");
            }
            validate(config, splits.get(0));
            cursor = splits.get(0);
        }
    }

    static void validate(DolibarrConfig config, Split state) {
        boolean nested = config.resource.parent != null;
        int leafLimit = config.resource.paged() ? config.pageSize : 10000;
        if (state == null
                || !config.scope.equals(state.scope)
                || state.pages < 0
                || state.pages > config.maxPages
                || !valid(config, state.parent, config.pageSize)
                || !valid(config, state.leaf, leafLimit)
                || (state.leaf.offset == 0) != (state.leaf.digest == null)
                || (state.pages == 0 && (!first(state.parent) || !first(state.leaf)))
                || (state.finished
                        && (state.pages != 0 || !first(state.parent) || !first(state.leaf)))
                || (!nested && !first(state.parent))
                || (nested
                        && (state.leaf.page != 0
                                || state.parent.digest == null && !first(state.leaf)))
                || (!config.resource.paged() && !nested && state.leaf.page != 0)) {
            throw DolibarrConfig.invalid("invalid checkpoint or incompatible resource scope");
        }
    }

    private static boolean first(Position position) {
        return position.page == 0 && position.digest == null && position.offset == 0;
    }

    private static boolean valid(DolibarrConfig config, Position position, int rows) {
        return position != null
                && position.page >= 0
                && position.page <= config.maxPages
                && position.offset >= 0
                && position.offset < rows
                && (position.offset == 0 || position.digest != null)
                && (position.digest == null || DIGEST.matcher(position.digest).matches());
    }

    @Override
    public void handleNoMoreSplits() {
        noMore = true;
    }

    /**
     * Dolibarr has no provider-side bookmark to commit.
     *
     * <p>The engine retains the split position in its own checkpoint.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Cancels current or future network activity when the engine stops the task.
     *
     * <p>The sticky signal also applies when cancellation arrives before open.
     */
    @Override
    public void cancel() {
        close();
    }

    /**
     * Interrupts both the page worker and the active HTTPS exchange.
     *
     * <p>This never waits while holding the collector's checkpoint lock.
     */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            http.close();
            Future<Page> fetch = pending;
            if (fetch != null) {
                fetch.cancel(true);
            }
            worker.shutdownNow();
        }
    }
}
