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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOJson.Item;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOPages.Page;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSource.Position;
import org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSource.Split;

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
 * Reads one Customer.io resource, including its parent traversal when required.
 *
 * <p>Records and raw offsets advance together under the checkpoint lock.
 */
final class CustomerIOReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final CustomerIOSourceConfig config;
    private final Context context;
    private final String table;
    private final CustomerIOHttp http;
    private final CustomerIOPages pages;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-customerio-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMore;
    private Split cursor;
    private Page page;
    private Page inventory;
    private boolean loadingInventory;
    private boolean eof;

    CustomerIOReader(CustomerIOSourceConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new CustomerIOHttp(config.transport);
        pages = new CustomerIOPages(config, http);
    }

    @Override
    public void open() {}

    /**
     * Publishes only fully validated pages in bounded chunks.
     *
     * <p>Unassigned terminal readers and completed splits finish without entering HTTPS.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws IOException {
        synchronized (collector.getCheckpointLock()) {
            synchronized (progress) {
                if (closed.get() || eof) {
                    return;
                }
                if (cursor == null && noMore || cursor != null && cursor.finished) {
                    eof = true;
                    context.signalNoMoreElement();
                    return;
                }
                if (cursor != null) {
                    try {
                        if (load()) {
                            publish(collector);
                        }
                    } catch (Failure failure) {
                        if (!closed.get()) {
                            throw new IOException(
                                    "Customer.io resource "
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
     * Schedules at most one network page outside the checkpoint lock.
     *
     * <p>Re-reading saved inventory or output for validation never consumes another page credit.
     */
    private boolean load() throws Failure {
        if (page != null) {
            return true;
        }
        Split request = cursor;
        if (pending == null) {
            loadingInventory = pages.nested() && inventory == null;
            Position position = loadingInventory ? request.inventory : request.leaf;
            if (position.digest == null && request.requests >= config.maxPages) {
                throw CustomerIOJson.failure("max_pages exhausted before completing the resource");
            }
            try {
                pending =
                        loadingInventory
                                ? worker.submit(() -> pages.inventory(request))
                                : worker.submit(() -> pages.read(request, inventory));
            } catch (RejectedExecutionException ignored) {
                throw CustomerIOJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page fetched = result(pending);
        pending = null;
        Position position = loadingInventory ? cursor.inventory : cursor.leaf;
        int size = loadingInventory ? fetched.keys.size() : fetched.items.size();
        if ((position.raw > 0 && position.raw >= size)
                || (position.digest != null && !position.digest.equals(fetched.digest))) {
            throw CustomerIOJson.failure("checkpointed page contents or continuation changed");
        }
        if (loadingInventory) {
            inventory = fetched;
            int requests = cursor.requests + (position.digest == null ? 1 : 0);
            if (size == 0) {
                advanceInventory(requests);
            } else {
                cursor =
                        step(
                                cursor.window,
                                requests,
                                cursor.partition,
                                position.advanced(position.raw, fetched.digest),
                                cursor.leaf);
            }
            return false;
        }
        page = fetched;
        return true;
    }

    /**
     * Advances the raw position with each bounded publication attempt. Previously filtered input
     * still occupies its original position when a checkpointed page is replayed.
     */
    private void publish(Collector<SeaTunnelRow> collector) {
        int raw = cursor.leaf.raw;
        int limit = Math.min(page.items.size(), raw + ROWS_PER_POLL);
        while (raw < limit && !closed.get()) {
            Item item = page.items.get(raw++);
            if (item != null) {
                SeaTunnelRow row =
                        new SeaTunnelRow(
                                new Object[] {item.id, item.parent, item.timestamp, item.data});
                row.setTableId(table);
                collector.collect(row);
            }
        }
        int requests = cursor.requests + (cursor.leaf.digest == null ? 1 : 0);
        if (raw < page.items.size()) {
            if (raw > cursor.leaf.raw) {
                cursor =
                        step(
                                cursor.window,
                                requests,
                                cursor.partition,
                                cursor.inventory,
                                cursor.leaf.advanced(raw, page.digest));
            }
            return;
        }
        if (page.more()) {
            cursor =
                    step(
                            cursor.window,
                            requests,
                            cursor.partition,
                            cursor.inventory,
                            cursor.leaf.next(page.token, page.offset, page.previousPage));
        } else if (inventory != null) {
            advanceInventory(requests);
        } else if (config.resource == CustomerIOResource.ESP_SUPPRESSIONS
                && cursor.partition + 1
                        < config.domains.size() * CustomerIOPages.SUPPRESSION_TYPES.size()) {
            cursor =
                    step(
                            cursor.window,
                            requests,
                            cursor.partition + 1,
                            Position.first(),
                            Position.first());
        } else if (config.resource == CustomerIOResource.MESSAGES
                && cursor.window < cursor.end
                && CustomerIOSourceConfig.windowEnd(cursor.window, cursor.end) < cursor.end) {
            cursor =
                    step(
                            CustomerIOSourceConfig.windowEnd(cursor.window, cursor.end) + 1,
                            requests,
                            0,
                            Position.first(),
                            Position.first());
        } else {
            cursor = Split.finished(config.scope, cursor.end);
        }
        page = null;
    }

    /**
     * Advances by one parent or one people group after its last child page. Keep the inventory
     * digest until every parent on that page has been consumed.
     */
    private void advanceInventory(int requests) {
        int stride =
                config.resource == CustomerIOResource.PEOPLE ? CustomerIOPages.PEOPLE_GROUP : 1;
        int nextRaw = cursor.inventory.raw + stride;
        if (nextRaw < inventory.keys.size()) {
            cursor =
                    step(
                            cursor.window,
                            requests,
                            cursor.partition,
                            cursor.inventory.advanced(nextRaw, inventory.digest),
                            Position.first());
            return;
        }
        if (inventory.more()) {
            cursor =
                    step(
                            cursor.window,
                            requests,
                            cursor.partition,
                            cursor.inventory.next(inventory.token, 0, null),
                            Position.first());
        } else {
            cursor = Split.finished(config.scope, cursor.end);
        }
        inventory = null;
    }

    private Split step(
            long window, int requests, int partition, Position inventory, Position leaf) {
        return new Split(
                config.scope, cursor.end, window, requests, partition, inventory, leaf, false);
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw CustomerIOJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw CustomerIOJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw CustomerIOJson.failure("retrieval worker failed");
        }
    }

    /**
     * Stores the frozen range and raw position without credentials or provider rows.
     *
     * <p>An unfinished request has not changed the saved position.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            return cursor == null ? List.of() : List.of(cursor);
        }
    }

    /**
     * Validates all scope and position fields before restored requests can start.
     *
     * <p>A partially published page is fetched again to verify its digest.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (cursor != null || splits.size() != 1) {
                throw CustomerIOSourceConfig.invalid("expected one report split");
            }
            validate(config, splits.get(0));
            cursor = splits.get(0);
        }
    }

    /**
     * Checks the credential and traversal scope before accepting even a terminal split. A finished
     * split has no remaining positions. Active positions must match the resource's window, parent
     * and pagination rules before either the coordinator or the reader can reuse them.
     */
    static void validate(CustomerIOSourceConfig config, Split state) {
        if (state == null
                || !config.scope.equals(state.scope)
                || state.end < 0
                || state.end > 253402300799L
                || state.requests < 0
                || state.requests > config.maxPages
                || state.partition < 0
                || state.partition
                        >= config.domains.size() * CustomerIOPages.SUPPRESSION_TYPES.size()
                || config.configuredEnd != null && state.end > config.configuredEnd
                || !valid(state.inventory)
                || !valid(state.leaf)) {
            throw invalidState();
        }
        if (state.finished) {
            if (state.window != 0
                    || state.partition != 0
                    || state.requests != 0
                    || !initial(state.leaf)
                    || !initial(state.inventory)) {
                throw invalidState();
            }
            return;
        }
        boolean nested =
                config.resource.parent != null || config.resource == CustomerIOResource.PEOPLE;
        boolean offset = config.resource == CustomerIOResource.ESP_SUPPRESSIONS;
        boolean pagedInventory =
                config.resource == CustomerIOResource.PEOPLE
                        || config.resource.parent == CustomerIOResource.NEWSLETTERS;
        if (state.window < config.first
                || state.window > state.end
                || (state.window - config.first) % CustomerIOSourceConfig.WINDOW != 0
                || (config.resource != CustomerIOResource.MESSAGES && state.window != config.first)
                || !nested && !initial(state.inventory)
                || nested && state.inventory.digest == null && !initial(state.leaf)
                || !pagedInventory && state.inventory.token != null
                || state.inventory.offset != 0
                || config.resource == CustomerIOResource.PEOPLE
                        && state.inventory.raw % CustomerIOPages.PEOPLE_GROUP != 0
                || !offset && (state.partition != 0 || state.leaf.offset != 0)
                || offset && (state.leaf.token != null || state.leaf.offset % config.pageSize != 0)
                || config.resource.limit == 0 && state.leaf.token != null) {
            throw invalidState();
        }
    }

    private static boolean initial(Position value) {
        return value.token == null && value.offset == 0 && value.raw == 0 && value.digest == null;
    }

    private static boolean valid(Position value) {
        return value != null
                && value.offset >= 0
                && value.raw >= 0
                && value.raw < CustomerIOJson.MAX_ROWS
                && (value.raw == 0 || value.digest != null)
                && (value.digest == null || DIGEST.matcher(value.digest).matches())
                && (value.previousPage == null || DIGEST.matcher(value.previousPage).matches())
                && (value.offset == 0) == (value.previousPage == null)
                && value.recent != null
                && value.recent.size() <= Position.HISTORY
                && value.recent.stream()
                        .allMatch(hash -> hash != null && DIGEST.matcher(hash).matches())
                && (value.token == null
                        ? value.recent.isEmpty()
                        : !value.token.isEmpty()
                                && value.token.length() <= CustomerIOJson.MAX_CURSOR_LENGTH
                                && value.token.chars().noneMatch(Character::isISOControl)
                                && !value.recent.isEmpty()
                                && value.recent
                                        .get(value.recent.size() - 1)
                                        .equals(CustomerIOJson.hash(value.token)));
    }

    private static IllegalArgumentException invalidState() {
        return CustomerIOTransport.invalid("checkpoint scope or resource position is invalid");
    }

    @Override
    public void handleNoMoreSplits() {
        noMore = true;
    }

    /**
     * The bound is captured from the read configuration and restored by the engine.
     *
     * <p>The provider has no remote cursor to acknowledge.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Stops HTTPS and retry waits without acquiring the checkpoint lock.
     *
     * <p>Late worker completion cannot publish a request after this call.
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
