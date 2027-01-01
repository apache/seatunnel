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

package org.apache.seatunnel.connectors.seatunnel.easypromos;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosConfig.Resource;
import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosJson.Item;
import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosJson.Page;
import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSource.Position;
import org.apache.seatunnel.connectors.seatunnel.easypromos.EasypromosSource.Split;

import java.io.IOException;
import java.util.HashSet;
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
 * Traverses the selected collection with one parent page and one result page resident at a time.
 *
 * <p>HTTP and validation run outside the checkpoint lock. Output and the saved cursor advance
 * together in small chunks.
 */
final class EasypromosReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final EasypromosConfig config;
    private final Context context;
    private final String table;
    private final EasypromosHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    job -> {
                        Thread thread = new Thread(job, "seatunnel-easypromos-fetch");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMore;
    private Split split;
    private Page parents;
    private Page page;
    private boolean eof;

    EasypromosReader(EasypromosConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new EasypromosHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Attempts one fetch or publishes one validated result chunk.
     *
     * <p>Terminal and unassigned no-more states never start an HTTPS request.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws IOException {
        synchronized (collector.getCheckpointLock()) {
            synchronized (progress) {
                if (closed.get() || eof) {
                    return;
                }
                if ((split == null && noMore) || (split != null && split.root == null)) {
                    eof = true;
                    context.signalNoMoreElement();
                    return;
                }
                if (split == null) {
                    return;
                }
                try {
                    if (config.resource.child && parents == null) {
                        discoverParents();
                    } else {
                        readRows(collector);
                    }
                } catch (Failure error) {
                    if (!closed.get()) {
                        throw new IOException(
                                "Easypromos resource "
                                        + config.resource.id
                                        + ": "
                                        + error.getMessage());
                    }
                }
            }
        }
    }

    private void discoverParents() throws Failure {
        Position position = split.root;
        Page loaded = load(Resource.PROMOTIONS, 0, position, true);
        if (loaded == null) {
            return;
        }
        if (loaded.items.isEmpty()) {
            split = new Split(config.scope, split.pages, position.follow(loaded.next), null);
            return;
        }
        parents = loaded;
        split =
                new Split(
                        config.scope,
                        split.pages,
                        position.at(position.offset, loaded.digest),
                        split.child == null ? Position.first() : split.child);
    }

    private void readRows(Collector<SeaTunnelRow> collector) throws Failure {
        Position position = config.resource.child ? split.child : split.root;
        int promotion = config.resource.child ? parents.items.get(split.root.offset).id : 0;
        if (page == null) {
            page = load(config.resource, promotion, position, false);
            if (page == null) {
                return;
            }
        }
        int offset = position.offset;
        int stop = Math.min(offset + ROWS_PER_POLL, page.items.size());
        while (offset < stop && !closed.get()) {
            Item item = page.items.get(offset++);
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                Integer.toString(item.id),
                                promotion == 0 ? null : Integer.toString(promotion),
                                item.data
                            });
            row.setTableId(table);
            collector.collect(row);
        }
        if (closed.get()) {
            return;
        }
        boolean partial = offset < page.items.size();
        Position next = partial ? position.at(offset, page.digest) : position.follow(page.next);
        if (config.resource.child) {
            advanceChild(next);
        } else {
            split = new Split(config.scope, split.pages, next, null);
        }
        if (!partial) {
            page = null;
        }
    }

    private void advanceChild(Position next) {
        if (next != null) {
            split = new Split(config.scope, split.pages, split.root, next);
            return;
        }
        int offset = split.root.offset + 1;
        if (offset < parents.items.size()) {
            split =
                    new Split(
                            config.scope,
                            split.pages,
                            split.root.at(offset, parents.digest),
                            Position.first());
            return;
        }
        split = new Split(config.scope, split.pages, split.root.follow(parents.next), null);
        parents = null;
    }

    private Page load(Resource resource, int promotion, Position position, boolean discovery)
            throws Failure {
        if (pending == null) {
            if (position.digest == null && split.pages >= config.maxPages) {
                throw EasypromosJson.failure(
                        "max_pages exhausted before completing the collection");
            }
            String target = EasypromosConfig.target(resource, promotion, position.cursor());
            try {
                pending =
                        worker.submit(
                                () ->
                                        EasypromosJson.page(
                                                http.fetch(target),
                                                resource,
                                                promotion,
                                                discovery));
            } catch (RejectedExecutionException ignored) {
                throw EasypromosJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return null;
        }
        Page fetched = result(pending);
        pending = null;
        if (position.digest != null
                && (!position.digest.equals(fetched.digest)
                        || position.offset >= fetched.items.size())) {
            throw EasypromosJson.failure(
                    discovery
                            ? "checkpointed promotion order or cursor changed"
                            : "checkpointed collection contents or cursor changed");
        }
        if (fetched.next != 0 && position.cursors.contains(fetched.next)) {
            throw EasypromosJson.failure("collection repeats a pagination cursor");
        }
        if (position.digest == null) {
            split = new Split(config.scope, split.pages + 1, split.root, split.child);
        }
        return fetched;
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw EasypromosJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw EasypromosJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw EasypromosJson.failure("retrieval worker failed");
        }
    }

    /**
     * Saves positions and digests without retaining provider records or the access token.
     *
     * <p>Immutable positions can be shared with checkpoint serialization without retaining response
     * pages.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            return split == null ? List.of() : List.of(split);
        }
    }

    /**
     * Rejects incompatible saved state before scheduling HTTPS.
     *
     * <p>Scope and position checks run before an authentication header can leave the worker.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (split != null || splits.size() != 1) {
                throw EasypromosConfig.invalid("expected one traversal split");
            }
            validate(config, splits.get(0));
            split = splits.get(0);
        }
    }

    static void validate(EasypromosConfig config, Split state) {
        if (state == null
                || !config.scope.equals(state.scope)
                || state.pages < 0
                || state.pages > config.maxPages) {
            throw EasypromosConfig.invalid("invalid checkpoint or incompatible collection scope");
        }
        if (state.root == null) {
            if (state.child != null || state.pages == 0) {
                throw EasypromosConfig.invalid("invalid terminal checkpoint");
            }
            return;
        }
        validatePosition(state.root, state.pages, config.resource.child, 100);
        if (config.resource.child && (state.root.digest != null) != (state.child != null)
                || !config.resource.child && state.child != null) {
            throw EasypromosConfig.invalid("invalid checkpoint promotion traversal");
        }
        if (state.child != null) {
            validatePosition(
                    state.child,
                    state.pages,
                    false,
                    config.resource == Resource.RANKINGS ? 25 : 100);
            if (config.resource == Resource.RANKINGS && state.child.cursor() != 0) {
                throw EasypromosConfig.invalid("invalid checkpoint ranking cursor");
            }
        }
    }

    private static void validatePosition(
            Position position, int pages, boolean discovery, int maxRows) {
        List<Integer> history = position.cursors;
        if (history == null
                || history.isEmpty()
                || history.size() - 1 > pages
                || history.get(0) == null
                || history.get(0) != 0
                || history.stream().skip(1).anyMatch(value -> value == null || value <= 0)
                || new HashSet<>(history).size() != history.size()
                || position.offset < 0
                || position.offset >= maxRows
                || position.offset > 0 && position.digest == null
                || !discovery && position.offset == 0 && position.digest != null
                || position.digest != null
                        && (history.size() > pages || !DIGEST.matcher(position.digest).matches())) {
            throw EasypromosConfig.invalid("invalid checkpoint page position");
        }
    }

    @Override
    public void handleNoMoreSplits() {
        noMore = true;
    }

    /**
     * Keeps source state independent of external mutations or acknowledgements.
     *
     * <p>The provider has no offset acknowledgement associated with a completed engine checkpoint.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Cancels both the response reader and the active TLS socket without taking the output lock.
     */
    @Override
    public void cancel() {
        if (closed.compareAndSet(false, true)) {
            Future<Page> fetch = pending;
            if (fetch != null) {
                fetch.cancel(true);
            }
            worker.shutdownNow();
            http.close();
        }
    }

    @Override
    public void close() {
        cancel();
    }
}
