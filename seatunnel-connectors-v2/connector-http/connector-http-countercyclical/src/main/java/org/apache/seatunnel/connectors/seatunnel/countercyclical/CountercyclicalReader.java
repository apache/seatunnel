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

package org.apache.seatunnel.connectors.seatunnel.countercyclical;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalJson.Item;
import org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalJson.Page;
import org.apache.seatunnel.connectors.seatunnel.countercyclical.CountercyclicalSource.Split;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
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
 * Walks the selected Countercyclical resource one native page at a time.
 *
 * <p>A request worker performs I/O and validates the full page. The reader publishes rows with
 * their raw offsets under the engine checkpoint lock.
 */
final class CountercyclicalReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final int RECENT_PAGES = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final CountercyclicalConfig config;
    private final Context context;
    private final String table;
    private final CountercyclicalHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-countercyclical-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMore;
    private Split cursor;
    private Page page;
    private boolean eof;

    CountercyclicalReader(CountercyclicalConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        this.http = new CountercyclicalHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Adopts a completed native page and publishes one bounded row chunk.
     *
     * <p>Absent assignments and terminal state require no network access.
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
                                    "Countercyclical resource "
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
     * Starts a bounded page request or adopts it after validating continuation.
     *
     * <p>Page sizes may be clamped. Only an explicit empty page ends the resource.
     */
    private boolean load() throws Failure {
        if (page != null) {
            return true;
        }
        if (pending == null) {
            if (cursor.page > config.maxPages) {
                throw CountercyclicalJson.failure(
                        "max_pages exhausted before the empty terminal page");
            }
            String target = config.target(cursor.page);
            try {
                pending =
                        worker.submit(
                                () ->
                                        CountercyclicalJson.page(
                                                http.fetch(target), config.pageSize));
            } catch (RejectedExecutionException ignored) {
                throw CountercyclicalJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page fetched = result(pending);
        pending = null;
        if (cursor.rawOffset > fetched.rows.size()
                || cursor.digest != null && !cursor.digest.equals(fetched.digest)) {
            throw CountercyclicalJson.failure(
                    "checkpointed page contents or order changed before replay");
        }
        if (cursor.recent.contains(fetched.digest)) {
            throw CountercyclicalJson.failure("provider repeated a recent nonempty page");
        }
        if (!Collections.disjoint(new HashSet<>(cursor.previousIds), fetched.identities)) {
            throw CountercyclicalJson.failure("provider repeated an id across adjacent pages");
        }
        page = fetched;
        return true;
    }

    private void publish(Collector<SeaTunnelRow> collector) {
        int offset = cursor.rawOffset;
        int end = Math.min(page.rows.size(), offset + ROWS_PER_POLL);
        while (offset < end && !closed.get()) {
            Item item = page.rows.get(offset);
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {item.id, item.data});
            row.setTableId(table);
            collector.collect(row);
            offset++;
        }
        if (offset < page.rows.size()) {
            if (offset > cursor.rawOffset) {
                cursor =
                        new Split(
                                config.scope,
                                cursor.page,
                                offset,
                                page.digest,
                                cursor.recent,
                                cursor.previousIds,
                                false);
            }
            return;
        }
        if (page.rows.isEmpty()) {
            cursor = new Split(config.scope, 0, 0, null, List.of(), List.of(), true);
        } else {
            int discard = Math.max(0, cursor.recent.size() + 1 - RECENT_PAGES);
            List<String> recent =
                    new ArrayList<>(cursor.recent.subList(discard, cursor.recent.size()));
            recent.add(page.digest);
            cursor =
                    new Split(
                            config.scope, cursor.page + 1, 0, null, recent, page.identities, false);
        }
        page = null;
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw CountercyclicalJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw CountercyclicalJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw CountercyclicalJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures the last published raw position without including credentials or document values.
     *
     * <p>An in-flight fetch has not changed this state.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            return cursor == null ? List.of() : List.of(cursor);
        }
    }

    /**
     * Validates the resource and pagination checkpoint before network access.
     *
     * <p>The first restored poll refetches and verifies the saved page before using its offset.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (cursor != null || splits.size() != 1) {
                throw CountercyclicalConfig.invalid("expected one resource traversal split");
            }
            validate(config, splits.get(0));
            cursor = splits.get(0);
        }
    }

    static void validate(CountercyclicalConfig config, Split split) {
        if (split == null
                || !config.scope.equals(split.scope)
                || split.recent == null
                || split.previousIds == null
                || split.recent.size() > RECENT_PAGES
                || split.previousIds.size() > config.pageSize
                || split.rawOffset < 0
                || split.rawOffset >= config.pageSize
                || (split.rawOffset == 0) != (split.digest == null)
                || split.digest != null && !digest(split.digest)
                || !split.recent.stream().allMatch(CountercyclicalReader::digest)
                || !split.previousIds.stream().allMatch(CountercyclicalReader::digest)) {
            throw invalidState();
        }
        if (split.finished) {
            if (split.page != 0
                    || split.rawOffset != 0
                    || !split.recent.isEmpty()
                    || !split.previousIds.isEmpty()) {
                throw invalidState();
            }
        } else if (split.page < 1
                || split.page > config.maxPages + 1
                || split.page > config.maxPages && split.rawOffset != 0
                || split.recent.size() != Math.min(RECENT_PAGES, split.page - 1)
                || (split.page == 1) != split.previousIds.isEmpty()
                || new HashSet<>(split.recent).size() != split.recent.size()
                || new HashSet<>(split.previousIds).size() != split.previousIds.size()) {
            throw invalidState();
        }
    }

    private static boolean digest(String value) {
        return value != null && DIGEST.matcher(value).matches();
    }

    private static IllegalArgumentException invalidState() {
        return CountercyclicalConfig.invalid("checkpoint scope or page position is invalid");
    }

    @Override
    public void handleNoMoreSplits() {
        noMore = true;
    }

    /**
     * The provider has no checkpoint cursor to commit.
     *
     * <p>All replay state is kept in the engine's snapshot.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Stops remote I/O and retry waits without acquiring the engine checkpoint lock.
     *
     * <p>Futures that complete after cancellation are never published.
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
