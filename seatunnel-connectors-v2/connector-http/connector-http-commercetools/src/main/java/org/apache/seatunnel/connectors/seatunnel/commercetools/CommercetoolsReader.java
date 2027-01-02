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

package org.apache.seatunnel.connectors.seatunnel.commercetools;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsJson.Item;
import org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsJson.Page;
import org.apache.seatunnel.connectors.seatunnel.commercetools.CommercetoolsSource.Split;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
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
 * Reads one immutable-ID-ordered stream in a fixed lastModifiedAt window.
 *
 * <p>OAuth and complete page verification happen asynchronously. The checkpoint lock protects the
 * corresponding raw offset as each chunk is emitted.
 */
final class CommercetoolsReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final CommercetoolsConfig config;
    private final Context context;
    private final String table;
    private final Clock clock;
    private final CommercetoolsHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    action -> {
                        Thread thread = new Thread(action, "seatunnel-commercetools-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMoreSplits;
    private boolean assigned;
    private boolean finished;
    private boolean eof;
    private Instant upper;
    private int pages;
    private String afterId;
    private int rawOffset;
    private String pageDigest;
    private Page loaded;

    CommercetoolsReader(CommercetoolsConfig config, Context context, String table) {
        this(config, context, table, Clock.systemUTC());
    }

    CommercetoolsReader(CommercetoolsConfig config, Context context, String table, Clock clock) {
        this.config = config;
        this.context = context;
        this.table = table;
        this.clock = clock;
        http = new CommercetoolsHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Publishes a bounded chunk with its matching raw page position.
     *
     * <p>Terminal and unassigned exhausted readers signal end of input without authorization.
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
                                    "Commercetools resource "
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
        if (upper == null) {
            upper =
                    config.end == null
                            ? clock.instant().truncatedTo(ChronoUnit.MILLIS)
                            : config.end;
            if (upper.isBefore(config.lower)) {
                finish();
                return;
            }
        }
        if (!load()) {
            return;
        }
        int end = Math.min(loaded.rows.size(), rawOffset + ROWS_PER_POLL);
        while (rawOffset < end && !closed.get()) {
            Item item = loaded.rows.get(rawOffset);
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {item.id, item.modified, item.data});
            row.setTableId(table);
            collector.collect(row);
            rawOffset++;
        }
        if (rawOffset == loaded.rows.size()) {
            if (loaded.more) {
                afterId = loaded.lastId;
                pageDigest = null;
                rawOffset = 0;
                loaded = null;
            } else {
                finish();
            }
        }
    }

    private void finish() {
        finished = true;
        upper = null;
        pages = 0;
        afterId = null;
        rawOffset = 0;
        pageDigest = null;
        loaded = null;
    }

    /**
     * Starts one asynchronous request or accepts a completely validated page.
     *
     * <p>On restore the same scope and cursor are queried, but the already counted page does not
     * consume the budget twice. Its digest must agree before any raw positions can be skipped.
     */
    private boolean load() throws Failure {
        if (loaded != null) {
            return true;
        }
        if (pending == null) {
            if (pageDigest == null && pages >= config.maxPages) {
                throw CommercetoolsJson.failure("max_pages exhausted before reaching end of input");
            }
            Instant frozen = upper;
            String cursor = afterId;
            String target = config.target(frozen, cursor);
            try {
                pending =
                        worker.submit(
                                () ->
                                        CommercetoolsJson.page(
                                                http.fetch(target), config, frozen, cursor));
            } catch (RejectedExecutionException ignored) {
                throw CommercetoolsJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page page = result(pending);
        pending = null;
        if (rawOffset > page.rows.size() || pageDigest != null && !pageDigest.equals(page.digest)) {
            throw CommercetoolsJson.failure("checkpointed page contents changed before replay");
        }
        if (pageDigest == null) {
            pageDigest = page.digest;
            pages++;
        }
        loaded = page;
        return true;
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw CommercetoolsJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw CommercetoolsJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw CommercetoolsJson.failure("retrieval worker failed");
        }
    }

    /**
     * Saves progress without the bearer token, OAuth credentials or provider payload.
     *
     * <p>Network work in flight has not advanced the accepted page position.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            return assigned
                    ? List.of(
                            new Split(
                                    config.scope,
                                    upper,
                                    pages,
                                    afterId,
                                    rawOffset,
                                    pageDigest,
                                    finished))
                    : List.of();
        }
    }

    /** Read progress is captured in the split. There is no external offset to commit. */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Accepts one matching traversal split and validates it before any regional HTTPS request.
     *
     * <p>A fetched page is compared with the saved digest later, when its rows are available.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (assigned || splits.size() != 1) {
                throw new IllegalArgumentException(
                        "Commercetools source: expected one traversal split");
            }
            Split split = splits.get(0);
            validate(config, split);
            upper = split.upper;
            pages = split.pages;
            afterId = split.afterId;
            rawOffset = split.rawOffset;
            pageDigest = split.pageDigest;
            finished = split.finished;
            assigned = true;
        }
    }

    /**
     * Verifies the shape of saved IDs, time bounds and page accounting for this selection.
     *
     * <p>Accepted pages may have a nonzero raw offset. Positions before I/O have no page digest.
     */
    static void validate(CommercetoolsConfig config, Split split) {
        if (split == null
                || !config.scope.equals(split.scope)
                || split.pages < 0
                || split.pages > config.maxPages
                || split.rawOffset < 0
                || split.rawOffset > config.pageSize
                || (split.pageDigest == null
                        ? split.rawOffset != 0
                        : !DIGEST.matcher(split.pageDigest).matches())) {
            throw invalidState();
        }
        int current = split.pageDigest == null ? 0 : 1;
        if (split.afterId == null
                ? split.pages != current
                : !CommercetoolsConfig.validId(split.afterId) || split.pages <= current) {
            throw invalidState();
        }
        if (split.upper == null
                ? split.pages != 0
                : split.finished
                        || split.upper.isBefore(config.lower)
                        || split.upper.getNano() % 1_000_000 != 0
                        || config.end != null && !config.end.equals(split.upper)) {
            throw invalidState();
        }
    }

    private static IllegalArgumentException invalidState() {
        return new IllegalArgumentException(
                "Commercetools source: checkpoint scope or page position is invalid");
    }

    /**
     * Marks coordinator exhaustion for a worker without an assigned split.
     *
     * <p>Assigned readers still finish their own traversal.
     */
    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    /**
     * Cancels regional token acquisition, page retrieval or a retry wait without a checkpoint lock.
     *
     * <p>Closing the active transport socket wakes blocked response reads.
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
