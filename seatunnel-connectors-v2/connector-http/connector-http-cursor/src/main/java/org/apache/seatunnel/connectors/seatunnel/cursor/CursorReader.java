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

package org.apache.seatunnel.connectors.seatunnel.cursor;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.cursor.CursorConfig.Resource;
import org.apache.seatunnel.connectors.seatunnel.cursor.CursorJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.cursor.CursorJson.Item;
import org.apache.seatunnel.connectors.seatunnel.cursor.CursorJson.Page;
import org.apache.seatunnel.connectors.seatunnel.cursor.CursorSource.Split;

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
 * Reads one Cursor report using its native paging and time boundary.
 *
 * <p>Records and raw offsets advance together under the checkpoint lock.
 */
final class CursorReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final CursorConfig config;
    private final Context context;
    private final String table;
    private final CursorHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-cursor-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMore;
    private Split cursor;
    private Page page;
    private boolean eof;

    CursorReader(CursorConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new CursorHttp(config);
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
                                    "Cursor resource "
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
     * Accepts a response only for the requested interval, page and subscription cycle.
     *
     * <p>Revalidating a partially published page does not spend another page credit.
     */
    private boolean load() throws Failure {
        if (page != null) {
            return true;
        }
        Split request = cursor;
        if (pending == null) {
            if (request.digest == null && request.requests >= config.maxPages) {
                throw CursorJson.failure("max_pages exhausted before completing the report");
            }
            long limit = config.windowEnd(request.start, request.end);
            try {
                pending =
                        worker.submit(
                                () ->
                                        CursorJson.page(
                                                http.fetch(request.page, request.start, limit),
                                                config,
                                                request.page,
                                                request.start,
                                                limit));
            } catch (RejectedExecutionException ignored) {
                throw CursorJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page fetched = result(pending);
        pending = null;
        if (request.cycle != null && !request.cycle.equals(fetched.cycle)) {
            throw CursorJson.failure("subscription billing cycle changed while reading spend");
        }
        if (request.offset > fetched.rows.size()
                || request.digest != null && !request.digest.equals(fetched.digest)) {
            throw CursorJson.failure(
                    "checkpointed page contents or continuation changed before replay");
        }
        page = fetched;
        return true;
    }

    private void publish(Collector<SeaTunnelRow> collector) {
        int offset = cursor.offset;
        int limit = Math.min(page.rows.size(), offset + ROWS_PER_POLL);
        while (offset < limit && !closed.get()) {
            Item item = page.rows.get(offset);
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                item.id, item.email, item.timestamp, page.cycle, item.data
                            });
            row.setTableId(table);
            collector.collect(row);
            offset++;
        }
        int requests = cursor.requests + (cursor.digest == null ? 1 : 0);
        if (offset < page.rows.size()) {
            if (offset > cursor.offset) {
                cursor =
                        new Split(
                                config.scope,
                                cursor.end,
                                cursor.start,
                                cursor.page,
                                offset,
                                requests,
                                page.digest,
                                page.cycle,
                                false);
            }
            return;
        }
        long intervalEnd = config.windowEnd(cursor.start, cursor.end);
        if (page.next) {
            cursor =
                    new Split(
                            config.scope,
                            cursor.end,
                            cursor.start,
                            cursor.page + 1,
                            0,
                            requests,
                            null,
                            page.cycle,
                            false);
        } else if (config.resource.dated() && intervalEnd < cursor.end) {
            cursor =
                    new Split(
                            config.scope,
                            cursor.end,
                            intervalEnd + 1,
                            1,
                            0,
                            requests,
                            null,
                            null,
                            false);
        } else {
            cursor = Split.finished(config.scope, cursor.end);
        }
        page = null;
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw CursorJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw CursorJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw CursorJson.failure("retrieval worker failed");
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
                throw CursorConfig.invalid("expected one report split");
            }
            validate(config, splits.get(0));
            cursor = splits.get(0);
        }
    }

    static void validate(CursorConfig config, Split state) {
        if (state == null
                || !config.scope.equals(state.scope)
                || state.end < 0
                || state.end > config.endLimit
                || state.requests < 0
                || state.requests > config.maxPages
                || state.offset < 0
                || state.offset >= config.maxRows()
                || (state.offset == 0) != (state.digest == null)
                || state.digest != null && !DIGEST.matcher(state.digest).matches()) {
            throw invalidState();
        }
        if (state.finished) {
            if (state.start != 0
                    || state.page != 0
                    || state.requests != 0
                    || state.offset != 0
                    || state.cycle != null) {
                throw invalidState();
            }
            return;
        }
        if (state.page < 1
                || state.page > state.requests + (state.digest == null ? 1 : 0)
                || state.start < config.first
                || state.start > state.end
                || (state.start - config.first) % CursorConfig.WINDOW_MS != 0
                || config.resource == Resource.MEMBERS && state.page != 1) {
            throw invalidState();
        }
        if (config.resource == Resource.SPEND) {
            if (state.requests == 0 && state.cycle != null
                    || state.requests > 0
                            && (state.cycle == null
                                    || state.cycle < 0
                                    || state.cycle > CursorConfig.MAX_TIME_MS)) {
                throw invalidState();
            }
        } else if (state.cycle != null) {
            throw invalidState();
        }
    }

    private static IllegalArgumentException invalidState() {
        return CursorConfig.invalid("checkpoint scope or report position is invalid");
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
