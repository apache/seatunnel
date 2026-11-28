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

package org.apache.seatunnel.connectors.seatunnel.dropboxsign;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignJson.Item;
import org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignJson.Page;
import org.apache.seatunnel.connectors.seatunnel.dropboxsign.DropboxSignSource.Split;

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
 * Reads one Dropbox Sign list in bounded chunks.
 *
 * <p>HTTPS and page validation run away from the checkpoint lock.
 */
final class DropboxSignReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final DropboxSignConfig config;
    private final Context context;
    private final String table;
    private final DropboxSignHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-dropboxsign-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Page> pending;
    private volatile boolean noMore;
    private Split cursor;
    private Page page;
    private boolean eof;

    DropboxSignReader(DropboxSignConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new DropboxSignHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Attempts one nonblocking fetch or publishes part of a validated page.
     *
     * <p>Unassigned no-more and terminal splits do not schedule an HTTP request.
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
                } catch (Failure error) {
                    if (!closed.get()) {
                        throw new IOException(
                                "Dropbox Sign resource "
                                        + config.resource.id
                                        + ": "
                                        + error.getMessage());
                    }
                }
            }
        }
    }

    private boolean load() throws Failure {
        if (page != null) {
            return true;
        }
        if (cursor.page > config.maxPages) {
            throw DropboxSignJson.failure("max_pages exhausted before completing the resource");
        }
        if (pending == null) {
            int number = cursor.page;
            long end = cursor.end;
            try {
                pending =
                        worker.submit(
                                () ->
                                        DropboxSignJson.page(
                                                http.fetch(config.target(number, end)),
                                                config,
                                                number,
                                                end));
            } catch (RejectedExecutionException ignored) {
                throw DropboxSignJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Page fetched = result(pending);
        pending = null;
        if (cursor.digest != null
                && (!cursor.digest.equals(fetched.digest) || cursor.raw >= fetched.items.size())) {
            throw DropboxSignJson.failure("checkpointed page contents or continuation changed");
        }
        page = fetched;
        return true;
    }

    /**
     * Publishes a small row chunk and advances its replay offset under the same lock.
     *
     * <p>An empty page can still carry a validated continuation.
     */
    private void publish(Collector<SeaTunnelRow> collector) {
        int raw = cursor.raw;
        int limit = Math.min(raw + ROWS_PER_POLL, page.items.size());
        while (raw < limit && !closed.get()) {
            Item item = page.items.get(raw++);
            if (item != null) {
                SeaTunnelRow row = new SeaTunnelRow(new Object[] {item.id, item.time, item.data});
                row.setTableId(table);
                collector.collect(row);
            }
        }
        if (closed.get()) {
            return;
        }
        if (raw < page.items.size()) {
            cursor = new Split(config.scope, cursor.end, cursor.page, raw, page.digest, false);
            return;
        }
        cursor =
                page.next
                        ? new Split(config.scope, cursor.end, cursor.page + 1, 0, null, false)
                        : Split.finished(config.scope, cursor.end);
        page = null;
    }

    private static Page result(Future<Page> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw DropboxSignJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw DropboxSignJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw DropboxSignJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures the next page and raw position without retaining response data.
     *
     * <p>Unvalidated in-flight requests do not move the saved cursor.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        synchronized (progress) {
            return cursor == null ? List.of() : List.of(cursor);
        }
    }

    /**
     * Checks that a restored position can only resume its original resource and time range.
     *
     * <p>The loaded page still has to match its saved digest before rows can resume.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (cursor != null || splits.size() != 1) {
                throw DropboxSignConfig.invalid("expected one list split");
            }
            validate(config, splits.get(0));
            cursor = splits.get(0);
        }
    }

    static void validate(DropboxSignConfig config, Split state) {
        if (state == null
                || !config.scope.equals(state.scope)
                || state.end < 0
                || state.end > config.endLimit
                || state.raw < 0
                || state.raw >= config.pageSize
                || (state.raw == 0) != (state.digest == null)
                || (state.digest != null && !DIGEST.matcher(state.digest).matches())
                || (state.finished
                        ? state.page != 0 || state.raw != 0
                        : state.end < config.first
                                || state.page < 1
                                || state.page > config.maxPages + 1
                                || state.page > config.maxPages && state.raw != 0)) {
            throw DropboxSignConfig.invalid("invalid checkpoint or incompatible list scope");
        }
    }

    @Override
    public void handleNoMoreSplits() {
        noMore = true;
    }

    /**
     * Dropbox Sign has no provider-side bookmark to commit.
     *
     * <p>Recovery uses the engine's saved split coordinates.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Makes cancellation sticky before open and interrupts an active HTTPS request.
     *
     * <p>This engine hook does not acquire the collector's lock.
     */
    @Override
    public void cancel() {
        close();
    }

    /**
     * Cancels network work and shuts down the reader worker.
     *
     * <p>The close path is idempotent and can run concurrently with polling.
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
