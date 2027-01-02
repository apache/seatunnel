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

package org.apache.seatunnel.connectors.seatunnel.dust;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.dust.DustConfig.Resource;
import org.apache.seatunnel.connectors.seatunnel.dust.DustJson.Export;
import org.apache.seatunnel.connectors.seatunnel.dust.DustJson.Failure;
import org.apache.seatunnel.connectors.seatunnel.dust.DustJson.Item;
import org.apache.seatunnel.connectors.seatunnel.dust.DustSource.Split;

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
 * Reads one Dust analytics export in bounded chunks.
 *
 * <p>HTTPS and export validation run away from the checkpoint lock.
 */
final class DustReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");

    private final DustConfig config;
    private final Context context;
    private final String table;
    private final DustHttp http;
    private final Object progress = new Object();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-dust-reader");
                        thread.setDaemon(true);
                        return thread;
                    });

    private volatile Future<Export> pending;
    private volatile boolean noMore;
    private Split cursor;
    private Export export;
    private boolean eof;

    DustReader(DustConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        http = new DustHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Attempts one nonblocking fetch or publishes part of a validated export.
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
                                "Dust resource " + config.resource.id + ": " + error.getMessage());
                    }
                }
            }
        }
    }

    private boolean load() throws Failure {
        if (export != null) {
            return true;
        }
        if (pending == null) {
            long day = cursor.day;
            long end = cursor.end;
            try {
                pending =
                        worker.submit(
                                () ->
                                        DustJson.export(
                                                http.fetch(config.target(day, end)), config, day));
            } catch (RejectedExecutionException ignored) {
                throw DustJson.failure("retrieval canceled");
            }
        }
        if (!pending.isDone()) {
            return false;
        }
        Export fetched = result(pending);
        pending = null;
        if (cursor.digest != null
                && (!cursor.digest.equals(fetched.digest) || cursor.raw >= fetched.items.size())) {
            throw DustJson.failure("checkpointed export contents or order changed");
        }
        export = fetched;
        return true;
    }

    /**
     * Publishes a small row chunk and advances its replay offset under the same lock.
     *
     * <p>An empty export advances the date without publishing rows.
     */
    private void publish(Collector<SeaTunnelRow> collector) {
        int raw = cursor.raw;
        int limit = Math.min(raw + ROWS_PER_POLL, export.items.size());
        while (raw < limit && !closed.get()) {
            Item item = export.items.get(raw++);
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {item.id, item.date, item.data});
            row.setTableId(table);
            collector.collect(row);
        }
        if (closed.get()) {
            return;
        }
        if (raw < export.items.size()) {
            cursor = new Split(config.scope, cursor.end, cursor.day, raw, export.digest, false);
            return;
        }
        cursor =
                config.resource != Resource.AGENTS && cursor.day < cursor.end
                        ? new Split(config.scope, cursor.end, cursor.day + 1, 0, null, false)
                        : Split.finished(config.scope, cursor.end);
        export = null;
    }

    private static Export result(Future<Export> task) throws Failure {
        try {
            return task.get();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
            throw DustJson.failure("retrieval canceled");
        } catch (CancellationException ignored) {
            throw DustJson.failure("retrieval canceled");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof Failure) {
                throw (Failure) error.getCause();
            }
            throw DustJson.failure("retrieval worker failed");
        }
    }

    /**
     * Captures the next export date and raw position without retaining response data.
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
     * <p>The loaded export still has to match its saved digest before rows can resume.
     */
    @Override
    public void addSplits(List<Split> splits) {
        if (splits.isEmpty()) {
            return;
        }
        synchronized (progress) {
            if (cursor != null || splits.size() != 1) {
                throw DustConfig.invalid("expected one export split");
            }
            validate(config, splits.get(0));
            cursor = splits.get(0);
        }
    }

    static void validate(DustConfig config, Split state) {
        if (state == null
                || !config.scope.equals(state.scope)
                || config.configuredEnd != null && state.end != config.configuredEnd
                || state.raw < 0
                || state.raw >= config.maxRows
                || (state.raw == 0) != (state.digest == null)
                || (state.digest != null && !DIGEST.matcher(state.digest).matches())
                || (state.finished
                        ? state.day != 0 || state.raw != 0
                        : state.day < config.first
                                || state.day > state.end
                                || config.resource == Resource.AGENTS
                                        && state.day != config.first)) {
            throw DustConfig.invalid("invalid checkpoint or incompatible export scope");
        }
        config.checkRange(state.end);
    }

    @Override
    public void handleNoMoreSplits() {
        noMore = true;
    }

    /**
     * Dust has no provider-side bookmark to commit.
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
            Future<Export> fetch = pending;
            if (fetch != null) {
                fetch.cancel(true);
            }
            worker.shutdownNow();
        }
    }
}
