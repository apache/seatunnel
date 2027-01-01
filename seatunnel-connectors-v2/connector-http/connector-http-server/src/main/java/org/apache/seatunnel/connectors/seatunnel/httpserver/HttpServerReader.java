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

package org.apache.seatunnel.connectors.seatunnel.httpserver;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerLedger.Request;
import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSource.Split;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Publishes one worker's accepted requests in bounded chunks.
 *
 * <p>Only requests with all rows published enter a covering checkpoint's receipt set.
 */
final class HttpServerReader implements SourceReader<SeaTunnelRow, Split> {
    private static final int ROWS_PER_POLL = 32;

    private final Context context;
    private final HttpServerConfig config;
    private final String table;
    private final HttpServerLedger ledger;
    private final HttpServerTransport transport;
    private final AtomicBoolean closed = new AtomicBoolean();

    private volatile boolean assigned;
    private volatile boolean noMore;
    private boolean started;
    private boolean eof;
    private volatile Request active;
    private int offset;

    HttpServerReader(HttpServerConfig config, Context context, String table) {
        this.config = config;
        this.context = context;
        this.table = table;
        ledger = new HttpServerLedger(config);
        transport = new HttpServerTransport(config, ledger);
    }

    @Override
    public void open() {}

    /**
     * Binds the owned port, then publishes at most 32 rows per poll.
     *
     * <p>HTTP waits never hold the collector lock or run on the engine task.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws IOException {
        if (eof || closed.get()) {
            return;
        }
        if (!assigned) {
            if (noMore) {
                eof = true;
                context.signalNoMoreElement();
            }
            return;
        }
        if (!started) {
            transport.start();
            started = true;
        }
        transport.checkFailure();
        synchronized (collector.getCheckpointLock()) {
            if (closed.get()) {
                return;
            }
            Request request = active;
            if (request == null) {
                request = ledger.take();
                if (request == null) {
                    return;
                }
                active = request;
                offset = 0;
            }
            publish(request, collector);
        }
    }

    private void publish(Request request, Collector<SeaTunnelRow> collector) {
        List<Object> rows = request.rows;
        int end = Math.min(rows.size(), offset + ROWS_PER_POLL);
        while (offset < end && !closed.get()) {
            Object data = rows.get(offset);
            boolean text = data instanceof String;
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                request.receipt.id,
                                offset,
                                request.method,
                                request.path,
                                request.mediaType,
                                text ? data : null,
                                text ? null : data
                            });
            row.setTableId(table);
            collector.collect(row);
            offset++;
        }
        if (offset == rows.size()) {
            ledger.emitted(request);
            active = null;
        } else if (closed.get()) {
            active = null;
        }
    }

    /**
     * Saves scoped fully emitted receipts and associates them with this particular checkpoint.
     *
     * <p>Queued and partial request bodies cannot be restored. Producers may retry those
     * identities.
     */
    @Override
    public List<Split> snapshotState(long checkpointId) {
        return assigned
                ? List.of(new Split(config.scope, ledger.snapshot(checkpointId)))
                : List.of();
    }

    /**
     * Allows waiting HTTP handlers to reply only for requests covered by this exact checkpoint.
     *
     * <p>This hook does not assert any downstream external commit.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        ledger.checkpointComplete(checkpointId);
    }

    /**
     * Discards membership for an aborted checkpoint.
     *
     * <p>A later, independently captured barrier can still cover a fully emitted request.
     */
    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        ledger.checkpointAborted(checkpointId);
    }

    /**
     * Restores recent receipts before the worker can accept another connection.
     *
     * <p>The split scope binds acknowledgements to their original listener and options.
     */
    @Override
    public synchronized void addSplits(List<Split> splits) {
        if (splits.isEmpty() || closed.get()) {
            return;
        }
        if (assigned || splits.size() != 1) {
            throw new IllegalArgumentException("HttpServer source: expected one listener split");
        }
        Split split = splits.get(0);
        validate(config, split);
        ledger.restore(split.receipts);
        assigned = true;
    }

    static void validate(HttpServerConfig config, Split split) {
        if (split == null || !config.scope.equals(split.scope)) {
            throw new IllegalArgumentException("HttpServer source: checkpoint scope changed");
        }
        HttpServerLedger.validateReceipts(config, split.receipts);
    }

    @Override
    public void handleNoMoreSplits() {
        noMore = true;
    }

    /**
     * Closes sockets and releases waiters while the engine may still be publishing a chunk.
     *
     * <p>Cancellation never acquires the collector checkpoint lock.
     */
    @Override
    public void cancel() {
        if (closed.compareAndSet(false, true)) {
            transport.close();
            ledger.close();
            active = null;
        }
    }

    @Override
    public void close() {
        cancel();
    }
}
