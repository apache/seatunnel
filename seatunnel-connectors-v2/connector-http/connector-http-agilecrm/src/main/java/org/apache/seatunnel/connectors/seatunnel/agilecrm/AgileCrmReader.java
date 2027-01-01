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

package org.apache.seatunnel.connectors.seatunnel.agilecrm;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.connectors.seatunnel.agilecrm.AgileCrmClient.fail;

/**
 * Owns off-lock page preparation and one-row checkpoint handoffs. Collector then traversal lock
 * serializes each acceptance with its snapshottable prefix; only the final accepted row advances
 * the page cursor. Cancellation never waits for those locks.
 */
final class AgileCrmReader implements SourceReader<SeaTunnelRow, AgileCrmTraversal> {
    private final AgileCrmSettings config;
    private final Context context;
    private final String tableId;
    private final AgileCrmClient http;
    private final Object traversalLock = new Object();
    private final ExecutorService requests =
            Executors.newSingleThreadExecutor(
                    work -> {
                        Thread thread = new Thread(work, "seatunnel-agilecrm-http");
                        thread.setDaemon(true);
                        return thread;
                    });

    private AgileCrmTraversal traversal;
    // Worker results are fully decoded before publication; cancel can independently interrupt them.
    private volatile Future<AgileCrmPage> inFlight;
    private AgileCrmResource requestResource;
    private long until;
    private volatile boolean stopping;
    private boolean endReported;
    // Prepared page data never enters checkpoint state; only its accepted count/hash do.
    private AgileCrmPage prepared;
    private List<String> preparedHashes;
    private String nextDigest;
    private int nextRow;

    AgileCrmReader(AgileCrmSettings config, Context context, String tableId) {
        this.config = config;
        this.context = context;
        this.tableId = tableId;
        http = new AgileCrmClient(config);
    }

    @Override
    public void open() {}

    /**
     * Returns after one accepted row so the engine can hand its checkpoint lock to pending
     * barriers.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (cancelled() || endReported) {
            return;
        }
        boolean missing;
        boolean completed;
        synchronized (traversalLock) {
            missing = traversal == null;
            completed = !missing && traversal.finished;
            if (!missing && !completed && inFlight == null) {
                submit(traversal.nextRequest(config), traversal.parentId(), traversal.discovery);
                return;
            }
        }
        if (completed) {
            synchronized (output.getCheckpointLock()) {
                synchronized (traversalLock) {
                    if (!cancelled()) {
                        endReported = true;
                        context.signalNoMoreElement();
                    }
                }
            }
        } else if (prepared != null || (!missing && inFlight.isDone())) {
            collectPage(output);
        } else {
            if (!missing && System.nanoTime() - until >= 0L) {
                cancel();
                throw fail(requestResource, "request deadline exceeded");
            }
            Thread.sleep(10);
        }
    }

    @Override
    public List<AgileCrmTraversal> snapshotState(long checkpointId) {
        synchronized (traversalLock) {
            return traversal == null
                    ? Collections.emptyList()
                    : Collections.singletonList(traversal.snapshot());
        }
    }

    /**
     * Accepts one matching traversal, including a terminal or partly accepted page snapshot.
     *
     * <p>A reader without an assigned split must continue waiting rather than signal completion.
     */
    @Override
    public void addSplits(List<AgileCrmTraversal> splits) {
        synchronized (traversalLock) {
            for (AgileCrmTraversal restored : splits) {
                if (traversal != null || !config.stateKey().equals(restored.stateKey)) {
                    throw AgileCrmSettings.invalid(
                            "received an incompatible or duplicate scan split");
                }
                traversal = restored;
            }
        }
    }

    @Override
    public void handleNoMoreSplits() {
        // A checkpoint with no assigned split must still wait. An assigned terminal split ends.
    }

    /**
     * No external cursor acknowledgement is required when a checkpoint becomes durable.
     *
     * <p>Accepted-row state is already captured by the snapshot boundary.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    @Override
    public void cancel() {
        stopping = true;
        http.close();
        Future<AgileCrmPage> request = inFlight;
        if (request != null) {
            request.cancel(true);
        }
        requests.shutdownNow();
    }

    @Override
    public void close() {
        cancel();
    }

    /**
     * Owns one request deadline through complete page decoding, without collector lock ownership.
     */
    private void submit(AgileCrmResource.Request request, Long parent, boolean discovering)
            throws AgileCrmClient.ReadFailure {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.timeoutMillis);
        until = deadline;
        requestResource = request.resource;
        try {
            inFlight =
                    requests.submit(
                            () -> {
                                AgileCrmPage page =
                                        AgileCrmPage.parse(
                                                config,
                                                request.resource,
                                                parent,
                                                discovering,
                                                tableId,
                                                http.retrieve(request, deadline));
                                AgileCrmClient.timeRemaining(request.resource, deadline);
                                return page;
                            });
        } catch (RejectedExecutionException e) {
            if (!stopping) {
                throw fail(request.resource, "could not schedule a request");
            }
        }
    }

    /**
     * Prepares and verifies the entire response off-lock, then accepts at most one row atomically.
     */
    private void collectPage(Collector<SeaTunnelRow> output) throws Exception {
        if (prepared == null) {
            AgileCrmPage page;
            try {
                page = inFlight.get();
            } catch (CancellationException e) {
                if (stopping) {
                    return;
                }
                throw fail(requestResource, "request cancelled");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof AgileCrmClient.ReadFailure) {
                    throw (AgileCrmClient.ReadFailure) e.getCause();
                }
                throw fail(requestResource, "request failed");
            }
            nextDigest = traversal.checkNext(requestResource, page.next());
            preparedHashes = traversal.verifiedPrefixes(requestResource, page.rows);
            nextRow = traversal.acceptedCount();
            prepared = page;
        }
        synchronized (output.getCheckpointLock()) {
            synchronized (traversalLock) {
                if (cancelled()) {
                    return;
                }
                if (traversal.discovery) {
                    traversal.discover(requestResource, prepared.parents);
                } else if (nextRow < prepared.rows.size()) {
                    output.collect(prepared.rows.get(nextRow));
                    // Acceptance must be recorded even if cancellation arrived during collect.
                    traversal.accepted(preparedHashes.get(nextRow));
                    nextRow++;
                }
                if (traversal.discovery || nextRow == prepared.rows.size()) {
                    traversal.advance(config.resource, prepared.next(), nextDigest);
                    prepared = null;
                    preparedHashes = null;
                    nextDigest = null;
                    inFlight = null;
                }
            }
        }
    }

    private boolean cancelled() {
        return stopping || Thread.currentThread().isInterrupted();
    }
}
