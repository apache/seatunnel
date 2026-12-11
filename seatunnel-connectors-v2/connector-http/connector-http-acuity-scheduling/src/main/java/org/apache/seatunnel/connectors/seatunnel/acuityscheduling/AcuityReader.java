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

package org.apache.seatunnel.connectors.seatunnel.acuityscheduling;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Emits one validated row per poll and checkpoints the accepted prefix of an unfinished query.
 * Resource/window advancement follows its final successful collect; restore verifies the whole
 * response before skipping.
 */
final class AcuityReader implements SourceReader<SeaTunnelRow, AcuityProgress> {
    private final AcuityConfig config;
    private final Context context;
    private final String tableId;
    private final AcuityHttp http;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicReference<AcuityProgress> received = new AtomicReference<>();
    private final ExecutorService worker =
            Executors.newSingleThreadExecutor(
                    call -> {
                        Thread thread = new Thread(call, "acuity-source-https");
                        thread.setDaemon(true);
                        return thread;
                    });

    // Only the polling thread advances the crawl. Snapshotting uses the collector checkpoint lock.
    private AcuityProgress progress;
    private AcuityResource inFlightResource;
    private AcuityProgress.Window inFlightWindow;
    private long deadline;
    private boolean signaled;
    // Prepared rows are poller-owned. Only the durable prefix enters checkpoint state; restore
    // verifies the entire response before skipping the rows already accepted by that checkpoint.
    private PreparedResponse prepared;
    private volatile Future<JsonNode> inFlight;

    AcuityReader(AcuityConfig config, Context context, String tableId) {
        this.config = config;
        this.context = context;
        this.tableId = tableId;
        http = new AcuityHttp(config);
    }

    @Override
    public void open() {}

    /**
     * Waits for network and prepares complete responses outside the barrier monitor. Each return
     * after a successful collect reaches the engine's handoff before another row can be emitted.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> collector) throws Exception {
        if (closed.get()) {
            return;
        }
        Future<JsonNode> pending;
        synchronized (collector.getCheckpointLock()) {
            if (closed.get()) {
                return;
            }
            if (progress == null) {
                AcuityProgress split = received.getAndSet(null);
                if (split == null) {
                    return;
                }
                if (!config.fingerprint.equals(split.fingerprint)) {
                    throw AcuityConfig.invalid("incompatible crawl checkpoint");
                }
                progress = new AcuityProgress(split);
            }
            if (progress.finished) {
                if (!signaled) {
                    signaled = true;
                    context.signalNoMoreElement();
                }
                return;
            }
            if (prepared != null) {
                emit(collector);
                return;
            }
            pending = inFlight;
            if (pending == null) {
                launch();
                return;
            }
            if (!pending.isDone()) {
                if (deadline - System.nanoTime() <= 0) {
                    close();
                    throw inFlightResource.failure("request deadline exceeded");
                }
                return;
            }
        }
        JsonNode body = result(pending);
        if (closed.get()) {
            return;
        }
        PreparedResponse response = prepare(body);
        synchronized (collector.getCheckpointLock()) {
            if (closed.get()) {
                return;
            }
            // Verification precedes even empty/saturated transitions: remote mutation must never
            // erase an accepted prefix, silently resplit it, or emit a changed unaccepted tail.
            if (progress.acceptedRows > 0
                    && (response.saturated
                            || progress.acceptedRows >= response.rows.size()
                            || !Arrays.equals(progress.responseDigest, response.digest))) {
                throw inFlightResource.failure("checkpointed response changed before resume");
            }
            inFlight = null;
            if (response.saturated) {
                if (inFlightWindow.singleDay()) {
                    throw inFlightResource.failure(
                            "single-day window "
                                    + inFlightWindow.start
                                    + " reached max_date_results and may be truncated");
                }
                progress.subdivide();
                progress.completedRequests++;
            } else if (response.rows.isEmpty()) {
                completeResponse();
            } else {
                prepared = response;
                emit(collector);
            }
        }
    }

    @Override
    public List<AcuityProgress> snapshotState(long checkpointId) {
        AcuityProgress state = progress == null ? received.get() : progress;
        return state == null
                ? Collections.emptyList()
                : Collections.singletonList(new AcuityProgress(state));
    }

    @Override
    public void addSplits(List<AcuityProgress> splits) {
        if (splits.size() != 1) {
            throw AcuityConfig.invalid("expected one assigned crawl split");
        }
        received.compareAndSet(null, splits.get(0));
    }

    @Override
    public void handleNoMoreSplits() {}

    /**
     * Aborts without acquiring the collector monitor. Cancellation is sticky even before the
     * request worker starts, and raw-socket ownership remains with the transport through TLS
     * cleanup.
     */
    @Override
    public void cancel() {
        close();
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            http.close();
            Future<?> pending = inFlight;
            if (pending != null) {
                pending.cancel(true);
            }
            worker.shutdownNow();
        }
    }

    /**
     * Snapshots already own copied query progress; completion has no external acknowledgement or
     * connector-retained state to release.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    private void launch() throws IOException {
        AcuityResource resource = config.resources.get(progress.resourceIndex);
        AcuityProgress.Window window =
                resource.dated ? progress.nextWindow(config.windowDays) : null;
        if (resource.dated && window == null) {
            progress.nextResource(config);
            return;
        }
        if (progress.completedRequests >= config.maxRequests) {
            throw resource.failure("max_requests reached before the crawl finished");
        }
        String target = resource.request(window, config);
        long expires = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.totalTimeout);
        inFlightResource = resource;
        inFlightWindow = window;
        deadline = expires;
        try {
            inFlight = worker.submit(() -> http.list(resource, target, expires));
        } catch (RejectedExecutionException e) {
            if (!closed.get()) {
                throw resource.failure("HTTPS request worker is unavailable");
            }
        }
    }

    private JsonNode result(Future<JsonNode> pending) throws Exception {
        try {
            return pending.get();
        } catch (CancellationException e) {
            if (!closed.get()) {
                throw inFlightResource.failure("HTTPS request canceled unexpectedly");
            }
        } catch (ExecutionException e) {
            if (!closed.get()) {
                if (e.getCause() instanceof IOException) {
                    throw (IOException) e.getCause();
                }
                throw inFlightResource.failure("unexpected HTTPS request error");
            }
        }
        return null;
    }

    /**
     * Validates and renders a whole accepted response before output. Saturated probes with no
     * accepted prefix retain their original no-identity-validation/no-output behavior.
     */
    private PreparedResponse prepare(JsonNode body) throws IOException {
        boolean saturated = inFlightWindow != null && body.size() >= config.dateLimit;
        if (saturated && progress.acceptedRows == 0) {
            return new PreparedResponse(Collections.emptyList(), null, true);
        }
        List<SeaTunnelRow> rows = new ArrayList<>();
        List<String> rendered = new ArrayList<>();
        String from = inFlightWindow == null ? null : inFlightWindow.start.toString();
        String to = inFlightWindow == null ? null : inFlightWindow.end.toString();
        for (JsonNode object : body) {
            if (closed.get()) {
                throw inFlightResource.failure("request canceled");
            }
            String data = object.toString();
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                inFlightResource.name,
                                inFlightResource.identity(object, data),
                                from,
                                to,
                                data
                            });
            row.setTableId(tableId);
            rows.add(row);
            rendered.add(data);
        }
        return new PreparedResponse(rows, AcuityResource.responseDigest(rendered), saturated);
    }

    /**
     * Collect and prefix advancement share the snapshot monitor. The final row commits the next
     * query and clears its prefix atomically, so a completed checkpoint never replays that prefix.
     */
    private void emit(Collector<SeaTunnelRow> collector) {
        int index = progress.acceptedRows;
        collector.collect(prepared.rows.get(index));
        progress.acceptedRows = index + 1;
        if (progress.acceptedRows == prepared.rows.size()) {
            completeResponse();
            prepared = null;
        } else if (index == 0) {
            progress.responseDigest = prepared.digest.clone();
        }
    }

    private void completeResponse() {
        if (inFlightWindow == null) {
            progress.nextResource(config);
        } else {
            progress.completeWindow();
        }
        progress.completedRequests++;
        progress.acceptedRows = 0;
        progress.responseDigest = null;
    }

    /**
     * Poller-owned complete response. Rendered rows and the whole-response digest are prepared
     * outside the checkpoint lock; durable state contains only an index and a copied digest.
     */
    private static final class PreparedResponse {
        final List<SeaTunnelRow> rows;
        final byte[] digest;
        final boolean saturated;

        PreparedResponse(List<SeaTunnelRow> rows, byte[] digest, boolean saturated) {
            this.rows = rows;
            this.digest = digest;
            this.saturated = saturated;
        }
    }
}
