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

package org.apache.seatunnel.connectors.seatunnel.aha;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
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
 * Prepares one complete page off-lock and accepts at most one output row per poll. The collector
 * monitor protects query association, copied snapshots and accepted-prefix commits.
 */
final class AhaReader implements SourceReader<SeaTunnelRow, AhaProgress> {
    private final AhaConfig config;
    private final Context context;
    private final String tableId;
    private final AhaHttps http;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicReference<AhaProgress> assignment = new AtomicReference<>();
    private final ExecutorService network =
            Executors.newSingleThreadExecutor(
                    task -> {
                        Thread thread = new Thread(task, "aha-v1-request");
                        thread.setDaemon(true);
                        return thread;
                    });

    // The poller changes the cursor and active request association. Cancel only interrupts I/O.
    private AhaProgress progress;
    private Request request;
    private boolean sentEof;
    private volatile Future<PreparedPage> pending;
    private PreparedPage prepared;

    AhaReader(AhaConfig config, Context context, String tableId) {
        this.config = config;
        this.context = context;
        this.tableId = tableId;
        http = new AhaHttps(config);
    }

    @Override
    public void open() {}

    /**
     * Leaves pending I/O outside the monitor and returns after at most one accepted output row. An
     * individual downstream collect can still block; yielding permits native barrier handoff.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        synchronized (output.getCheckpointLock()) {
            if (closed.get()) {
                return;
            }
            if (progress == null) {
                AhaProgress initial = assignment.getAndSet(null);
                if (initial == null) {
                    return;
                }
                if (!config.fingerprint.equals(initial.fingerprint)) {
                    throw AhaConfig.invalid("incompatible checkpoint parameters");
                }
                progress = new AhaProgress(initial);
            }
            if (progress.finished) {
                if (!sentEof) {
                    sentEof = true;
                    context.signalNoMoreElement();
                }
                return;
            }
            Future<PreparedPage> active = pending;
            if (active == null) {
                beginPage();
                return;
            }
            if (!active.isDone()) {
                if (request.deadline - System.nanoTime() <= 0) {
                    close();
                    throw request.endpoint.problem("request deadline exceeded");
                }
                return;
            }
            if (prepared == null) {
                PreparedPage ready = result(active);
                if (closed.get()) {
                    return;
                }
                if (request.discovery) {
                    acceptParents(ready.page);
                    finishRequest();
                    return;
                }
                progress.data.validate(request.endpoint, ready.page, config);
                if (!progress.data.matches(ready.page, ready.digest)) {
                    throw request.endpoint.problem("checkpointed page changed");
                }
                prepared = ready;
            }
            apply(output);
        }
    }

    /**
     * The framework invokes snapshots under the same collector monitor as pollNext. Detached
     * progress copies include owned digest arrays, never tokens or provider payloads.
     */
    @Override
    public List<AhaProgress> snapshotState(long checkpointId) {
        AhaProgress state = progress == null ? assignment.get() : progress;
        return state == null
                ? Collections.emptyList()
                : Collections.singletonList(new AhaProgress(state));
    }

    @Override
    public void addSplits(List<AhaProgress> splits) {
        if (splits.size() != 1) {
            throw AhaConfig.invalid("expected one assigned crawl split");
        }
        assignment.compareAndSet(null, new AhaProgress(splits.get(0)));
    }

    @Override
    public void handleNoMoreSplits() {}

    /**
     * No external acknowledgement is deferred to completion: the collector and copied private
     * progress already define the accepted prefix, so this callback has no provider-side action.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    /**
     * Makes closure sticky from the engine thread without acquiring the collector monitor. Raw
     * socket abort and worker interruption do not wait for a downstream collect to return.
     */
    @Override
    public void cancel() {
        close();
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            http.close();
            Future<?> active = pending;
            if (active != null) {
                active.cancel(true);
            }
            network.shutdownNow();
        }
    }

    /**
     * Associates one immutable request with the poller's resource, parent and current page. Launch
     * never clears a checkpointed prefix; the refetched whole page must first match it.
     */
    private void beginPage() throws IOException {
        AhaResource resource = config.resources.get(progress.index);
        boolean discovery =
                resource.parent != null && progress.parentIndex == progress.parents.size();
        if (discovery && progress.discoveryDone) {
            progress.nextResource(config.resources.size());
            return;
        }
        AhaResource endpoint = discovery ? resource.parent : resource;
        String parent =
                resource.parent != null && !discovery
                        ? progress.parents.get(progress.parentIndex)
                        : null;
        int pageIndex = discovery ? progress.discovery.page : progress.data.page;
        String target = endpoint.target(pageIndex, config.pageSize, parent);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.totalTimeout);
        request = new Request(endpoint, parent, discovery, deadline);
        try {
            pending =
                    network.submit(
                            () -> {
                                AhaResource.Page page = http.get(endpoint, target, deadline);
                                PreparedPage ready = prepare(page, endpoint, parent, discovery);
                                if (deadline - System.nanoTime() <= 0) {
                                    throw endpoint.problem("request deadline exceeded");
                                }
                                return ready;
                            });
        } catch (RejectedExecutionException e) {
            if (!closed.get()) {
                throw endpoint.problem("HTTPS worker is unavailable");
            }
        }
    }

    private PreparedPage result(Future<PreparedPage> active) throws Exception {
        try {
            return active.get();
        } catch (CancellationException e) {
            if (!closed.get()) {
                throw request.endpoint.problem("HTTPS request canceled unexpectedly");
            }
        } catch (ExecutionException e) {
            if (!closed.get()) {
                if (e.getCause() instanceof IOException) {
                    throw (IOException) e.getCause();
                }
                throw request.endpoint.problem("unexpected HTTPS request failure");
            }
        }
        return null;
    }

    /**
     * Collects before committing the durable prefix; final row and cursor advancement are atomic.
     * The whole restored page has been admitted before any empty or completed-page transition.
     */
    private void apply(Collector<SeaTunnelRow> output) {
        if (closed.get()) {
            return;
        }
        if (progress.data.acceptedRows < prepared.rows.size()) {
            output.collect(prepared.rows.get(progress.data.acceptedRows));
            progress.data.accept(prepared.digest);
        }
        if (progress.data.acceptedRows == prepared.rows.size()) {
            AhaResource.Page page = prepared.page;
            progress.data.advance(page);
            if (page.last()) {
                if (request.endpoint.parent == null) {
                    progress.nextResource(config.resources.size());
                } else {
                    progress.parentIndex++;
                    progress.data = new AhaProgress.Scan();
                }
            }
            finishRequest();
        }
    }

    private void finishRequest() {
        prepared = null;
        pending = null;
        request = null;
    }

    /**
     * Uses the same native object JSON representation as the original source, now off-lock.
     * Discovery retains only metadata/IDs; no unused parent JSON payload is rendered or hashed.
     */
    private PreparedPage prepare(
            AhaResource.Page page, AhaResource endpoint, String parent, boolean discovery) {
        if (discovery) {
            return new PreparedPage(page, Collections.emptyList(), null);
        }
        List<SeaTunnelRow> rows = new ArrayList<>(page.records.size());
        for (AhaResource.Record record : page.records) {
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                endpoint.key(), record.id, parent, record.data.toString()
                            });
            row.setTableId(tableId);
            rows.add(row);
        }
        return new PreparedPage(page, rows, digest(page, rows));
    }

    /**
     * Frames complete metadata and ordered output values without a lossy charset encoder. Null
     * tags, counts and explicit UTF-16 code units cover accepted and unaccepted page content.
     */
    private static byte[] digest(AhaResource.Page page, List<SeaTunnelRow> rows) {
        MessageDigest hash;
        try {
            hash = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
        integer(hash, page.index);
        integer(hash, page.totalPages);
        integer(hash, page.totalRows);
        integer(hash, rows.size());
        for (SeaTunnelRow row : rows) {
            integer(hash, row.getArity());
            for (Object value : row.getFields()) {
                hash.update((byte) (value == null ? 0 : 1));
                if (value != null) {
                    String text = (String) value;
                    integer(hash, text.length());
                    for (int i = 0; i < text.length(); i++) {
                        char unit = text.charAt(i);
                        hash.update((byte) (unit >>> 8));
                        hash.update((byte) unit);
                    }
                }
            }
        }
        return hash.digest();
    }

    private static void integer(MessageDigest hash, int value) {
        hash.update((byte) (value >>> 24));
        hash.update((byte) (value >>> 16));
        hash.update((byte) (value >>> 8));
        hash.update((byte) value);
    }

    /**
     * Consumes a complete parent page independently of selected parent output, under the collector
     * monitor. Child scopes retain this bounded ID page until every parent has been processed.
     */
    private void acceptParents(AhaResource.Page page) throws IOException {
        AhaResource endpoint = request.endpoint;
        progress.discovery.validate(endpoint, page, config);
        List<String> upcoming = new ArrayList<>(page.records.size());
        for (AhaResource.Record entry : page.records) {
            if (!progress.discoveredIds.add(AhaConfig.digest(entry.id))) {
                throw endpoint.problem("parent discovery repeated a provider ID");
            }
            if (progress.discoveredIds.size() > config.maxParents) {
                throw endpoint.problem("parent discovery exceeds max_parents");
            }
            upcoming.add(entry.id);
        }
        progress.parents = upcoming;
        progress.parentIndex = 0;
        progress.discovery.advance(page);
        progress.discoveryDone = page.last();
    }

    /**
     * Captures the exact endpoint/parent and deadline associated with one worker result. Only the
     * poller changes this association; cancellation interrupts I/O without mutating it.
     */
    private static final class Request {
        final AhaResource endpoint;
        final String parentId;
        final boolean discovery;
        final long deadline;

        Request(AhaResource endpoint, String parentId, boolean discovery, long deadline) {
            this.endpoint = endpoint;
            this.parentId = parentId;
            this.discovery = discovery;
            this.deadline = deadline;
        }
    }
    /**
     * Owns one bounded response and its already-rendered rows until the final accepted transition.
     * Digest bytes are copied when entering durable progress and never exposed by a snapshot.
     */
    private static final class PreparedPage {
        private final AhaResource.Page page;
        private final List<SeaTunnelRow> rows;
        private final byte[] digest;

        private PreparedPage(AhaResource.Page page, List<SeaTunnelRow> rows, byte[] digest) {
            this.page = page;
            this.rows = rows;
            this.digest = digest;
        }
    }
}
