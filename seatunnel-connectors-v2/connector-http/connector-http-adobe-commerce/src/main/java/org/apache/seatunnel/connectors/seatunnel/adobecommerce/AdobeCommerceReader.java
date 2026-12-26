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
package org.apache.seatunnel.connectors.seatunnel.adobecommerce;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Owns one decoded page and publishes at most one accepted row per poll. Full-page preparation
 * occurs off checkpoint locks; the emitted index and page transition follow successful collection.
 */
final class AdobeCommerceReader implements SourceReader<SeaTunnelRow, AdobeCommerceSplit> {
    /**
     * One accepted row releases the checkpoint monitor before the next downstream throttle wait. A
     * larger decoded batch can outlast a valid checkpoint timeout despite fast network retrieval.
     */
    private static final int ROWS_PER_POLL = 1;

    private final Context context;
    private final AdobeCommerceSettings settings;
    /**
     * Serializes assignment and durable snapshot progress. Publication takes the collector monitor
     * first; request cancellation never waits on either this lock or a downstream collector call.
     */
    private final Object stateLock = new Object();
    /**
     * Protects worker/request ownership against open and cancel races. It is never acquired while
     * waiting for HTTP or downstream data, keeping checkpoint state separate from request shutdown.
     */
    private final Object requestLock = new Object();

    private volatile boolean closed;
    private boolean inputEnded;
    private boolean ended;
    /**
     * Accepted durable progress, guarded by stateLock. Collection acquires the collector monitor
     * first and advances this position only after that row has been accepted by the real collector.
     */
    private AdobeCommerceSplit position;

    private AdobeCommerceTransport transport;
    private ExecutorService executor;
    private volatile Fetch fetch;
    /**
     * Fully validated immutable worker result retained only while its page is being published. It
     * is excluded from checkpoint state; restoration re-fetches and verifies the original full
     * page.
     */
    private Page ready;

    AdobeCommerceReader(AdobeCommerceSettings settings, Context context) {
        this.settings = settings;
        this.context = context;
    }

    @Override
    public void open() {
        synchronized (requestLock) {
            if (!closed && executor == null && context.getIndexOfSubtask() == 0) {
                transport = new AdobeCommerceTransport(settings);
                executor =
                        Executors.newSingleThreadExecutor(
                                task ->
                                        AdobeCommerceTransport.thread(
                                                task, "adobe-commerce-reader"));
            }
        }
    }

    /**
     * Fetches and validates a page on the owned worker without taking the checkpoint monitor.
     * Publication accepts one row per call, allowing native barrier handoff between throttled rows.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        AdobeCommerceResource resource;
        synchronized (stateLock) {
            if (closed || ended) {
                return;
            }
            if (position == null && inputEnded
                    || position != null && position.resource == settings.resources.size()) {
                ended = true;
                context.signalNoMoreElement();
                return;
            }
            if (position == null) {
                return;
            }
            resource = settings.resources.get(position.resource);
        }
        if (ready == null && !pollPage(resource)) {
            return;
        }
        synchronized (output.getCheckpointLock()) {
            synchronized (stateLock) {
                collect(output);
            }
        }
    }

    /**
     * Copies only accepted durable progress while stateLock is held, excluding decoded payloads.
     * Collector serialization surrounds this call at a barrier, and all mutable arrays/history are
     * copied.
     */
    @Override
    public List<AdobeCommerceSplit> snapshotState(long checkpointId) {
        synchronized (stateLock) {
            return position == null
                    ? Collections.emptyList()
                    : Collections.singletonList(position.copy());
        }
    }

    /**
     * Admits exactly one compatible scan on reader zero and copies its mutable checkpoint fields. A
     * terminal assignment remains terminal; no early restore silently replaces the frozen query
     * window.
     */
    @Override
    public void addSplits(List<AdobeCommerceSplit> splits) {
        synchronized (stateLock) {
            if (splits.size() != 1 || context.getIndexOfSubtask() != 0 || position != null) {
                throw new IllegalStateException("Invalid AdobeCommerce reader assignment");
            }
            AdobeCommerceSplit assigned = splits.get(0);
            settings.verify(assigned);
            position = assigned.copy();
        }
    }

    @Override
    public void handleNoMoreSplits() {
        synchronized (stateLock) {
            inputEnded = true;
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    @Override
    public void cancel() {
        synchronized (requestLock) {
            closed = true;
            if (transport != null) {
                transport.close();
            }
            Fetch pending = fetch;
            if (pending != null) {
                pending.result.cancel(true);
            }
            if (executor != null) {
                executor.shutdownNow();
            }
        }
    }

    @Override
    public void close() {
        cancel();
    }

    /**
     * Owns one in-flight page at a time and polls its Future briefly without checkpoint locks. The
     * same deadline covers attempts and preparation, and errors omit provider-controlled causes.
     */
    private boolean pollPage(AdobeCommerceResource resource) throws Exception {
        Fetch current = fetch;
        if (current == null) {
            AdobeCommerceSplit request;
            synchronized (stateLock) {
                request = position.copy();
            }
            synchronized (requestLock) {
                if (closed) {
                    return false;
                }
                long deadline =
                        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(settings.pageDeadline);
                current =
                        new Fetch(
                                deadline, executor.submit(() -> read(resource, request, deadline)));
                fetch = current;
            }
        }
        try {
            ready = current.result.get(5, TimeUnit.MILLISECONDS);
        } catch (TimeoutException timeout) {
            if (!closed && current.deadline - System.nanoTime() <= 0) {
                cancel();
                throw resource.error("page deadline exceeded");
            }
            return false;
        } catch (ExecutionException ex) {
            if (closed) {
                return false;
            }
            if (ex.getCause() instanceof AdobeCommerceResource.Failure) {
                throw (AdobeCommerceResource.Failure) ex.getCause();
            }
            throw resource.error("request could not be completed");
        } catch (CancellationException ex) {
            if (closed) {
                return false;
            }
            throw resource.error("request was canceled");
        }
        fetch = null;
        return !closed;
    }

    /**
     * Validates the complete response and constructs exact-content and ID-set hashes off task
     * locks. Restored partial pages must match before any saved prefix is skipped or a new row is
     * accepted.
     */
    private Page read(AdobeCommerceResource resource, AdobeCommerceSplit state, long deadline)
            throws InterruptedException {
        JsonNode root = transport.fetch(resource, resource.target(settings, state), deadline);
        List<JsonNode> records = resource.records(root, settings.limit);
        boolean hasNext = resource.hasNext(root, state.page, records.size(), settings);
        List<SeaTunnelRow> rows = new ArrayList<>(records.size());
        Set<String> ids = new TreeSet<>();
        MessageDigest content = AdobeCommerceSettings.digest();
        hashCount(content, records.size());
        for (JsonNode item : records) {
            transport.needTime(resource, deadline);
            if (!item.isObject()) {
                throw resource.error("invalid resource row");
            }
            resource.verifyWindow(item, settings.start, state.end);
            String id = resource.id(item);
            if (!ids.add(id)) {
                throw resource.error("repeated resource identity in a page");
            }
            String encoded = item.toString();
            hashString(content, encoded);
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {resource.label(), id, encoded});
            row.setTableId(TablePath.DEFAULT.getFullName());
            rows.add(row);
        }

        byte[] pageDigest = content.digest();
        if (state.emitted != 0
                && (rows.size() <= state.emitted
                        || !MessageDigest.isEqual(pageDigest, state.digest))) {
            throw resource.error("checkpointed page changed during recovery");
        }
        MessageDigest stableIds = AdobeCommerceSettings.digest();
        hashCount(stableIds, ids.size());
        for (String id : ids) {
            hashString(stableIds, id);
        }
        String fingerprint = Base64.getEncoder().encodeToString(stableIds.digest());
        if (!ids.isEmpty() && state.history.contains(fingerprint)) {
            throw resource.error("pagination repeated a previous page");
        }
        transport.needTime(resource, deadline);
        return new Page(rows, pageDigest, fingerprint, hasNext);
    }

    /**
     * Commits one accepted row and any final page transition with collector and state locks held. A
     * failed collect leaves its index unchanged; a completed page resets the partial digest
     * atomically.
     */
    private void collect(Collector<SeaTunnelRow> output) {
        int end = Math.min(position.emitted + ROWS_PER_POLL, ready.rows.size());
        while (!closed && position.emitted < end) {
            output.collect(ready.rows.get(position.emitted));
            position.digest = ready.digest;
            position.emitted++;
        }
        if (!closed && position.emitted == ready.rows.size()) {
            position.finish(ready.more, ready.fingerprint);
            ready = null;
        }
    }

    /**
     * Frames the exact UTF-16 units, including lone units accepted from JSON escapes. Charset
     * encoders can replace distinct malformed pairs identically and would hide page changes.
     */
    private static void hashString(MessageDigest digest, String value) {
        hashCount(digest, value.length());
        for (int index = 0; index < value.length(); index++) {
            char unit = value.charAt(index);
            digest.update((byte) (unit >>> 8));
            digest.update((byte) unit);
        }
    }

    /**
     * Uses a fixed-width count before each collection or string so concatenated values have an
     * unambiguous boundary without relying on delimiter characters or replacement encodings.
     */
    private static void hashCount(MessageDigest digest, int count) {
        digest.update((byte) (count >>> 24));
        digest.update((byte) (count >>> 16));
        digest.update((byte) (count >>> 8));
        digest.update((byte) count);
    }

    /**
     * Pairs the sole pending page future with its absolute fetch/decode deadline. No second request
     * is queued while this result is outstanding, and cancellation interrupts its owned worker
     * task.
     */
    private static final class Fetch {
        private final long deadline;
        private final Future<Page> result;

        private Fetch(long deadline, Future<Page> result) {
            this.deadline = deadline;
            this.result = result;
        }
    }

    /**
     * Carries a complete off-lock validated page, its exact-content hash and finite pagination
     * result. The task thread alone consumes these rows; checkpoint snapshots retain only durable
     * scan progress.
     */
    private static final class Page {
        private final List<SeaTunnelRow> rows;
        private final byte[] digest;
        private final String fingerprint;
        private final boolean more;

        private Page(List<SeaTunnelRow> rows, byte[] digest, String fingerprint, boolean more) {
            this.rows = rows;
            this.digest = digest;
            this.fingerprint = fingerprint;
            this.more = more;
        }
    }
}
