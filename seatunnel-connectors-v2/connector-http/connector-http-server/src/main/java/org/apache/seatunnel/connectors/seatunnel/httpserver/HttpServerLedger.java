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

import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerConfig.Ack;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.regex.Pattern;

/**
 * Owns bounded request payloads and the source acknowledgement state.
 *
 * <p>Network waiters hold no monitor. Checkpoint callbacks can only release requests selected by
 * that exact checkpoint.
 */
final class HttpServerLedger {
    static final Pattern REQUEST_ID = Pattern.compile("[A-Za-z0-9._:-]{1,128}");
    private static final Pattern DIGEST = Pattern.compile("[0-9a-f]{64}");
    private static final int MAX_TRACKED_CHECKPOINTS = 64;

    private final HttpServerConfig config;
    private final Map<String, Request> pending = new LinkedHashMap<>();
    private final Deque<Request> queue = new ArrayDeque<>();
    private final Map<String, Receipt> recent = new LinkedHashMap<>();
    private final Map<Long, List<Request>> checkpoints = new LinkedHashMap<>();
    private int payloadWeight;
    private boolean closed;

    HttpServerLedger(HttpServerConfig config) {
        this.config = config;
    }

    /**
     * Adds one complete decoded request or joins its existing acknowledgement.
     *
     * <p>Each outstanding identity occupies one slot, even after its rows have been emitted.
     */
    synchronized Admission admit(Request request) {
        if (closed) {
            return new Admission(503);
        }
        Receipt completed = recent.get(request.receipt.id);
        if (completed != null) {
            return new Admission(completed.digest.equals(request.receipt.digest) ? 202 : 409);
        }
        Request existing = pending.get(request.receipt.id);
        if (existing != null) {
            return existing.receipt.digest.equals(request.receipt.digest)
                    ? admitted(existing)
                    : new Admission(409);
        }
        if (pending.size() >= config.maxPending
                || request.weight > config.maxBufferBytes - payloadWeight) {
            return new Admission(503);
        }
        pending.put(request.receipt.id, request);
        queue.addLast(request);
        payloadWeight += request.weight;
        return admitted(request);
    }

    private Admission admitted(Request request) {
        return config.mode == Ack.ADMISSION
                ? new Admission(202)
                : new Admission(202, request.acknowledged);
    }

    synchronized Request take() {
        return queue.pollFirst();
    }

    /**
     * Marks a request fully published after the reader has collected its final row.
     *
     * <p>Only bounded receipt metadata remains while waiting for the barrier.
     */
    synchronized void emitted(Request request) {
        if (closed || pending.get(request.receipt.id) != request) {
            return;
        }
        payloadWeight -= request.weight;
        request.rows = null;
        if (config.mode == Ack.ADMISSION) {
            complete(request);
        }
    }

    /**
     * Captures only fully emitted receipts and associates them with this barrier.
     *
     * <p>A failed or aborted checkpoint is never restored by the engine as completed state.
     */
    synchronized List<Receipt> snapshot(long checkpointId) {
        Map<String, Receipt> state = new LinkedHashMap<>(recent);
        List<Request> covered = new ArrayList<>();
        for (Request request : pending.values()) {
            if (request.rows == null) {
                covered.add(request);
                state.put(request.receipt.id, request.receipt);
            }
        }
        trim(state);
        if (!covered.isEmpty()) {
            checkpoints.put(checkpointId, covered);
            if (checkpoints.size() > MAX_TRACKED_CHECKPOINTS) {
                checkpoints.remove(checkpoints.keySet().iterator().next());
            }
        }
        return List.copyOf(state.values());
    }

    /**
     * Releases waiters only after an observed covering checkpoint.
     *
     * <p>Another request with the same ID cannot replace an outstanding entry.
     */
    synchronized void checkpointComplete(long checkpointId) {
        List<Request> covered = checkpoints.remove(checkpointId);
        if (closed || covered == null) {
            return;
        }
        for (Request request : covered) {
            if (pending.get(request.receipt.id) == request) {
                complete(request);
            }
        }
    }

    synchronized void checkpointAborted(long checkpointId) {
        checkpoints.remove(checkpointId);
    }

    private void complete(Request request) {
        pending.remove(request.receipt.id);
        recent.put(request.receipt.id, request.receipt);
        trim(recent);
        request.acknowledged.complete(null);
    }

    private void trim(Map<String, Receipt> entries) {
        while (entries.size() > config.maxRecent) {
            entries.remove(entries.keySet().iterator().next());
        }
    }

    /**
     * Restores the bounded receipt window before the listener can accept any request.
     *
     * <p>Pending sockets and data are deliberately absent from split state.
     */
    synchronized void restore(List<Receipt> receipts) {
        validateReceipts(config, receipts);
        for (Receipt receipt : receipts) {
            recent.put(receipt.id, receipt);
        }
    }

    static void validateReceipts(HttpServerConfig config, List<Receipt> receipts) {
        if (receipts == null || receipts.size() > config.maxRecent) {
            throw invalidCheckpoint();
        }
        Map<String, Receipt> unique = new LinkedHashMap<>();
        for (Receipt receipt : receipts) {
            if (receipt == null
                    || receipt.id == null
                    || receipt.digest == null
                    || !REQUEST_ID.matcher(receipt.id).matches()
                    || !DIGEST.matcher(receipt.digest).matches()
                    || unique.put(receipt.id, receipt) != null) {
                throw invalidCheckpoint();
            }
        }
    }

    private static IllegalArgumentException invalidCheckpoint() {
        return new IllegalArgumentException("HttpServer source: invalid checkpoint receipt state");
    }

    /**
     * Releases request waiters and queued payloads during sticky cancellation.
     *
     * <p>The checkpoint lock and socket operations are both outside this monitor.
     */
    synchronized void close() {
        closed = true;
        for (Request request : pending.values()) {
            request.acknowledged.cancel(false);
        }
        pending.clear();
        queue.clear();
        recent.clear();
        checkpoints.clear();
        payloadWeight = 0;
    }

    /**
     * Records a request's bounded duplicate identity after complete publication.
     *
     * <p>Request headers, payload and credentials are excluded from checkpoint receipts.
     */
    static final class Receipt implements Serializable {
        private static final long serialVersionUID = 1L;
        final String id;
        final String digest;

        Receipt(String id, String digest) {
            this.id = id;
            this.digest = digest;
        }
    }

    /**
     * Transfers validated records from the socket handler to the sole reader.
     *
     * <p>Decoded records are cleared after full emission while a receipt can remain pending.
     */
    static final class Request {
        final Receipt receipt;
        final String method;
        final String path;
        final String mediaType;
        final int weight;
        final CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        List<Object> rows;

        Request(Receipt receipt, String method, String path, String mediaType, List<Object> rows) {
            this.receipt = receipt;
            this.method = method;
            this.path = path;
            this.mediaType = mediaType;
            this.rows = rows;
            weight = HttpServerPayload.weight(rows);
        }
    }

    /**
     * Carries an immediate status or a pending checkpoint acknowledgement.
     *
     * <p>Only the owning HTTP thread may wait on this completion.
     */
    static final class Admission {
        final int status;
        final CompletableFuture<Void> acknowledgement;

        Admission(int status) {
            this(status, null);
        }

        Admission(int status, CompletableFuture<Void> acknowledgement) {
            this.status = status;
            this.acknowledgement = acknowledgement;
        }
    }
}
