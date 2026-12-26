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

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerLedger.Receipt;
import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSource.Split;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Drives exact reader callback ordering around a real HTTP request and serialized checkpoint.
 *
 * <p>The probe runs in the packaged test container beside end-to-end Zeta scenarios.
 */
public final class HttpServerRecoveryProbe {
    private static final String ID = "stable-request";
    private static final String REQUEST =
            IntStream.range(0, 33)
                    .mapToObj(i -> "{\"sequence\":" + i + "}")
                    .collect(Collectors.joining(",", "[", "]"));
    private static final HttpClient CLIENT =
            HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .connectTimeout(Duration.ofSeconds(2))
                    .build();

    private HttpServerRecoveryProbe() {}

    /**
     * Checks emitted-prefix and covering-barrier behavior at an exact poll boundary.
     *
     * <p>HTTP requests take the production parser and admission path.
     */
    public static void main(String[] args) throws Exception {
        HttpServerConfig config;
        try (ServerSocket unused = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            config =
                    new HttpServerConfig(
                            ReadonlyConfig.fromMap(
                                    Map.of(
                                            "port",
                                            unused.getLocalPort(),
                                            "path",
                                            "/ingest",
                                            "ack_timeout_ms",
                                            15000)));
        }
        switch (args[0]) {
            case "barriers":
                exactBarriers(config);
                return;
            case "partial":
                partial(config);
                return;
            case "invalid":
                invalid(config);
                return;
            default:
                throw new AssertionError("Unknown recovery probe mode");
        }
    }

    private static void exactBarriers(HttpServerConfig config) throws Exception {
        Rows rows = new Rows();
        Split saved;
        try (HttpServerReader reader = open(config, new Split(config.scope, List.of()), rows)) {
            CompletableFuture<HttpResponse<Void>> request = send(config, ID, REQUEST);
            collect(reader, rows, 32);
            require(reader.snapshotState(9).get(0).receipts.isEmpty(), "partial request is absent");
            reader.notifyCheckpointComplete(9);
            stillWaiting(request, "partial checkpoint cannot acknowledge a request");

            reader.pollNext(rows);
            exact(rows, 33);
            reader.notifyCheckpointComplete(90);
            stillWaiting(request, "an unrelated completion cannot acknowledge a request");
            require(reader.snapshotState(10).get(0).receipts.size() == 1, "request is now covered");
            reader.notifyCheckpointAborted(10);
            reader.notifyCheckpointComplete(10);
            stillWaiting(request, "an aborted checkpoint cannot acknowledge a request");

            saved = roundTrip(reader.snapshotState(11).get(0));
            stillWaiting(request, "capturing a checkpoint alone cannot acknowledge a request");
            require(
                    saved.receipts.size() == 1 && ID.equals(saved.receipts.get(0).id),
                    "one receipt");
            require(
                    !new String(serialize(saved), StandardCharsets.ISO_8859_1)
                            .contains("\"sequence\""),
                    "checkpoint contains no request bodies");
            reader.notifyCheckpointComplete(11);
            response(request, 202);
        }
        Rows after = new Rows();
        try (HttpServerReader reader = open(config, saved, after)) {
            response(send(config, ID, REQUEST), 202);
            response(send(config, ID, "{}"), 409);
            reader.pollNext(after);
            require(after.values.isEmpty(), "restored acknowledgement consumes no replayed rows");
        }
    }

    private static void partial(HttpServerConfig config) throws Exception {
        Rows prefix = new Rows();
        Split partial;
        CompletableFuture<HttpResponse<Void>> incomplete;
        try (HttpServerReader reader = open(config, new Split(config.scope, List.of()), prefix)) {
            incomplete = send(config, ID, REQUEST);
            collect(reader, prefix, 32);
            exact(prefix, 32);
            partial = roundTrip(reader.snapshotState(3).get(0));
            reader.notifyCheckpointComplete(3);
            require(partial.receipts.isEmpty(), "partial savepoint has no receipt");
            stillWaiting(incomplete, "partial savepoint has no acknowledgement");
            reader.cancel();
        }
        try {
            require(
                    incomplete.get(5, TimeUnit.SECONDS).statusCode() != 202,
                    "canceled request cannot succeed");
        } catch (ExecutionException expected) {
            // Closing an in-flight socket may end the client without a final HTTP status.
        }

        Rows retry = new Rows();
        try (HttpServerReader reader = open(config, partial, retry)) {
            CompletableFuture<HttpResponse<Void>> repeated = send(config, ID, REQUEST);
            collect(reader, retry, 32);
            reader.pollNext(retry);
            exact(retry, 33);
            for (int i = 0; i < prefix.values.size(); i++) {
                SeaTunnelRow before = prefix.values.get(i);
                SeaTunnelRow after = retry.values.get(i);
                require(
                        before.getField(0).equals(after.getField(0))
                                && before.getField(1).equals(after.getField(1)),
                        "retried prefix keeps the duplicate key");
            }
            reader.snapshotState(4);
            reader.notifyCheckpointComplete(4);
            response(repeated, 202);
        }
    }

    private static void invalid(HttpServerConfig config) throws Exception {
        Rows rows = new Rows();
        Context context = new Context();
        try (HttpServerReader reader = new HttpServerReader(config, context, "probe")) {
            reader.open();
            reader.handleNoMoreSplits();
            reader.pollNext(rows);
            require(
                    context.done && reader.snapshotState(1).isEmpty(),
                    "unassigned signal ends without binding");
        }
        for (Split bad :
                List.of(
                        new Split("other-scope", List.of()),
                        new Split(config.scope, List.of(new Receipt(ID, "bad-digest"))),
                        new Split(
                                config.scope,
                                List.of(
                                        new Receipt(ID, "1".repeat(64)),
                                        new Receipt(ID, "2".repeat(64)))))) {
            try (HttpServerReader reader = new HttpServerReader(config, new Context(), "probe")) {
                try {
                    reader.addSplits(List.of(bad));
                } catch (IllegalArgumentException rejected) {
                    require(
                            rejected.getMessage().contains("checkpoint"),
                            "invalid state is descriptive");
                    continue;
                }
            }
            throw new AssertionError("invalid checkpoint accepted");
        }
        try (HttpServerReader reader = new HttpServerReader(config, new Context(), "probe")) {
            reader.cancel();
            reader.open();
            reader.addSplits(List.of(new Split(config.scope, List.of())));
            reader.pollNext(rows);
            require(reader.snapshotState(2).isEmpty(), "cancellation before open is sticky");
        }
    }

    private static HttpServerReader open(HttpServerConfig config, Split split, Rows output)
            throws IOException {
        HttpServerReader reader = new HttpServerReader(config, new Context(), "probe");
        reader.open();
        reader.addSplits(List.of(split));
        try {
            reader.pollNext(output);
            return reader;
        } catch (IOException | RuntimeException error) {
            reader.close();
            throw error;
        }
    }

    private static CompletableFuture<HttpResponse<Void>> send(
            HttpServerConfig config, String id, String body) {
        HttpRequest message =
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + config.port + "/ingest"))
                        .timeout(Duration.ofSeconds(18))
                        .header("X-Request-Id", id)
                        .header("Content-Type", "application/json")
                        .POST(BodyPublishers.ofString(body))
                        .build();
        return CLIENT.sendAsync(message, HttpResponse.BodyHandlers.discarding());
    }

    private static void stillWaiting(CompletableFuture<HttpResponse<Void>> request, String reason)
            throws Exception {
        try {
            request.get(150, TimeUnit.MILLISECONDS);
        } catch (TimeoutException expected) {
            return;
        }
        throw new AssertionError(reason);
    }

    private static void response(CompletableFuture<HttpResponse<Void>> request, int expected)
            throws Exception {
        HttpResponse<Void> response = request.get(10, TimeUnit.SECONDS);
        require(
                response.statusCode() == expected,
                "expected HTTP " + expected + " but got " + response.statusCode());
        if (expected == 202) {
            require(
                    ID.equals(response.headers().firstValue("X-Request-Id").orElse(null))
                            && "checkpoint"
                                    .equals(
                                            response.headers()
                                                    .firstValue("X-SeaTunnel-Ack")
                                                    .orElse(null)),
                    "success echoes checkpoint acknowledgement and the stable identity");
        }
    }

    private static void collect(HttpServerReader reader, Rows rows, int expected) throws Exception {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (rows.values.size() < expected && limit - System.nanoTime() > 0) {
            reader.pollNext(rows);
            Thread.sleep(3L);
        }
        require(rows.values.size() == expected, "reader emits one bounded prefix");
    }

    private static void exact(Rows rows, int expected) {
        require(rows.values.size() == expected, "exact number of rows published");
        for (int i = 0; i < expected; i++) {
            SeaTunnelRow row = rows.values.get(i);
            require(
                    row.getArity() == 7
                            && ID.equals(row.getField(0))
                            && Integer.valueOf(i).equals(row.getField(1))
                            && "POST".equals(row.getField(2))
                            && "/ingest".equals(row.getField(3))
                            && "application/json".equals(row.getField(4))
                            && ("{\"sequence\":" + i + "}").equals(row.getField(5))
                            && row.getField(6) == null,
                    "exact request metadata and row index");
        }
    }

    private static byte[] serialize(Split split) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(buffer)) {
            output.writeObject(split);
        }
        return buffer.toByteArray();
    }

    private static Split roundTrip(Split split) throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(serialize(split)))) {
            return (Split) input.readObject();
        }
    }

    private static void require(boolean expected, String message) {
        if (!expected) {
            throw new AssertionError(message);
        }
    }

    /**
     * Captures production records under the same lock used by the reader.
     *
     * <p>The probe shares no engine or network locks.
     */
    private static final class Rows implements Collector<SeaTunnelRow> {
        final List<SeaTunnelRow> values = new ArrayList<>();
        final Object lock = new Object();

        @Override
        public void collect(SeaTunnelRow row) {
            values.add(row);
        }

        @Override
        public Object getCheckpointLock() {
            return lock;
        }
    }

    /**
     * Receives source events from the packaged reader.
     *
     * <p>The direct probe explicitly assigns its one split.
     */
    private static final class Context implements SourceReader.Context {
        private boolean done;

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.UNBOUNDED;
        }

        @Override
        public void signalNoMoreElement() {
            done = true;
        }

        @Override
        public void sendSplitRequest() {}

        @Override
        public void sendSourceEventToEnumerator(SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }
}
