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

package org.apache.seatunnel.connectors.seatunnel.salesforce.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitEnumeratorState;
import org.apache.seatunnel.connectors.seatunnel.salesforce.config.SalesforceCdcConfig;
import org.apache.seatunnel.connectors.seatunnel.salesforce.exception.SalesforceConnectorException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises the actual HTTP subscription and reader boundary, including replay, typed event
 * envelopes, cancellation and checkpoint atomicity. No Salesforce tenant is required.
 */
class SalesforceCdcReaderTest {
    private static final String CHANNEL = "/data/AccountChangeEvent";
    private final ObjectMapper mapper =
            new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private final List<Long> subscriptions = new CopyOnWriteArrayList<>();
    private final Deque<String> connects = new ConcurrentLinkedDeque<>();
    private HttpServer server;
    private Map<String, Object> options;
    private volatile String subscriptionError;
    private volatile int handshakes;
    private CountDownLatch connectStarted;
    private CountDownLatch releaseConnect;
    private volatile int nextConnectStatus;
    private volatile int nextAuthStatus;
    private volatile int authentications;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        options = new HashMap<>();
        options.put("client_id", "test-client");
        options.put("client_secret", "test-secret");
        options.put("username", "test-user");
        options.put("password", "test-password");
        options.put("instance_url", origin);
        options.put("cdc", true);
        options.put("cdc_channel", CHANNEL);
        options.put("cdc_retry_interval_ms", 1);
        options.put("cdc_max_retries", 1);
        server.createContext(
                "/services/oauth2/token",
                exchange -> {
                    authentications++;
                    if (nextAuthStatus != 0) {
                        int status = nextAuthStatus;
                        nextAuthStatus = 0;
                        exchange.sendResponseHeaders(status, -1);
                        exchange.close();
                        return;
                    }
                    respond(
                            exchange,
                            "{\"access_token\":\"test-token\",\"instance_url\":\""
                                    + origin
                                    + "\"}");
                });
        server.createContext("/cometd/59.0", this::handle);
        server.start();
    }

    @AfterEach
    void tearDown() {
        if (releaseConnect != null) {
            releaseConnect.countDown();
        }
        server.stop(0);
    }

    @Test
    void preservesAllChangeTypesAndJsonFieldPresenceUnderCheckpointLock() throws Exception {
        connects.add(
                batch(
                        event(10, "CREATE"),
                        event(12, "UPDATE"),
                        event(18, "DELETE"),
                        event(25, "UNDELETE")));
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output = new RecordingCollector();
            reader.pollNext(output);
            reader.pollNext(output);
            assertEquals(
                    Arrays.asList("CREATE", "UPDATE", "DELETE", "UNDELETE"),
                    Arrays.asList(
                            output.rows.get(0).getField(2),
                            output.rows.get(1).getField(2),
                            output.rows.get(2).getField(2),
                            output.rows.get(3).getField(2)));
            assertEquals(
                    Arrays.asList(10L, 12L, 18L, 25L),
                    Arrays.asList(
                            output.rows.get(0).getField(1),
                            output.rows.get(1).getField(1),
                            output.rows.get(2).getField(1),
                            output.rows.get(3).getField(1)));
            JsonNode payload = mapper.readTree((String) output.rows.get(1).getField(6));
            assertTrue(payload.has("Phone"));
            assertTrue(payload.get("Phone").isNull());
            assertFalse(payload.has("Unchanged"));
            assertEquals("12345678901234567890.123456789", payload.get("Amount").asText());
            assertEquals(9007199254740993L, payload.get("Counter").longValue());
            assertTrue(payload.get("Active").booleanValue());
            assertEquals("patch", payload.path("Description").path("diff").asText());
            assertEquals(2, mapper.readTree((String) output.rows.get(1).getField(4)).size());
            assertEquals(
                    "transaction-1",
                    mapper.readTree((String) output.rows.get(1).getField(5))
                            .path("transactionKey")
                            .asText());
            assertEquals(25, position(reader));
            assertEquals(Collections.singletonList(-2L), subscriptions);
            SalesforceCdcSource source = new SalesforceCdcSource(ReadonlyConfig.fromMap(options));
            assertEquals(Boundedness.UNBOUNDED, source.getBoundedness());
            assertArrayEquals(
                    new String[] {
                        "channel",
                        "replay_id",
                        "change_type",
                        "entity_name",
                        "record_ids",
                        "change_header",
                        "payload"
                    },
                    source.getProducedCatalogTables().get(0).getSeaTunnelRowType().getFieldNames());
        }
    }

    @Test
    void restoresCheckpointRatherThanUncheckpointedOrConfiguredPosition() throws Exception {
        connects.add(batch(event(10, "CREATE")));
        connects.add(batch(event(20, "UPDATE")));
        connects.add(batch(event(20, "UPDATE"), event(30, "DELETE")));
        List<SingleSplit> saved;
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output = new RecordingCollector();
            reader.pollNext(output);
            reader.pollNext(output);
            saved = reader.snapshotState(1);
            reader.pollNext(output);
            assertEquals(20, position(reader));
        }
        options.put("cdc_replay_id", 999L);
        try (SalesforceCdcReader restored = reader(false)) {
            restored.addSplits(saved);
            restored.addSplits(Collections.singletonList(new SingleSplit(null)));
            RecordingCollector output = new RecordingCollector();
            restored.pollNext(output);
            restored.pollNext(output);
            assertEquals(Arrays.asList(-2L, 10L), subscriptions);
            assertEquals(2, output.rows.size());
            assertEquals(20L, output.rows.get(0).getField(1));
            assertEquals(30L, output.rows.get(1).getField(1));
            assertEquals(30, position(restored));
        }
        options.put("cdc_channel", "/data/ContactChangeEvent");
        try (SalesforceCdcReader different = reader(false)) {
            assertThrows(IllegalArgumentException.class, () -> different.addSplits(saved));
        }
    }

    @Test
    void downstreamMutationCannotRewriteTheReplayPosition() throws Exception {
        connects.add(batch(event(41, "UPDATE")));
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output =
                    new RecordingCollector() {
                        @Override
                        public void collect(SeaTunnelRow row) {
                            assertEquals("cdc.events", row.getTableId());
                            super.collect(row);
                            row.setField(1, 999L);
                        }
                    };
            reader.pollNext(output);
            reader.pollNext(output);
            assertEquals(41L, position(reader));
        }
    }

    @Test
    void emptyAndCorruptSplitStateNeverStartANewSubscription() throws Exception {
        try (SalesforceCdcReader reader = reader(false)) {
            for (byte[] bytes :
                    Arrays.asList(
                            new byte[0],
                            new byte[] {1, 2},
                            "{}".getBytes(StandardCharsets.UTF_8))) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> reader.addSplits(Collections.singletonList(new SingleSplit(bytes))));
            }
            reader.pollNext(new RecordingCollector());
            assertEquals(0, handshakes);
        }
    }

    @Test
    void outputFailureLeavesTheLastSuccessfullyEmittedReplayId() throws Exception {
        connects.add(batch(event(10, "CREATE"), event(20, "UPDATE")));
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output =
                    new RecordingCollector() {
                        @Override
                        public void collect(SeaTunnelRow row) {
                            if ((Long) row.getField(1) == 20L) {
                                throw new IllegalStateException("downstream failed");
                            }
                            super.collect(row);
                        }
                    };
            reader.pollNext(output);
            assertThrows(IllegalStateException.class, () -> reader.pollNext(output));
            assertEquals(1, output.rows.size());
            assertEquals(10, position(reader));
        }
    }

    @Test
    void reconnectsOnceFromLastEmissionAndLeavesEmptyPollPositionUnchanged() throws Exception {
        connects.add(batch(event(10, "CREATE")));
        connects.add(
                "[{\"channel\":\"/meta/connect\",\"successful\":false,"
                        + "\"error\":\"403::Unknown client\",\"advice\":{\"reconnect\":\"handshake\"}}]");
        connects.add(batch());
        connects.add(batch(event(20, "UPDATE")));
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output = new RecordingCollector();
            reader.pollNext(output);
            reader.pollNext(output);
            reader.pollNext(output);
            reader.pollNext(output);
            assertEquals(10, position(reader));
            reader.pollNext(output);
            assertEquals(Arrays.asList(-2L, 10L), subscriptions);
            assertEquals(2, handshakes);
            assertEquals(2, output.rows.size());
            assertEquals(20, position(reader));
        }
    }

    @Test
    void expiredCheckpointDoesNotFallBackToConfiguredStartupPosition() throws Exception {
        connects.add(batch(event(42, "UPDATE")));
        List<SingleSplit> saved;
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output = new RecordingCollector();
            reader.pollNext(output);
            reader.pollNext(output);
            saved = reader.snapshotState(1);
        }
        subscriptionError = "400::ReplayId invalid or expired";
        try (SalesforceCdcReader restored = reader(false)) {
            restored.addSplits(saved);
            IllegalStateException failure =
                    assertThrows(
                            IllegalStateException.class,
                            () -> restored.pollNext(new RecordingCollector()));
            assertTrue(failure.getMessage().contains("invalid or expired"));
            assertEquals(Arrays.asList(-2L, 42L), subscriptions);
            assertEquals(42L, position(restored));
        }
    }

    @Test
    void rejectsInvalidReplayAndPermissionFailuresWithoutFallback() throws Exception {
        for (String error : Arrays.asList("400::ReplayId invalid", "403::No access on channel")) {
            subscriptionError = error;
            int before = subscriptions.size();
            try (SalesforceCdcReader reader = reader()) {
                IllegalStateException failure =
                        assertThrows(
                                IllegalStateException.class,
                                () -> reader.pollNext(new RecordingCollector()));
                assertTrue(
                        failure.getMessage()
                                .contains(
                                        error.contains("ReplayId")
                                                ? "invalid or expired"
                                                : "rejected"));
                assertEquals(-2, position(reader));
                assertEquals(before + 1, subscriptions.size());
                assertEquals(-2L, subscriptions.get(before));
            }
        }
    }

    @Test
    void stopsAfterRepeatedSessionFailuresAndRejectsGapEvents() throws Exception {
        String failure =
                "[{\"channel\":\"/meta/connect\",\"successful\":false,"
                        + "\"advice\":{\"reconnect\":\"handshake\"}}]";
        connects.add(failure);
        connects.add(failure);
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output = new RecordingCollector();
            reader.pollNext(output);
            reader.pollNext(output);
            IOException exhausted = assertThrows(IOException.class, () -> reader.pollNext(output));
            assertTrue(exhausted.getMessage().contains("exhausted"));
            assertEquals(0, output.rows.size());
        }
        connects.add(batch(event(40, "GAP_UPDATE")));
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output = new RecordingCollector();
            reader.pollNext(output);
            assertThrows(IllegalStateException.class, () -> reader.pollNext(output));
            assertEquals(-2, position(reader));
            assertEquals(0, output.rows.size());
        }
    }

    @Test
    void checkpointsAndClosesWhileLongPollIsBlocked() throws Exception {
        connectStarted = new CountDownLatch(1);
        releaseConnect = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        SalesforceCdcReader reader = reader();
        try {
            RecordingCollector output = new RecordingCollector();
            reader.pollNext(output);
            Future<?> polling =
                    executor.submit(
                            () -> {
                                try {
                                    reader.pollNext(output);
                                } catch (Exception failure) {
                                    throw new IllegalStateException(failure);
                                }
                            });
            assertTrue(connectStarted.await(5, TimeUnit.SECONDS));
            assertEquals(-2, position(reader));
            reader.cancel();
            polling.get(5, TimeUnit.SECONDS);
            assertEquals(0, output.rows.size());
        } finally {
            releaseConnect.countDown();
            reader.close();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private SalesforceCdcReader reader() throws IOException {
        return reader(true);
    }

    private SalesforceCdcReader reader(boolean assign) throws IOException {
        SalesforceCdcReader reader =
                new SalesforceCdcReader(new SalesforceCdcConfig(ReadonlyConfig.fromMap(options)));
        reader.open();
        if (assign) {
            reader.addSplits(Collections.singletonList(new SingleSplit(null)));
        }
        return reader;
    }

    @Test
    void restoresThroughEnumeratorBeforeAndAfterFirstAssignment() throws Exception {
        SalesforceCdcSource source = new SalesforceCdcSource(ReadonlyConfig.fromMap(options));
        SourceSplitEnumerator.Context<SingleSplit> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.registeredReaders()).thenReturn(Collections.singleton(0));
        SourceSplitEnumerator<SingleSplit, SingleSplitEnumeratorState> initial =
                source.restoreEnumerator(context, new SingleSplitEnumeratorState());
        initial.addSplitsBack(Collections.emptyList(), 0);
        initial.run();
        Mockito.verify(context).assignSplit(Mockito.eq(0), Mockito.any(SingleSplit.class));

        SourceSplitEnumerator<SingleSplit, SingleSplitEnumeratorState> restored =
                source.restoreEnumerator(context, new SingleSplitEnumeratorState());
        SingleSplit checkpoint = new SingleSplit(new byte[] {1, 2, 3});
        restored.addSplitsBack(Collections.singletonList(checkpoint), 0);
        restored.run();
        Mockito.verify(context).assignSplit(0, checkpoint);
        Mockito.verify(context, Mockito.times(2))
                .assignSplit(Mockito.eq(0), Mockito.any(SingleSplit.class));
    }

    @Test
    void doesNotSubscribeBeforeAssignmentOrAfterEarlyCancellation() throws Exception {
        try (SalesforceCdcReader reader = reader(false)) {
            reader.pollNext(new RecordingCollector());
            assertEquals(0, handshakes);
            assertTrue(reader.snapshotState(1).isEmpty());
            reader.cancel();
            reader.addSplits(Collections.singletonList(new SingleSplit(null)));
            reader.pollNext(new RecordingCollector());
            assertEquals(0, handshakes);
        }
    }

    private long position(SalesforceCdcReader reader) throws Exception {
        return mapper.readTree(reader.snapshotState(1).get(0).getState())
                .path("replay_id")
                .longValue();
    }

    @Test
    void transientAuthenticationFailureResumesAtLastEmissionWithinRetryBudget() throws Exception {
        options.put("cdc_max_retries", 2);
        connects.add(batch(event(17, "UPDATE")));
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output = new RecordingCollector();
            reader.pollNext(output);
            reader.pollNext(output);
            nextConnectStatus = 401;
            nextAuthStatus = 503;
            reader.pollNext(output);
            assertEquals(3, authentications);
            assertEquals(Arrays.asList(-2L, 17L), subscriptions);
            assertEquals(17L, position(reader));
        }
    }

    @Test
    void rejectedCredentialsAreNotRetried() throws Exception {
        nextAuthStatus = 400;
        try (SalesforceCdcReader reader = reader()) {
            assertThrows(
                    SalesforceConnectorException.class,
                    () -> reader.pollNext(new RecordingCollector()));
            assertEquals(1, authentications);
            assertEquals(0, handshakes);
        }
    }

    @Test
    void reauthenticatesAfterHttpFailureAndReplaysFromLastEmission() throws Exception {
        connects.add(batch(event(10, "CREATE")));
        connects.add(batch(event(20, "UPDATE")));
        try (SalesforceCdcReader reader = reader()) {
            RecordingCollector output = new RecordingCollector();
            reader.pollNext(output);
            reader.pollNext(output);
            nextConnectStatus = 401;
            reader.pollNext(output);
            reader.pollNext(output);
            assertEquals(Arrays.asList(-2L, 10L), subscriptions);
            assertEquals(2, handshakes);
            assertEquals(2, output.rows.size());
            assertEquals(20, position(reader));
        }
    }

    @Test
    void rejectsMalformedReplayNumbersWithoutEmittingOrAdvancing() throws Exception {
        for (String invalid : Arrays.asList("\"10\"", "10.5", "9223372036854775808")) {
            connects.add(
                    batch(
                            event(10, "CREATE")
                                    .replace("\"replayId\":10", "\"replayId\":" + invalid)));
            try (SalesforceCdcReader reader = reader()) {
                RecordingCollector output = new RecordingCollector();
                reader.pollNext(output);
                assertThrows(IllegalStateException.class, () -> reader.pollNext(output));
                assertEquals(0, output.rows.size());
                assertEquals(-2, position(reader));
            }
        }
    }

    private void handle(HttpExchange exchange) throws IOException {
        JsonNode request = mapper.readTree(exchange.getRequestBody()).get(0);
        String channel = request.path("channel").asText();
        if ("/meta/handshake".equals(channel)) {
            handshakes++;
            respond(
                    exchange,
                    "[{\"channel\":\"/meta/handshake\",\"successful\":true,"
                            + "\"clientId\":\"client-"
                            + handshakes
                            + "\",\"ext\":{\"replay\":true}}]");
        } else if ("/meta/subscribe".equals(channel)) {
            subscriptions.add(request.path("ext").path("replay").path(CHANNEL).longValue());
            respond(
                    exchange,
                    "[{\"channel\":\"/meta/subscribe\",\"subscription\":\""
                            + CHANNEL
                            + "\",\"successful\":"
                            + (subscriptionError == null)
                            + (subscriptionError == null
                                    ? ""
                                    : ",\"error\":\"" + subscriptionError + "\"")
                            + "}]");
        } else if ("/meta/connect".equals(channel)) {
            if (request.path("advice").path("timeout").asInt(-1) == 0) {
                respond(exchange, batch());
            } else {
                if (nextConnectStatus != 0) {
                    int status = nextConnectStatus;
                    nextConnectStatus = 0;
                    exchange.sendResponseHeaders(status, -1);
                    exchange.close();
                    return;
                }
                if (connectStarted != null) {
                    connectStarted.countDown();
                    try {
                        releaseConnect.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
                respond(exchange, connects.isEmpty() ? batch() : connects.removeFirst());
            }
        } else {
            respond(exchange, "[{\"channel\":\"/meta/disconnect\",\"successful\":true}]");
        }
    }

    private static String event(long replay, String type) {
        return "{\"channel\":\""
                + CHANNEL
                + "\",\"data\":{\"event\":{\"replayId\":"
                + replay
                + "},\"payload\":{\"ChangeEventHeader\":{\"entityName\":\"Account\",\"changeType\":\""
                + type
                + "\",\"recordIds\":[\"001A\",\"001B\"],\"transactionKey\":\"transaction-1\","
                + "\"changedFields\":[\"Phone\",\"Amount\"]},\"Phone\":null,"
                + "\"Amount\":12345678901234567890.123456789,\"Counter\":9007199254740993,"
                + "\"Active\":true,\"Description\":{\"diff\":\"patch\"}}}}";
    }

    private static String batch(String... events) {
        return "[{\"channel\":\"/meta/connect\",\"successful\":true}"
                + (events.length == 0 ? "" : "," + String.join(",", events))
                + "]";
    }

    private static void respond(HttpExchange exchange, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
        } finally {
            exchange.close();
        }
    }

    private static class RecordingCollector implements Collector<SeaTunnelRow> {
        private final Object lock = new Object();
        private final List<SeaTunnelRow> rows = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow row) {
            assertTrue(Thread.holdsLock(lock), "Emission must be atomic with checkpoint position");
            rows.add(row);
        }

        @Override
        public Object getCheckpointLock() {
            return lock;
        }
    }
}
