/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.harvest;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;
import okio.Buffer;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPOutputStream;

@Timeout(15)
class HarvestSourceReaderTest {
    private static final Clock CLOCK =
            Clock.fixed(Instant.parse("2026-11-24T00:00:00Z"), ZoneOffset.UTC);

    static String page(int page, String next, String entries) {
        return "{\"page\":"
                + page
                + ",\"next_page\":"
                + next
                + ",\"time_entries\":["
                + entries
                + "]}";
    }

    static String entry(long id) {
        return "{\"id\":" + id + ",\"notes\":null,\"hours\":1.2345,\"spent_date\":\"2026-11-23\"}";
    }

    private HarvestSourceReader reader(
            MockWebServer server,
            Map<String, Object> options,
            SourceReader.Context context,
            HarvestSourceReader.Sleeper sleeper) {
        options.put("base_url", server.url("/").toString());
        ReadonlyConfig config = ReadonlyConfig.fromMap(options);
        return new HarvestSourceReader(
                new HarvestSourceConfig(config),
                CatalogTableUtil.buildWithConfig(config),
                new SingleSplitReaderContext(context),
                CLOCK,
                sleeper);
    }

    private static final class Rows implements Collector<SeaTunnelRow> {
        final List<SeaTunnelRow> values = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow row) {
            values.add(row);
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }
    }

    @Test
    void rejectsExcessEntriesBeforeConvertingOrEmittingRows() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.start();
            // The second entry would fail conversion. Page cardinality must fail first.
            server.enqueue(new MockResponse().setBody(page(1, "null", entry(1) + ",1")));
            Map<String, Object> options = HarvestSourceFactoryTest.options();
            options.put("page_size", 1);
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            Rows rows = new Rows();
            try (HarvestSourceReader reader = reader(server, options, context, ignored -> {})) {
                reader.open();
                IOException error =
                        Assertions.assertThrows(IOException.class, () -> reader.pollNext(rows));
                Assertions.assertTrue(
                        error.getMessage().contains("time_entries exceeds page_size"));
                Assertions.assertTrue(rows.values.isEmpty());
                Assertions.assertArrayEquals(
                        new byte[] {1, 0}, reader.snapshotState(1).get(0).getState());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
            }
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }

    @ParameterizedTest
    @CsvSource({
        "fixed,-1", "fixed,0", "fixed,1",
        "chunked,-1", "chunked,0", "chunked,1",
        "gzip,-1", "gzip,0", "gzip,1"
    })
    void boundsDecodedResponseBytesBeforeParsing(String encoding, int delta) throws Exception {
        int limit = 1024;
        String json =
                page(1, "null", entry(1).replace("\"notes\":null", "\"notes\":\"private-€\""));
        String body =
                json + " ".repeat(limit + delta - json.getBytes(StandardCharsets.UTF_8).length);
        byte[] decoded = body.getBytes(StandardCharsets.UTF_8);
        Assertions.assertEquals(limit + delta, decoded.length);
        MockResponse response = new MockResponse();
        if ("gzip".equals(encoding)) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (GZIPOutputStream gzip = new GZIPOutputStream(bytes)) {
                gzip.write(decoded);
            }
            Assertions.assertTrue(bytes.size() < limit);
            response.setHeader("Content-Encoding", "gzip")
                    .setBody(new Buffer().write(bytes.toByteArray()));
        } else if ("chunked".equals(encoding)) {
            response.setChunkedBody(body, 67);
            Assertions.assertNull(response.getHeaders().get("Content-Length"));
        } else {
            response.setBody(body);
        }
        try (MockWebServer server = new MockWebServer()) {
            server.start();
            server.enqueue(response);
            Map<String, Object> options = HarvestSourceFactoryTest.options();
            options.put("max_response_bytes", limit);
            options.put("page_size", 1);
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            Rows rows = new Rows();
            try (HarvestSourceReader reader = reader(server, options, context, ignored -> {})) {
                reader.open();
                if (delta > 0) {
                    IOException error =
                            Assertions.assertThrows(IOException.class, () -> reader.pollNext(rows));
                    Assertions.assertTrue(
                            error.getMessage().contains("response exceeds max_response_bytes"));
                    Assertions.assertFalse(error.toString().contains("private-€"));
                    Assertions.assertFalse(
                            error.toString().contains(HarvestSourceFactoryTest.TOKEN));
                    Assertions.assertTrue(rows.values.isEmpty());
                    Assertions.assertArrayEquals(
                            new byte[] {1, 0}, reader.snapshotState(1).get(0).getState());
                    Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                } else {
                    reader.pollNext(rows);
                    Assertions.assertEquals(1, rows.values.size());
                    Assertions.assertEquals(1L, rows.values.get(0).getField(0));
                    Assertions.assertEquals("private-€", rows.values.get(0).getField(1));
                    Mockito.verify(context).signalNoMoreElement();
                }
            }
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }

    @Test
    void abortsOversizedChunkedBodyWithoutWaitingForTheEnd() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (ServerSocket server = new ServerSocket(0)) {
            Future<?> response =
                    executor.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    socket.setSoTimeout(5000);
                                    BufferedReader input =
                                            new BufferedReader(
                                                    new InputStreamReader(
                                                            socket.getInputStream(),
                                                            StandardCharsets.US_ASCII));
                                    String line;
                                    while ((line = input.readLine()) != null && !line.isEmpty()) {}
                                    socket.getOutputStream()
                                            .write(
                                                    ("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n"
                                                                    + "Content-Type: application/json\r\n\r\n401\r\n"
                                                                    + " ".repeat(1025)
                                                                    + "\r\n")
                                                            .getBytes(StandardCharsets.US_ASCII));
                                    socket.getOutputStream().flush();
                                    // No terminating chunk: the reader must abort instead of
                                    // draining.
                                    try {
                                        Assertions.assertEquals(-1, input.read());
                                    } catch (SocketException disconnected) {
                                        // Aborting with unread chunk framing can reset TCP instead
                                        // of sending a graceful EOF. A timeout is never accepted.
                                        Assertions.assertEquals(
                                                "Connection reset", disconnected.getMessage());
                                    }
                                }
                                return null;
                            });
            Map<String, Object> options = HarvestSourceFactoryTest.options();
            options.put("base_url", "http://127.0.0.1:" + server.getLocalPort());
            options.put("max_response_bytes", 1024);
            options.put("socket_timeout_ms", 30000);
            ReadonlyConfig config = ReadonlyConfig.fromMap(options);
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    new HarvestSourceReader(
                            new HarvestSourceConfig(config),
                            CatalogTableUtil.buildWithConfig(config),
                            new SingleSplitReaderContext(context))) {
                reader.open();
                Rows rows = new Rows();
                Future<?> read =
                        executor.submit(
                                () -> {
                                    reader.pollNext(rows);
                                    return null;
                                });
                ExecutionException failure =
                        Assertions.assertThrows(
                                ExecutionException.class, () -> read.get(5, TimeUnit.SECONDS));
                Assertions.assertInstanceOf(IOException.class, failure.getCause());
                Assertions.assertTrue(
                        failure.getCause()
                                .getMessage()
                                .contains("response exceeds max_response_bytes"));
                Assertions.assertTrue(rows.values.isEmpty());
                Assertions.assertArrayEquals(
                        new byte[] {1, 0}, reader.snapshotState(1).get(0).getState());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                response.get(5, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void readsPagesWithFiltersAndReplaysSnapshotFromFirstPage() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.start();
            String first = page(1, "2", entry(9007199254740993L));
            server.enqueue(new MockResponse().setBody(first));
            server.enqueue(new MockResponse().setBody(first));
            server.enqueue(new MockResponse().setBody(page(2, "null", entry(2))));
            Map<String, Object> options = HarvestSourceFactoryTest.options();
            options.put("from", "2026-11-01");
            options.put("to", "2026-11-24");
            options.put("updated_since", "2026-11-01T01:00:00+01:00");
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            List<SingleSplit> state;
            try (HarvestSourceReader reader = reader(server, options, context, ignored -> {})) {
                reader.open();
                Rows original = new Rows();
                reader.pollNext(original);
                Assertions.assertEquals(1, original.values.size());
                state = reader.snapshotState(1);
                Assertions.assertArrayEquals(
                        new byte[] {1, 0},
                        state.get(0).getState(),
                        "no token or unstable page offset in state");
            }
            Rows restored = new Rows();
            try (HarvestSourceReader reader = reader(server, options, context, ignored -> {})) {
                reader.addSplits(state);
                reader.open();
                reader.pollNext(restored);
                reader.pollNext(restored);
                reader.pollNext(restored);
            }
            Assertions.assertEquals(2, restored.values.size());
            Assertions.assertEquals(9007199254740993L, restored.values.get(0).getField(0));
            Assertions.assertNull(restored.values.get(0).getField(1));
            Assertions.assertEquals(new BigDecimal("1.2345"), restored.values.get(0).getField(2));
            Assertions.assertEquals(LocalDate.of(2026, 11, 23), restored.values.get(0).getField(3));
            Mockito.verify(context).signalNoMoreElement();
            for (String page : new String[] {"1", "1", "2"}) {
                RecordedRequest request = server.takeRequest(5, TimeUnit.SECONDS);
                Assertions.assertNotNull(request);
                Assertions.assertEquals("GET", request.getMethod());
                Assertions.assertEquals("/v2/time_entries", request.getRequestUrl().encodedPath());
                Assertions.assertEquals(page, request.getRequestUrl().queryParameter("page"));
                Assertions.assertEquals("100", request.getRequestUrl().queryParameter("per_page"));
                Assertions.assertEquals(
                        "2026-11-01", request.getRequestUrl().queryParameter("from"));
                Assertions.assertEquals("2026-11-24", request.getRequestUrl().queryParameter("to"));
                Assertions.assertEquals(
                        "2026-11-01T01:00:00+01:00",
                        request.getRequestUrl().queryParameter("updated_since"));
                Assertions.assertEquals(
                        "Bearer " + HarvestSourceFactoryTest.TOKEN,
                        request.getHeader("Authorization"));
                Assertions.assertEquals("12345", request.getHeader("Harvest-Account-Id"));
                Assertions.assertEquals(
                        "Apache SeaTunnel (https://seatunnel.apache.org/)",
                        request.getHeader("User-Agent"));
                Assertions.assertFalse(request.getPath().contains(HarvestSourceFactoryTest.TOKEN));
            }
        }
    }

    @Test
    void completedCheckpointDoesNotReadAgain() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.start();
            server.enqueue(new MockResponse().setBody(page(1, "null", entry(1))));
            List<SingleSplit> state;
            try (HarvestSourceReader reader =
                    reader(
                            server,
                            HarvestSourceFactoryTest.options(),
                            Mockito.mock(SourceReader.Context.class),
                            ignored -> {})) {
                reader.open();
                reader.pollNext(new Rows());
                state = reader.snapshotState(2);
            }
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    reader(server, HarvestSourceFactoryTest.options(), context, ignored -> {})) {
                reader.addSplits(state);
                reader.open();
                Rows rows = new Rows();
                reader.pollNext(rows);
                Assertions.assertTrue(rows.values.isEmpty());
                Mockito.verify(context).signalNoMoreElement();
            }
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }

    @Test
    void emptyIntermediatePageDoesNotFinishTheSplit() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setBody(page(1, "2", "")));
            server.enqueue(new MockResponse().setBody(page(2, "null", entry(2))));
            server.start();
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    reader(server, HarvestSourceFactoryTest.options(), context, ignored -> {})) {
                reader.open();
                Rows rows = new Rows();
                reader.pollNext(rows);
                Assertions.assertTrue(rows.values.isEmpty());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                reader.pollNext(rows);
                Assertions.assertEquals(1, rows.values.size());
                Assertions.assertEquals(2L, rows.values.get(0).getField(0));
                Mockito.verify(context).signalNoMoreElement();
            }
            Assertions.assertEquals(2, server.getRequestCount());
        }
    }

    @Test
    void failedCollectionLeavesSplitUnfinishedForRecovery() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setBody(page(1, "null", entry(1))));
            server.start();
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    reader(server, HarvestSourceFactoryTest.options(), context, ignored -> {})) {
                reader.open();
                Collector<SeaTunnelRow> output = Mockito.mock(Collector.class);
                Mockito.when(output.getCheckpointLock()).thenReturn(new Object());
                Mockito.doThrow(new IllegalStateException("sink rejected row"))
                        .when(output)
                        .collect(Mockito.any(SeaTunnelRow.class));
                Assertions.assertThrows(IllegalStateException.class, () -> reader.pollNext(output));
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                Assertions.assertArrayEquals(
                        new byte[] {1, 0}, reader.snapshotState(1).get(0).getState());
            }
        }
    }

    @Test
    void emptyTerminalPageFinishesOnce() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setBody(page(1, "null", "")));
            server.start();
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    reader(server, HarvestSourceFactoryTest.options(), context, ignored -> {})) {
                reader.open();
                Rows rows = new Rows();
                reader.pollNext(rows);
                reader.pollNext(rows);
                Assertions.assertTrue(rows.values.isEmpty());
                Mockito.verify(context).signalNoMoreElement();
                Assertions.assertEquals(1, server.getRequestCount());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{}",
                "[]",
                "not-json",
                "{\"page\":1,\"next_page\":null}",
                "{\"page\":1,\"next_page\":1,\"time_entries\":[{}]}",
                "{\"page\":1,\"next_page\":3,\"time_entries\":[{}]}",
                "{\"page\":2,\"next_page\":null,\"time_entries\":[]}",
                "{\"page\":1,\"next_page\":null,\"time_entries\":[1]}",
                "{\"page\":1,\"next_page\":null,\"time_entries\":[{\"id\":\"test-harvest-secret\"}]}",
                "{\"page\":1,\"next_page\":null,\"time_entries\":[{\"id\":1},{\"id\":\"test-harvest-secret\"}]}"
            })
    void rejectsMalformedPagesWithoutEmittingOrLeakingBody(String body) throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setBody(body));
            server.start();
            try (HarvestSourceReader reader =
                    reader(
                            server,
                            HarvestSourceFactoryTest.options(),
                            Mockito.mock(SourceReader.Context.class),
                            ignored -> {})) {
                reader.open();
                Rows rows = new Rows();
                IOException error =
                        Assertions.assertThrows(IOException.class, () -> reader.pollNext(rows));
                Assertions.assertTrue(rows.values.isEmpty());
                Assertions.assertFalse(error.toString().contains(HarvestSourceFactoryTest.TOKEN));
                Assertions.assertNull(error.getCause());
                Assertions.assertEquals(1, server.getRequestCount());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 500, 502, 503, 504})
    void retriesOnlyRetryableResponsesOnSamePage(int status) throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(
                    new MockResponse().setResponseCode(status).addHeader("Retry-After", "2"));
            server.enqueue(new MockResponse().setBody(page(1, "null", entry(1))));
            server.start();
            Rows rows = new Rows();
            List<Long> waits = new ArrayList<>();
            try (HarvestSourceReader reader =
                    reader(
                            server,
                            HarvestSourceFactoryTest.options(),
                            Mockito.mock(SourceReader.Context.class),
                            delay -> {
                                Assertions.assertFalse(Thread.holdsLock(rows));
                                waits.add(delay);
                            })) {
                reader.open();
                reader.pollNext(rows);
            }
            Assertions.assertEquals(java.util.Collections.singletonList(2000L), waits);
            Assertions.assertEquals(1, rows.values.size());
            RecordedRequest first = server.takeRequest(5, TimeUnit.SECONDS);
            RecordedRequest retry = server.takeRequest(5, TimeUnit.SECONDS);
            Assertions.assertNotNull(first);
            Assertions.assertNotNull(retry);
            Assertions.assertEquals(first.getPath(), retry.getPath());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {301, 302, 400, 401, 403, 404, 501})
    void doesNotRetryOrFollowRedirects(int status) throws Exception {
        try (MockWebServer server = new MockWebServer();
                MockWebServer other = new MockWebServer()) {
            other.start();
            server.enqueue(
                    new MockResponse()
                            .setResponseCode(status)
                            .addHeader("Location", other.url("/steal"))
                            .setBody(HarvestSourceFactoryTest.TOKEN));
            server.start();
            try (HarvestSourceReader reader =
                    reader(
                            server,
                            HarvestSourceFactoryTest.options(),
                            Mockito.mock(SourceReader.Context.class),
                            ignored -> Assertions.fail("unexpected wait"))) {
                reader.open();
                IOException error =
                        Assertions.assertThrows(
                                IOException.class, () -> reader.pollNext(new Rows()));
                Assertions.assertTrue(error.getMessage().contains("HTTP " + status));
                Assertions.assertFalse(error.toString().contains(HarvestSourceFactoryTest.TOKEN));
            }
            Assertions.assertEquals(1, server.getRequestCount());
            Assertions.assertEquals(0, other.getRequestCount());
        }
    }

    @Test
    void honorsHttpDateAndUsesBackoffForMalformedHeader() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(
                    new MockResponse()
                            .setResponseCode(429)
                            .addHeader("Retry-After", "Tue, 24 Nov 2026 00:00:03 GMT"));
            server.enqueue(
                    new MockResponse().setResponseCode(503).addHeader("Retry-After", "malformed"));
            server.enqueue(new MockResponse().setBody(page(1, "null", "")));
            server.start();
            List<Long> waits = new ArrayList<>();
            try (HarvestSourceReader reader =
                    reader(
                            server,
                            HarvestSourceFactoryTest.options(),
                            Mockito.mock(SourceReader.Context.class),
                            waits::add)) {
                reader.open();
                reader.pollNext(new Rows());
            }
            Assertions.assertEquals(java.util.Arrays.asList(3000L, 2000L), waits);
        }
    }

    @Test
    void failsOnRetryExhaustionAndSupportsDisablingRetries() throws Exception {
        for (int retry : new int[] {0, 2}) {
            try (MockWebServer server = new MockWebServer()) {
                for (int i = 0; i <= retry; i++) {
                    server.enqueue(new MockResponse().setResponseCode(503));
                }
                server.start();
                Map<String, Object> options = HarvestSourceFactoryTest.options();
                options.put("retry", retry);
                try (HarvestSourceReader reader =
                        reader(
                                server,
                                options,
                                Mockito.mock(SourceReader.Context.class),
                                ignored -> {})) {
                    reader.open();
                    Assertions.assertThrows(IOException.class, () -> reader.pollNext(new Rows()));
                }
                Assertions.assertEquals(retry + 1, server.getRequestCount());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"61", "99999999999999999999999999"})
    void failsRatherThanRetryingBeforeProviderDelay(String delay) throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(429).addHeader("Retry-After", delay));
            server.start();
            try (HarvestSourceReader reader =
                    reader(
                            server,
                            HarvestSourceFactoryTest.options(),
                            Mockito.mock(SourceReader.Context.class),
                            ignored -> Assertions.fail("must not wait"))) {
                reader.open();
                Assertions.assertThrows(IOException.class, () -> reader.pollNext(new Rows()));
            }
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }

    @Test
    void truncatedResponseFailsWithoutRetryOrPartialEmission() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(
                    new MockResponse()
                            .setBody(page(1, "null", entry(1) + "," + entry(2)))
                            .setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY));
            server.start();
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    reader(
                            server,
                            HarvestSourceFactoryTest.options(),
                            context,
                            ignored -> Assertions.fail("Transport errors must not be retried"))) {
                reader.open();
                Rows output = new Rows();
                Assertions.assertThrows(IOException.class, () -> reader.pollNext(output));
                Assertions.assertTrue(output.values.isEmpty());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                Assertions.assertArrayEquals(
                        new byte[] {1, 0}, reader.snapshotState(1).get(0).getState());
            }
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"close", "cancel", "cancel-interrupt", "interrupt"})
    void terminationUnblocksAnOutstandingRequestWithoutCompletingTheSplit(String termination)
            throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
            server.start();
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            Map<String, Object> options = HarvestSourceFactoryTest.options();
            options.put("socket_timeout_ms", 30000);
            try (HarvestSourceReader reader = reader(server, options, context, Thread::sleep)) {
                reader.open();
                Rows output = new Rows();
                AtomicReference<Thread> pollingThread = new AtomicReference<>();
                Future<?> read =
                        executor.submit(
                                () -> {
                                    pollingThread.set(Thread.currentThread());
                                    try {
                                        reader.pollNext(output);
                                    } catch (InterruptedException e) {
                                        Assertions.assertTrue(
                                                Thread.currentThread().isInterrupted());
                                        throw e;
                                    }
                                    return null;
                                });
                Assertions.assertNotNull(server.takeRequest(5, TimeUnit.SECONDS));
                // A blocked network request must not block the checkpoint lock either.
                Future<byte[]> checkpoint =
                        executor.submit(
                                () -> {
                                    synchronized (output.getCheckpointLock()) {
                                        return reader.snapshotState(1).get(0).getState();
                                    }
                                });
                Assertions.assertArrayEquals(
                        new byte[] {1, 0}, checkpoint.get(5, TimeUnit.SECONDS));
                if ("close".equals(termination)) {
                    reader.close();
                } else if ("interrupt".equals(termination)) {
                    pollingThread.get().interrupt();
                } else {
                    reader.cancel();
                    if ("cancel-interrupt".equals(termination)) {
                        pollingThread.get().interrupt();
                    }
                }
                ExecutionException failure =
                        Assertions.assertThrows(
                                ExecutionException.class, () -> read.get(5, TimeUnit.SECONDS));
                if ("interrupt".equals(termination)) {
                    Assertions.assertInstanceOf(InterruptedException.class, failure.getCause());
                } else if ("cancel-interrupt".equals(termination)) {
                    Assertions.assertTrue(
                            failure.getCause() instanceof IOException
                                    || failure.getCause() instanceof InterruptedException);
                } else {
                    Assertions.assertInstanceOf(IOException.class, failure.getCause());
                }
                Assertions.assertTrue(output.values.isEmpty());
                Assertions.assertArrayEquals(
                        new byte[] {1, 0}, reader.snapshotState(2).get(0).getState());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
            }
            Assertions.assertEquals(1, server.getRequestCount());
        } finally {
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void terminationUnblocksAnIncompleteResponseBody(boolean interruptOnly) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch bodyStarted = new CountDownLatch(1);
        CountDownLatch releaseBody = new CountDownLatch(1);
        try (ServerSocket server = new ServerSocket(0)) {
            Future<?> response =
                    executor.submit(
                            () -> {
                                try (Socket socket = server.accept()) {
                                    socket.setSoTimeout(5000);
                                    BufferedReader input =
                                            new BufferedReader(
                                                    new InputStreamReader(
                                                            socket.getInputStream(),
                                                            StandardCharsets.US_ASCII));
                                    String line;
                                    while ((line = input.readLine()) != null && !line.isEmpty()) {}
                                    socket.getOutputStream()
                                            .write(
                                                    ("HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n"
                                                                    + "Content-Type: application/json\r\n\r\n{")
                                                            .getBytes(StandardCharsets.US_ASCII));
                                    socket.getOutputStream().flush();
                                    bodyStarted.countDown();
                                    Assertions.assertTrue(releaseBody.await(10, TimeUnit.SECONDS));
                                }
                                return null;
                            });
            Map<String, Object> options = HarvestSourceFactoryTest.options();
            options.put("base_url", "http://127.0.0.1:" + server.getLocalPort());
            options.put("socket_timeout_ms", 30000);
            ReadonlyConfig config = ReadonlyConfig.fromMap(options);
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    new HarvestSourceReader(
                            new HarvestSourceConfig(config),
                            CatalogTableUtil.buildWithConfig(config),
                            new SingleSplitReaderContext(context))) {
                reader.open();
                Rows rows = new Rows();
                AtomicReference<Thread> pollingThread = new AtomicReference<>();
                Future<?> read =
                        executor.submit(
                                () -> {
                                    pollingThread.set(Thread.currentThread());
                                    try {
                                        reader.pollNext(rows);
                                    } catch (InterruptedException e) {
                                        Assertions.assertTrue(
                                                Thread.currentThread().isInterrupted());
                                        throw e;
                                    }
                                    return null;
                                });
                Assertions.assertTrue(bodyStarted.await(5, TimeUnit.SECONDS));
                if (interruptOnly) {
                    pollingThread.get().interrupt();
                } else {
                    reader.cancel();
                }
                ExecutionException failure =
                        Assertions.assertThrows(
                                ExecutionException.class, () -> read.get(5, TimeUnit.SECONDS));
                if (interruptOnly) {
                    Assertions.assertInstanceOf(InterruptedException.class, failure.getCause());
                } else {
                    Assertions.assertInstanceOf(IOException.class, failure.getCause());
                }
                Assertions.assertTrue(rows.values.isEmpty());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                Assertions.assertArrayEquals(
                        new byte[] {1, 0}, reader.snapshotState(1).get(0).getState());
            } finally {
                releaseBody.countDown();
            }
            response.get(5, TimeUnit.SECONDS);
        } finally {
            releaseBody.countDown();
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void cancelDuringCollectionStopsThePageAndPreservesReplayState() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setBody(page(1, "null", entry(1) + "," + entry(2))));
            server.start();
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    reader(server, HarvestSourceFactoryTest.options(), context, null)) {
                reader.open();
                List<SeaTunnelRow> rows = new ArrayList<>();
                Collector<SeaTunnelRow> output =
                        new Collector<SeaTunnelRow>() {
                            @Override
                            public void collect(SeaTunnelRow row) {
                                rows.add(row);
                                reader.cancel();
                            }

                            @Override
                            public Object getCheckpointLock() {
                                return this;
                            }
                        };
                reader.pollNext(output);
                reader.pollNext(output);
                Assertions.assertEquals(1, rows.size());
                Assertions.assertArrayEquals(
                        new byte[] {1, 0}, reader.snapshotState(1).get(0).getState());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                Assertions.assertEquals(1, server.getRequestCount());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancelBeforeOpenDoesNotReopenOrSignalCompletion(boolean restoredFinished)
            throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.start();
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    reader(server, HarvestSourceFactoryTest.options(), context, null)) {
                if (restoredFinished) {
                    reader.restoreState(new byte[] {1, 1});
                }
                reader.cancel();
                Assertions.assertThrows(IOException.class, reader::open);
                reader.pollNext(new Rows());
                reader.cancel();
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                Assertions.assertEquals(0, server.getRequestCount());
            }
        }
    }

    @Test
    void concurrentOpenAndCancelNeverLeaveAUsableClient() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (MockWebServer server = new MockWebServer()) {
            server.start();
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    reader(server, HarvestSourceFactoryTest.options(), context, null)) {
                CountDownLatch start = new CountDownLatch(1);
                Future<?> open =
                        executor.submit(
                                () -> {
                                    start.await();
                                    try {
                                        reader.open();
                                    } catch (IOException expected) {
                                        Assertions.assertTrue(
                                                expected.getMessage().contains("reader is closed"));
                                    }
                                    return null;
                                });
                Future<?> cancel =
                        executor.submit(
                                () -> {
                                    start.await();
                                    reader.cancel();
                                    return null;
                                });
                start.countDown();
                open.get(5, TimeUnit.SECONDS);
                cancel.get(5, TimeUnit.SECONDS);
                Assertions.assertThrows(IOException.class, reader::open);
                reader.pollNext(new Rows());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
                Assertions.assertEquals(0, server.getRequestCount());
            }
        } finally {
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void cancelStopsRetryWithoutInterruptingPollingThread() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch retryStarted = new CountDownLatch(1);
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(429).addHeader("Retry-After", "60"));
            server.start();
            SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
            try (HarvestSourceReader reader =
                    reader(
                            server,
                            HarvestSourceFactoryTest.options(),
                            context,
                            delay -> {
                                retryStarted.countDown();
                                Thread.sleep(delay);
                            })) {
                reader.open();
                Future<?> read =
                        executor.submit(
                                () -> {
                                    try {
                                        reader.pollNext(new Rows());
                                    } finally {
                                        Assertions.assertFalse(
                                                Thread.currentThread().isInterrupted());
                                    }
                                    return null;
                                });
                Assertions.assertNotNull(server.takeRequest(5, TimeUnit.SECONDS));
                Assertions.assertTrue(retryStarted.await(5, TimeUnit.SECONDS));
                reader.cancel();
                ExecutionException failure =
                        Assertions.assertThrows(
                                ExecutionException.class, () -> read.get(5, TimeUnit.SECONDS));
                Assertions.assertInstanceOf(IOException.class, failure.getCause());
                Assertions.assertEquals(1, server.getRequestCount());
                Assertions.assertArrayEquals(
                        new byte[] {1, 0}, reader.snapshotState(1).get(0).getState());
                Mockito.verify(context, Mockito.never()).signalNoMoreElement();
            }
        } finally {
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void interruptionStopsRetryAndKeepsInterruptFlag() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.enqueue(new MockResponse().setResponseCode(429));
            server.start();
            try (HarvestSourceReader reader =
                    reader(
                            server,
                            HarvestSourceFactoryTest.options(),
                            Mockito.mock(SourceReader.Context.class),
                            ignored -> {
                                throw new InterruptedException();
                            })) {
                reader.open();
                Assertions.assertThrows(
                        InterruptedException.class, () -> reader.pollNext(new Rows()));
                Assertions.assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            Assertions.assertEquals(1, server.getRequestCount());
        }
    }
}
