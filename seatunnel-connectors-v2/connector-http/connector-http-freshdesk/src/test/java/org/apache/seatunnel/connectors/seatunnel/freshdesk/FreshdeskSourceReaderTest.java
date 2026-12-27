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

package org.apache.seatunnel.connectors.seatunnel.freshdesk;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitEnumeratorState;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class FreshdeskSourceReaderTest {
    private MockWebServer server;
    private FreshdeskSourceReader reader;
    private SourceReader.Context context;
    private Collector<SeaTunnelRow> output;
    private Map<String, Object> options;
    private final List<SeaTunnelRow> rows = new ArrayList<>();

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        server = new MockWebServer();
        server.start();
        context = mock(SourceReader.Context.class);
        output = mock(Collector.class);
        when(output.getCheckpointLock()).thenReturn(new Object());
        doAnswer(
                        call -> {
                            rows.add(call.getArgument(0));
                            return null;
                        })
                .when(output)
                .collect(any(SeaTunnelRow.class));
        options = new HashMap<>();
        options.put("base_url", server.url("/").toString());
        options.put("token", "dummy-test-key");
        options.put("updated_since", "2026-01-01T00:00:00Z");
        options.put("allow_insecure_http", true);
        options.put("page_size", 1);
        options.put("retry", 1);
        options.put("retry_backoff_ms", 1);
        options.put("schema", Map.of("fields", Map.of("id", "bigint")));
        reader =
                (FreshdeskSourceReader)
                        source().createReader(new SingleSplitReaderContext(context));
        reader.open();
    }

    private FreshdeskSource source() {
        return (FreshdeskSource)
                new FreshdeskSourceFactory()
                        .<SeaTunnelRow, SingleSplit, SingleSplitEnumeratorState>createSource(
                                new TableSourceFactoryContext(
                                        ReadonlyConfig.fromMap(options),
                                        getClass().getClassLoader()))
                        .createSource();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (reader != null) {
            reader.close();
        }
        server.shutdown();
    }

    @Test
    void readsTwoPagesAndStopsWhenTheFinalFullPageHasNoLink() throws Exception {
        // The next Link supplies a page number but cannot change the original date or page size.
        server.enqueue(ticket(11).setHeader("Link", link("/api/v2/tickets?page=2")));
        server.enqueue(ticket(22));
        reader.pollNext(output);
        reader.pollNext(output);

        assertEquals(2, rows.size());
        assertEquals(11L, rows.get(0).getField(0));
        assertEquals(22L, rows.get(1).getField(0));
        assertEquals(2, server.getRequestCount());
        String expectedAuth =
                "Basic "
                        + Base64.getEncoder()
                                .encodeToString(
                                        "dummy-test-key:X".getBytes(StandardCharsets.UTF_8));
        for (int page = 1; page <= 2; page++) {
            RecordedRequest request = server.takeRequest(1, TimeUnit.SECONDS);
            assertNotNull(request);
            assertEquals("GET", request.getMethod());
            assertEquals(expectedAuth, request.getHeader("Authorization"));
            assertEquals("/api/v2/tickets", request.getRequestUrl().encodedPath());
            assertEquals(
                    "2026-01-01T00:00:00Z",
                    request.getRequestUrl().queryParameter("updated_since"));
            assertEquals("1", request.getRequestUrl().queryParameter("per_page"));
            assertEquals(Integer.toString(page), request.getRequestUrl().queryParameter("page"));
        }
        verify(context).signalNoMoreElement();
    }

    @Test
    void emptyBatchFinishes() throws Exception {
        server.enqueue(new MockResponse().setBody("[]"));
        reader.pollNext(output);
        assertTrue(rows.isEmpty());
        verify(context).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "https://other.example/api/v2/tickets?page=2",
                "/api/v2/contacts?page=2",
                "/api/v2/tickets?page=1",
                "/api/v2/tickets?page=3",
                "/api/v2/tickets?page=2&page=3",
                "/api/v2/tickets?page=2#fragment",
                "/api/v2/tickets"
            })
    void refusesInvalidContinuationWithoutEmittingOrRequestingAnotherPage(String target) {
        server.enqueue(ticket(11).setHeader("Link", link(target)));
        assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals(1, server.getRequestCount());
        assertTrue(rows.isEmpty());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void doesNotFollowRedirectsWithAuthorization() {
        server.enqueue(
                new MockResponse()
                        .setResponseCode(302)
                        .setHeader("Location", server.url("/elsewhere")));
        IOException failure = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(failure.getMessage().contains("HTTP 302"));
        assertEquals(1, server.getRequestCount());
        assertTrue(rows.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 503})
    void retriesTheSamePageOnTransientStatus(int status) throws Exception {
        server.enqueue(new MockResponse().setResponseCode(status).setHeader("Retry-After", "0"));
        server.enqueue(ticket(11));
        reader.pollNext(output);
        assertEquals(1, rows.size());
        assertEquals(server.takeRequest().getPath(), server.takeRequest().getPath());
        verify(context).signalNoMoreElement();
    }

    @Test
    void failsWithoutExposingAuthenticationResponse() {
        server.enqueue(new MockResponse().setResponseCode(401).setBody("dummy-test-key"));
        IOException failure = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(failure.getMessage().contains("HTTP 401"));
        assertFalse(failure.toString().contains("dummy-test-key"));
        assertEquals(1, server.getRequestCount());
    }

    @Test
    void failsAfterConfiguredRetries() {
        server.enqueue(new MockResponse().setResponseCode(503));
        server.enqueue(new MockResponse().setResponseCode(503));
        assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals(2, server.getRequestCount());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void doesNotRetryBeforeTheServerAllowsIt() {
        server.enqueue(new MockResponse().setResponseCode(429).setHeader("Retry-After", "61"));
        IOException failure = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(failure.getMessage().contains("Retry-After"));
        assertEquals(1, server.getRequestCount());
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "[null]", "[{\"id\":\"11\"}]", "[{\"id\":11}] true", "not JSON"})
    void malformedPageFailsWithoutEmittingRows(String body) {
        server.enqueue(new MockResponse().setBody(body));
        assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(rows.isEmpty());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void malformedChunkHeaderIsNotExposed() {
        server.enqueue(
                new MockResponse()
                        .setBody("private-ticket-fixture\r\n")
                        .removeHeader("Content-Length")
                        .setHeader("Transfer-Encoding", "chunked"));
        IOException failure = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals("Freshdesk ticket response could not be read", failure.getMessage());
        assertTrue(rows.isEmpty());
    }

    @Test
    void fullLastPageAtServiceCapFailsRatherThanReportingCompletion() {
        server.setDispatcher(
                new Dispatcher() {
                    @Override
                    public MockResponse dispatch(RecordedRequest request) {
                        int n = Integer.parseInt(request.getRequestUrl().queryParameter("page"));
                        MockResponse response = ticket(n);
                        return n < 300
                                ? response.setHeader(
                                        "Link", link("/api/v2/tickets?page=" + (n + 1)))
                                : response;
                    }
                });
        IOException failure = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(failure.getMessage().contains("300-page limit"));
        assertEquals(299, rows.size());
        assertEquals(300, server.getRequestCount());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void cancellationWakesRateLimitWait() throws Exception {
        server.enqueue(new MockResponse().setResponseCode(429).setHeader("Retry-After", "60"));
        FutureTask<Void> reading =
                new FutureTask<>(
                        () -> {
                            reader.pollNext(output);
                            return null;
                        });
        Thread thread = new Thread(reading, "freshdesk-retry-test");
        thread.setDaemon(true);
        thread.start();
        try {
            assertNotNull(server.takeRequest(2, TimeUnit.SECONDS));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            boolean waitingForRetry = false;
            do {
                waitingForRetry =
                        thread.getState() == Thread.State.TIMED_WAITING
                                && Arrays.stream(thread.getStackTrace())
                                        .anyMatch(
                                                frame ->
                                                        frame.getClassName()
                                                                        .equals(
                                                                                FreshdeskSourceReader
                                                                                        .class
                                                                                        .getName())
                                                                && frame.getMethodName()
                                                                        .equals("waitForRetry"));
                if (!waitingForRetry) {
                    Thread.sleep(10);
                }
            } while (!waitingForRetry && !reading.isDone() && System.nanoTime() < deadline);
            assertTrue(waitingForRetry, "The reader did not enter the rate-limit retry wait");
            reader.cancel();
            ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> reading.get(3, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof IOException);
        } finally {
            try {
                reader.close();
            } finally {
                thread.interrupt();
                thread.join(TimeUnit.SECONDS.toMillis(3));
            }
        }
        assertFalse(thread.isAlive(), "Retry reader did not exit on cancel");
        assertEquals(1, server.getRequestCount());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void configAndModeValidateBeforeReading() {
        FreshdeskSource valid = source();
        valid.setJobContext(new JobContext().setJobMode(JobMode.BATCH));
        assertThrows(
                IllegalArgumentException.class,
                () -> valid.setJobContext(new JobContext().setJobMode(JobMode.STREAMING)));
        options.put("allow_insecure_http", false);
        assertThrows(IllegalArgumentException.class, this::source);
        options.put("base_url", "https://trial.freshdesk.com");
        options.put("updated_since", "2026-01-01");
        assertThrows(IllegalArgumentException.class, this::source);
    }

    private static MockResponse ticket(int id) {
        return new MockResponse().setBody("[{\"id\":" + id + "}]");
    }

    private static String link(String target) {
        return "<" + target + ">; rel=\"next\"";
    }
}
