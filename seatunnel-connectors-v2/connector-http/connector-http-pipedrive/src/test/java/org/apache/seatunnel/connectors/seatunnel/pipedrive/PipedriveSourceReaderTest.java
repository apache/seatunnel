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

package org.apache.seatunnel.connectors.seatunnel.pipedrive;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.factory.FactoryUtil;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitEnumeratorState;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;
import okio.Buffer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Timeout(20)
class PipedriveSourceReaderTest {
    private MockWebServer server;
    private PipedriveSourceReader reader;
    private SourceReader.Context context;
    private Collector<SeaTunnelRow> output;
    private final List<SeaTunnelRow> rows = new ArrayList<>();

    static String deal(long id) {
        return "{\"id\":"
                + id
                + ",\"title\":\"Deal\",\"value\":0.123456789012345678,\"custom_fields\":{\"amount\":0.123456789012345678}}";
    }

    static String page(String cursor, String... deals) {
        return "{\"success\":true,\"data\":["
                + String.join(",", deals)
                + "],\"additional_data\":{\"next_cursor\":"
                + (cursor == null ? "null" : "\"" + cursor + "\"")
                + "}}";
    }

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
        reader = newReader(Map.of());
        reader.open();
    }

    private PipedriveSourceReader newReader(Map<String, Object> overrides) {
        Map<String, Object> values = PipedriveSourceFactoryTest.options();
        values.put("base_url", server.url("/api/v2").toString());
        values.put("allow_insecure_http", true);
        values.put("page_size", 2);
        values.put("retry", 0);
        values.put("retry_backoff_ms", 1);
        values.putAll(overrides);
        return new PipedriveSourceReader(
                new PipedriveConfig(PipedriveSourceFactoryTest.config(values)),
                CatalogTableUtil.buildWithConfig(PipedriveSourceFactoryTest.config(values)),
                new SingleSplitReaderContext(context));
    }

    private void replaceReader(Map<String, Object> overrides) throws Exception {
        reader.close();
        reader = newReader(overrides);
        reader.open();
    }

    @AfterEach
    void tearDown() throws Exception {
        reader.close();
        server.shutdown();
    }

    @Test
    void readsCursorPagesPreservingFiltersPrecisionAndTableId() throws Exception {
        replaceReader(
                Map.of(
                        "updated_since",
                        "2026-01-01T01:00:00+01:00",
                        "updated_until",
                        "2026-02-01T00:00:00Z"));
        String cursor = "opaque+/= &?\uD840\uDC00";
        server.enqueue(new MockResponse().setBody(page(cursor, deal(1), deal(2))));
        server.enqueue(new MockResponse().setBody(page(null, "{\"id\":3}")));
        reader.pollNext(output);
        reader.pollNext(output);
        assertEquals(3, rows.size());
        assertEquals(1L, rows.get(0).getField(0));
        assertEquals(new BigDecimal("0.123456789012345678"), rows.get(0).getField(2));
        assertEquals(
                new BigDecimal("0.123456789012345678"),
                ((Map<?, ?>) rows.get(0).getField(3)).get("amount"));
        assertNull(rows.get(2).getField(1));
        assertEquals("default.default.default", rows.get(0).getTableId());
        assertEquals(2, server.getRequestCount());
        RecordedRequest first = server.takeRequest();
        RecordedRequest second = server.takeRequest();
        assertEquals("GET", first.getMethod());
        assertEquals("/api/v2/deals", first.getRequestUrl().encodedPath());
        assertNull(first.getRequestUrl().queryParameter("cursor"));
        assertEquals(cursor, second.getRequestUrl().queryParameter("cursor"));
        for (RecordedRequest request : List.of(first, second)) {
            assertEquals("dummy-secret-token", request.getHeader("x-api-token"));
            assertFalse(request.getPath().contains("secret"));
            assertEquals("2", request.getRequestUrl().queryParameter("limit"));
            assertEquals("id", request.getRequestUrl().queryParameter("sort_by"));
            assertEquals("asc", request.getRequestUrl().queryParameter("sort_direction"));
            assertEquals(
                    "2026-01-01T01:00:00+01:00",
                    request.getRequestUrl().queryParameter("updated_since"));
            assertEquals(
                    "2026-02-01T00:00:00Z",
                    request.getRequestUrl().queryParameter("updated_until"));
        }
        verify(context).signalNoMoreElement();
    }

    @Test
    void cursorDeterminesCompletionEvenForEmptyOrFullPages() throws Exception {
        server.enqueue(new MockResponse().setBody(page("next")));
        server.enqueue(new MockResponse().setBody(page(null, deal(1), deal(2))));
        reader.pollNext(output);
        assertEquals(2, rows.size());
        assertEquals(2, server.getRequestCount());
        verify(context).signalNoMoreElement();
    }

    @Test
    void emptyDatasetCompletes() throws Exception {
        server.enqueue(new MockResponse().setBody(page(null)));
        reader.pollNext(output);
        assertTrue(rows.isEmpty());
        verify(context).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{}",
                "null",
                "[]",
                "",
                "{bad secret",
                "{} {}",
                "{\"success\":false,\"error\":\"secret\"}",
                "{\"success\":\"true\",\"data\":[],\"additional_data\":{\"next_cursor\":null}}",
                "{\"success\":true,\"data\":null,\"additional_data\":{\"next_cursor\":null}}",
                "{\"success\":true,\"data\":[],\"additional_data\":{}}",
                "{\"success\":true,\"data\":[],\"additional_data\":{\"next_cursor\":42}}",
                "{\"success\":true,\"data\":[],\"additional_data\":{\"next_cursor\":\" \"}}"
            })
    void malformedResponsesFailWithoutDataOrSecrets(String body) {
        server.enqueue(new MockResponse().setBody(body));
        Exception error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertFalse(error.toString().contains("secret"));
        assertNull(error.getCause());
        assertTrue(rows.isEmpty());
        verify(context, never()).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "42", "{\"id\":\"secret-invalid-long\"}"})
    void validatesEntirePageBeforeEmission(String badDeal) {
        server.enqueue(new MockResponse().setBody(page(null, deal(1), badDeal)));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertFalse(error.toString().contains("secret"));
        assertTrue(rows.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{\"success\":false,\"success\":true,\"data\":[],\"additional_data\":{\"next_cursor\":null}}",
                "{\"success\":true,\"data\":[],\"additional_data\":{\"next_cursor\":\"secret-next\",\"next_cursor\":null}}",
                "{\"success\":true,\"data\":[{\"id\":1,\"id\":2}],\"additional_data\":{\"next_cursor\":null}}",
                "{\"success\":true,\"data\":[{\"custom_fields\":{\"secret-field\":1,\"secret-field\":2}}],\"additional_data\":{\"next_cursor\":null}}"
            })
    void rejectsAmbiguousDuplicateJsonFields(String body) {
        server.enqueue(new MockResponse().setBody(body));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals("Pipedrive returned invalid JSON", error.getMessage());
        assertNull(error.getCause());
        assertTrue(rows.isEmpty());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void retriesLaterPagesWithoutReplayingEarlierRowsOrLosingFilters() throws Exception {
        replaceReader(Map.of("retry", 1, "updated_since", "2026-01-01T00:00:00Z"));
        server.enqueue(new MockResponse().setResponseCode(503));
        server.enqueue(new MockResponse().setBody(page("opaque+/= &?", deal(1))));
        server.enqueue(new MockResponse().setResponseCode(429).setHeader("Retry-After", "0"));
        server.enqueue(new MockResponse().setBody(page(null, deal(2))));
        reader.pollNext(output);
        assertEquals(List.of(1L, 2L), List.of(rows.get(0).getField(0), rows.get(1).getField(0)));
        assertEquals(2, rows.size());
        assertEquals(4, server.getRequestCount());
        RecordedRequest first = server.takeRequest();
        assertEquals(first.getPath(), server.takeRequest().getPath());
        RecordedRequest next = server.takeRequest();
        assertEquals(next.getPath(), server.takeRequest().getPath());
        assertEquals("opaque+/= &?", next.getRequestUrl().queryParameter("cursor"));
        assertEquals("2026-01-01T00:00:00Z", next.getRequestUrl().queryParameter("updated_since"));
        assertEquals("dummy-secret-token", next.getHeader("x-api-token"));
        verify(context).signalNoMoreElement();
    }

    @Test
    void malformedLaterPageDoesNotEmitAnyOfThatPageOrSignalCompletion() {
        server.enqueue(new MockResponse().setBody(page("next", deal(1))));
        server.enqueue(
                new MockResponse().setBody(page(null, deal(2), "{\"id\":\"secret-invalid\"}")));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals("Pipedrive deal does not match the configured schema", error.getMessage());
        assertNull(error.getCause());
        assertEquals(1, rows.size());
        assertEquals(1L, rows.get(0).getField(0));
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void readsMixedNestedCustomFieldsArraysAndNulls() throws Exception {
        String amountKey = "0123456789abcdef0123456789abcdef01234567";
        String textKey = "abcdef0123456789abcdef0123456789abcdef01";
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put(amountKey, "decimal(30,18)");
        nested.put(textKey, "string");
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("id", "bigint");
        fields.put("label_ids", "array<bigint>");
        fields.put("custom_fields", nested);
        fields.put("update_time", "string");
        replaceReader(Map.of("schema", Map.of("fields", fields)));
        server.enqueue(
                new MockResponse()
                        .setBody(
                                page(
                                        null,
                                        "{\"id\":1,\"label_ids\":[1,2],\"update_time\":\"2026-01-01T01:00:00+01:00\",\"custom_fields\":{\""
                                                + amountKey
                                                + "\":0.123456789012345678,\""
                                                + textKey
                                                + "\":null,\"undeclared\":true}}",
                                        "{\"id\":2,\"label_ids\":[],\"custom_fields\":null}")));
        reader.pollNext(output);
        assertArrayEquals(new Long[] {1L, 2L}, (Long[]) rows.get(0).getField(1));
        SeaTunnelRow custom = (SeaTunnelRow) rows.get(0).getField(2);
        assertEquals(new BigDecimal("0.123456789012345678"), custom.getField(0));
        assertNull(custom.getField(1));
        assertEquals("2026-01-01T01:00:00+01:00", rows.get(0).getField(3));
        assertArrayEquals(new Long[0], (Long[]) rows.get(1).getField(1));
        assertNull(rows.get(1).getField(2));
        assertNull(rows.get(1).getField(3));
        verify(context).signalNoMoreElement();
    }

    @Test
    void cancellationDuringEmissionStopsRemainingRowsAndPages() throws Exception {
        doAnswer(
                        call -> {
                            rows.add(call.getArgument(0));
                            reader.cancel();
                            return null;
                        })
                .when(output)
                .collect(any(SeaTunnelRow.class));
        server.enqueue(new MockResponse().setBody(page("next", deal(1), deal(2))));
        reader.pollNext(output);
        reader.pollNext(output);
        assertEquals(1, rows.size());
        assertEquals(1, server.getRequestCount());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void sinkFailurePropagatesWithoutRetryingOrSignallingCompletion() {
        IllegalStateException failure = new IllegalStateException("sink failed");
        doAnswer(
                        call -> {
                            throw failure;
                        })
                .when(output)
                .collect(any(SeaTunnelRow.class));
        server.enqueue(new MockResponse().setBody(page("next", deal(1), deal(2))));
        assertSame(
                failure, assertThrows(IllegalStateException.class, () -> reader.pollNext(output)));
        assertEquals(1, server.getRequestCount());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void truncatedBodyFailsWithoutPartialRowsOrImplicitRetry() throws Exception {
        replaceReader(Map.of("retry", 2));
        server.enqueue(
                new MockResponse()
                        .setBody(page(null, deal(1), deal(2)))
                        .setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(error.getMessage().contains("transport/read failed"));
        assertNull(error.getCause());
        assertTrue(rows.isEmpty());
        assertEquals(1, server.getRequestCount());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void rejectsOversizedPageAndCursorCycle() throws Exception {
        server.enqueue(new MockResponse().setBody(page(null, deal(1), deal(2), deal(3))));
        assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(rows.isEmpty());
        replaceReader(Map.of());
        server.enqueue(new MockResponse().setBody(page("a", deal(1))));
        server.enqueue(new MockResponse().setBody(page("b", deal(2))));
        server.enqueue(new MockResponse().setBody(page("a", deal(3))));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(error.getMessage().contains("repeated a cursor"));
        assertEquals(2, rows.size());
        verify(context, never()).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(ints = {204, 301, 302, 307, 308, 400, 401, 403, 404, 409})
    void failsPermanentErrorsAndNeverFollowsRedirect(int status) throws Exception {
        replaceReader(Map.of("retry", 2));
        server.enqueue(
                new MockResponse()
                        .setResponseCode(status)
                        .setHeader("Location", server.url("/leak"))
                        .setBody("secret"));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(error.getMessage().contains("HTTP " + status));
        assertFalse(error.toString().contains("secret"));
        assertEquals(1, server.getRequestCount());
    }

    @Test
    void retries429And503WithIdenticalRequest() throws Exception {
        replaceReader(Map.of("retry", 2));
        server.enqueue(new MockResponse().setResponseCode(429).setHeader("Retry-After", "0"));
        server.enqueue(new MockResponse().setResponseCode(503));
        server.enqueue(new MockResponse().setBody(page(null, deal(1))));
        reader.pollNext(output);
        assertEquals(1, rows.size());
        assertEquals(3, server.getRequestCount());
        String path = server.takeRequest().getPath();
        assertEquals(path, server.takeRequest().getPath());
        assertEquals(path, server.takeRequest().getPath());
    }

    @ParameterizedTest
    @ValueSource(ints = {302, 401, 429, 503})
    void errorAndRedirectBodiesDoNotDelayFailureOrRetry(int status) throws Exception {
        replaceReader(Map.of("retry", 1));
        server.enqueue(
                new MockResponse()
                        .setResponseCode(status)
                        .setHeader("Location", server.url("/leak"))
                        .setHeader("Retry-After", "0")
                        .setBody("secret-error-body")
                        .throttleBody(1, 1, TimeUnit.SECONDS));
        boolean retryable = status == 429 || status == 503;
        if (retryable) {
            server.enqueue(new MockResponse().setBody(page(null, deal(1))));
        }
        long started = System.nanoTime();
        if (retryable) {
            reader.pollNext(output);
            assertEquals(1, rows.size());
            assertEquals(2, server.getRequestCount());
        } else {
            IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
            assertEquals("Pipedrive request failed with HTTP " + status, error.getMessage());
            assertTrue(rows.isEmpty());
            assertEquals(1, server.getRequestCount());
        }
        assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(5));
    }

    @ParameterizedTest
    @ValueSource(ints = {500, 502, 504, 599})
    void serverErrorsUseOnlyTheConfiguredAdditionalAttempts(int status) throws Exception {
        replaceReader(Map.of("retry", 1));
        server.enqueue(new MockResponse().setResponseCode(status));
        server.enqueue(new MockResponse().setBody(page(null, deal(1))));
        reader.pollNext(output);
        assertEquals(2, server.getRequestCount());
        assertEquals(1, rows.size());
        verify(context).signalNoMoreElement();
    }

    @Test
    void positiveRetryAfterIsNotRetriedEarly() throws Exception {
        replaceReader(Map.of("retry", 1));
        server.enqueue(new MockResponse().setResponseCode(429).setHeader("Retry-After", "1"));
        server.enqueue(new MockResponse().setBody(page(null)));
        long started = System.nanoTime();
        reader.pollNext(output);
        assertTrue(System.nanoTime() - started >= TimeUnit.SECONDS.toNanos(1));
        assertEquals(2, server.getRequestCount());
        verify(context).signalNoMoreElement();
    }

    @Test
    void doesNotReplayResponseCookiesOnLaterPages() throws Exception {
        server.enqueue(
                new MockResponse()
                        .setHeader("Set-Cookie", "session=secret; Path=/")
                        .setBody(page("next", deal(1))));
        server.enqueue(new MockResponse().setBody(page(null, deal(2))));
        reader.pollNext(output);
        assertNull(server.takeRequest().getHeader("Cookie"));
        assertNull(server.takeRequest().getHeader("Cookie"));
        assertEquals(2, rows.size());
    }

    @Test
    void rejectsUnpairedSurrogateBeforeEmittingItsPage() {
        server.enqueue(new MockResponse().setBody(page("\\uD800", deal(1))));
        server.enqueue(new MockResponse().setBody(page(null, deal(2))));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(error.getMessage().contains("next_cursor"));
        assertTrue(rows.isEmpty());
        assertEquals(1, server.getRequestCount());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void rejectsOversizedCursorBeforeEmittingItsPage() {
        server.enqueue(new MockResponse().setBody(page("a".repeat(4096), deal(1))));
        server.enqueue(new MockResponse().setBody(page("b".repeat(4097), deal(2))));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals("Pipedrive next_cursor exceeds 4096 UTF-16 code units", error.getMessage());
        assertEquals(2, server.getRequestCount());
        assertEquals(1, rows.size());
        assertEquals(1L, rows.get(0).getField(0));
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void boundsHistoryForManyShortCursors() throws IOException {
        PipedriveSourceReader.CursorHistory history = new PipedriveSourceReader.CursorHistory();
        for (int i = 0; i < 100_000; i++) {
            history.record(Integer.toString(i));
        }
        IOException error = assertThrows(IOException.class, () -> history.record("next"));
        assertTrue(error.getMessage().contains("cursor history limit exceeded"));
        IOException cycle = assertThrows(IOException.class, () -> history.record("0"));
        assertTrue(cycle.getMessage().contains("repeated a cursor"));
    }

    @Test
    void boundsTotalCursorLengthIndependentlyOfPageCount() throws IOException {
        PipedriveSourceReader.CursorHistory history = new PipedriveSourceReader.CursorHistory();
        String prefix = "x".repeat(4092);
        // 2048 distinct cursors of 4096 code units fill the history exactly.
        for (int i = 0; i < 2048; i++) {
            history.record(prefix + (1000 + i));
        }
        IOException error = assertThrows(IOException.class, () -> history.record("x"));
        assertTrue(error.getMessage().contains("cursor history limit exceeded"));
    }

    @Test
    void detectsLongerCursorCyclesBeforeEmittingTheRepeatedPage() {
        server.enqueue(new MockResponse().setBody(page("a", deal(1))));
        server.enqueue(new MockResponse().setBody(page("b", deal(2))));
        server.enqueue(new MockResponse().setBody(page("a", deal(3))));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals("Pipedrive deals pagination repeated a cursor", error.getMessage());
        assertEquals(List.of(1L, 2L), List.of(rows.get(0).getField(0), rows.get(1).getField(0)));
        assertEquals(2, rows.size());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void exhaustedRetryFailsRatherThanSignallingEnd() throws Exception {
        replaceReader(Map.of("retry", 1));
        server.enqueue(new MockResponse().setResponseCode(500));
        server.enqueue(new MockResponse().setResponseCode(500));
        assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals(2, server.getRequestCount());
        verify(context, never()).signalNoMoreElement();
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "3600",
                "99999999999999999999999999999999",
                "EEE, dd MMM uuuu HH:mm:ss 'GMT'",
                "EEEE, dd-MMM-yy HH:mm:ss 'GMT'",
                "EEE MMM  d HH:mm:ss uuuu"
            })
    void longRetryAfterFailsWithoutRetryingEarly(String retryAfter) throws Exception {
        if (retryAfter.startsWith("EEE")) {
            retryAfter =
                    ZonedDateTime.now(ZoneOffset.UTC)
                            .plusMonths(2)
                            .withDayOfMonth(1)
                            .format(DateTimeFormatter.ofPattern(retryAfter, Locale.US));
        }
        replaceReader(Map.of("retry", 2));
        server.enqueue(
                new MockResponse().setResponseCode(429).setHeader("Retry-After", retryAfter));
        server.enqueue(new MockResponse().setBody(page(null)));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertTrue(error.getMessage().contains("Retry-After"));
        assertEquals(1, server.getRequestCount());
    }

    @ParameterizedTest
    @ValueSource(strings = {"not-a-date", "Fri, 01 Jan 2038 00:00:00 GMT garbage"})
    void retryAfterHttpDateAndMalformedHeader(String malformed) throws Exception {
        replaceReader(Map.of("retry", 2));
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "Wed, 21 Oct 2015 07:28:00 GMT"));
        server.enqueue(new MockResponse().setResponseCode(503).setHeader("Retry-After", malformed));
        server.enqueue(new MockResponse().setBody(page(null)));
        reader.pollNext(output);
        assertEquals(3, server.getRequestCount());
    }

    @Test
    void oversizedResponseFailsWithoutCompleting() {
        server.enqueue(
                new MockResponse().setBody(" ".repeat(32 * 1024 * 1024) + page(null, deal(1))));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals(
                "Pipedrive page exceeds 32 MiB after decompression; reduce page_size",
                error.getMessage());
        assertNull(error.getCause());
        assertEquals(0, error.getSuppressed().length);
        assertTrue(rows.isEmpty());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void readsGzipResponse() throws Exception {
        server.enqueue(gzipResponse(page(null, deal(1)).getBytes(StandardCharsets.UTF_8)));
        reader.pollNext(output);
        assertEquals(1L, rows.get(0).getField(0));
        verify(context).signalNoMoreElement();
    }

    @Test
    void acceptsExactlyTheDecompressedPageLimit() throws Exception {
        byte[] body = new byte[32 * 1024 * 1024];
        java.util.Arrays.fill(body, (byte) ' ');
        byte[] validPage = page(null, deal(1)).getBytes(StandardCharsets.UTF_8);
        System.arraycopy(validPage, 0, body, body.length - validPage.length, validPage.length);
        server.enqueue(gzipResponse(body));
        reader.pollNext(output);
        assertEquals(1L, rows.get(0).getField(0));
        verify(context).signalNoMoreElement();
    }

    @Test
    void corruptedGzipFailsWithoutEmittingOrRetrying() throws Exception {
        replaceReader(Map.of("retry", 2));
        server.enqueue(
                new MockResponse()
                        .setHeader("Content-Encoding", "gzip")
                        .setBody("secret-invalid-gzip"));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertFalse(error.toString().contains("secret"));
        assertNull(error.getCause());
        assertEquals(0, error.getSuppressed().length);
        assertEquals(1, server.getRequestCount());
        assertTrue(rows.isEmpty());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void responseSizeLimitAppliesAfterDecompression() throws Exception {
        // The compressed entity is small; only a decompressed-byte limit rejects this page.
        byte[] body = new byte[32 * 1024 * 1024 + 1];
        java.util.Arrays.fill(body, (byte) ' ');
        byte[] validPage = page(null, deal(1)).getBytes(StandardCharsets.UTF_8);
        System.arraycopy(validPage, 0, body, body.length - validPage.length, validPage.length);
        server.enqueue(gzipResponse(body));
        IOException error = assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals(
                "Pipedrive page exceeds 32 MiB after decompression; reduce page_size",
                error.getMessage());
        assertNull(error.getCause());
        assertEquals(0, error.getSuppressed().length);
        assertTrue(rows.isEmpty());
        verify(context, never()).signalNoMoreElement();
    }

    private static MockResponse gzipResponse(byte[] body) throws IOException {
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(compressed)) {
            gzip.write(body);
        }
        return new MockResponse()
                .setHeader("Content-Encoding", "gzip")
                .setBody(new Buffer().write(compressed.toByteArray()));
    }

    @Test
    void socketTimeoutFailsWithoutImplicitTransportRetry() throws Exception {
        replaceReader(Map.of("retry", 2, "request_timeout_ms", 100));
        server.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
        assertThrows(IOException.class, () -> reader.pollNext(output));
        assertEquals(1, server.getRequestCount());
        verify(context, never()).signalNoMoreElement();
    }

    @Test
    void cancellationAbortsIoWithoutWaitingForCheckpointLock() throws Exception {
        server.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
        CompletableFuture<?> pending =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                reader.pollNext(output);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        assertNotNull(server.takeRequest(5, TimeUnit.SECONDS));
        synchronized (output.getCheckpointLock()) {
            reader.cancel();
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> pending.get(5, TimeUnit.SECONDS));
        }
        verify(context, never()).signalNoMoreElement();
        assertThrows(IOException.class, () -> reader.open());
    }

    @Test
    void cancellationAbortsBodyReadAfterHeadersWereReceived() throws Exception {
        server.enqueue(
                new MockResponse()
                        .setBody(page(null, deal(1)))
                        .throttleBody(1, 1, TimeUnit.SECONDS));
        CompletableFuture<Void> pending = new CompletableFuture<>();
        Thread polling =
                new Thread(
                        () -> {
                            try {
                                reader.pollNext(output);
                                pending.complete(null);
                            } catch (Exception e) {
                                pending.completeExceptionally(e);
                            }
                        },
                        "pipedrive-body-read-test");
        polling.start();
        try {
            assertNotNull(server.takeRequest(5, TimeUnit.SECONDS));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            boolean readingBody = false;
            while (!pending.isDone() && System.nanoTime() < deadline) {
                readingBody =
                        java.util.Arrays.stream(polling.getStackTrace())
                                .anyMatch(frame -> "readPage".equals(frame.getMethodName()));
                if (readingBody) {
                    break;
                }
                Thread.sleep(10);
            }
            assertTrue(readingBody, "Cancel only after receiving headers and entering body read");
            assertFalse(pending.isDone());
            reader.cancel();
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> pending.get(5, TimeUnit.SECONDS));
            assertTrue(rows.isEmpty());
            verify(context, never()).signalNoMoreElement();
        } finally {
            reader.close();
            polling.join(5000);
        }
    }

    @Test
    void completionAcknowledgementDoesNotBlockCancellation() throws Exception {
        server.enqueue(new MockResponse().setBody(page(null)));
        CountDownLatch acknowledging = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(
                        call -> {
                            acknowledging.countDown();
                            assertTrue(release.await(5, TimeUnit.SECONDS));
                            return null;
                        })
                .when(context)
                .signalNoMoreElement();
        CompletableFuture<Void> polling =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                reader.pollNext(output);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        try {
            assertTrue(acknowledging.await(5, TimeUnit.SECONDS));
            CompletableFuture.runAsync(reader::cancel).get(2, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            polling.get(5, TimeUnit.SECONDS);
        }
        reader.pollNext(output);
        verify(context).signalNoMoreElement();
        assertEquals(1, server.getRequestCount());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cancellationAndInterruptionStopRetryWait(boolean interrupt) throws Exception {
        replaceReader(Map.of("retry", 2));
        server.enqueue(new MockResponse().setResponseCode(429).setHeader("Retry-After", "60"));
        CompletableFuture<Void> pending = new CompletableFuture<>();
        AtomicBoolean interruptPreserved = new AtomicBoolean();
        Thread polling =
                new Thread(
                        () -> {
                            try {
                                reader.pollNext(output);
                                pending.complete(null);
                            } catch (Exception e) {
                                interruptPreserved.set(Thread.currentThread().isInterrupted());
                                pending.completeExceptionally(e);
                            }
                        },
                        "pipedrive-retry-test");
        polling.start();
        try {
            assertNotNull(server.takeRequest(5, TimeUnit.SECONDS));
            // Receipt by the server alone does not prove that the reader reached its retry wait.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (polling.getState() != Thread.State.TIMED_WAITING
                    && !pending.isDone()
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertEquals(Thread.State.TIMED_WAITING, polling.getState());
            if (interrupt) {
                polling.interrupt();
            } else {
                reader.cancel();
            }
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> pending.get(5, TimeUnit.SECONDS));
            assertEquals(interrupt, interruptPreserved.get());
            assertEquals(1, server.getRequestCount());
            verify(context, never()).signalNoMoreElement();
        } finally {
            reader.close();
            polling.join(5000);
        }
    }

    @Test
    void productionFactoryCreatesAWorkingReader() throws Exception {
        Map<String, Object> options = PipedriveSourceFactoryTest.options();
        options.put("base_url", server.url("/api/v2").toString());
        options.put("allow_insecure_http", true);
        TableSourceFactory factory =
                FactoryUtil.discoverFactory(
                        getClass().getClassLoader(), TableSourceFactory.class, "Pipedrive");
        SeaTunnelSource<SeaTunnelRow, SingleSplit, SingleSplitEnumeratorState> source =
                factory.<SeaTunnelRow, SingleSplit, SingleSplitEnumeratorState>createSource(
                                new TableSourceFactoryContext(
                                        PipedriveSourceFactoryTest.config(options),
                                        getClass().getClassLoader()))
                        .createSource();
        SourceReader<SeaTunnelRow, SingleSplit> factoryReader = source.createReader(context);
        try {
            factoryReader.open();
            factoryReader.addSplits(List.of(new SingleSplit(null)));
            server.enqueue(new MockResponse().setBody(page(null, deal(7))));
            factoryReader.pollNext(output);
            assertEquals(7L, rows.get(0).getField(0));
            verify(context).signalNoMoreElement();
        } finally {
            factoryReader.close();
        }
    }

    @Test
    void checkpointRecoveryReplaysFromFirstPage() throws Exception {
        server.enqueue(new MockResponse().setBody(page("next", deal(1))));
        server.enqueue(new MockResponse().setResponseCode(500));
        assertThrows(IOException.class, () -> reader.pollNext(output));
        List<SingleSplit> checkpoint = reader.snapshotState(1);
        assertNull(checkpoint.get(0).getState());
        server.takeRequest();
        server.takeRequest();
        replaceReader(Map.of());
        reader.addSplits(checkpoint);
        server.enqueue(new MockResponse().setBody(page(null, deal(1), deal(2))));
        reader.pollNext(output);
        assertNull(server.takeRequest().getRequestUrl().queryParameter("cursor"));
        assertEquals(
                List.of(1L, 1L, 2L),
                List.of(rows.get(0).getField(0), rows.get(1).getField(0), rows.get(2).getField(0)));
    }
}
