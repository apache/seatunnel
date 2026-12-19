/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.sendgrid;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;

import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Reader-level tests against a MockWebServer, covering the design-note contract matrix. */
class SendGridSourceReaderTest {
    /** Low-entropy fixture key: real-looking shape, safe for public repositories. */
    private static final String API_KEY =
            "SG.0000000000000000000000.0000000000000000000000000000000000000000000";

    private MockWebServer server;

    @BeforeEach
    void startServer() throws IOException {
        server = new MockWebServer();
        server.start();
    }

    @AfterEach
    void stopServer() throws IOException {
        server.shutdown();
    }

    static Map<String, Object> options(String resource, String end) {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("api_key", API_KEY);
        options.put("resource", resource);
        options.put("start_date", "2024-01-01T00:00:00Z");
        if (end != null) {
            options.put("end_date", end);
        }
        options.put("page_size", 2);
        options.put("retry_attempts", 0);
        return options;
    }

    private Map<String, Object> mockOptions(String resource, String end) {
        Map<String, Object> options = options(resource, end);
        // MockWebServer serves plain http: the test-only insecure switch covers it, mirroring
        // how the e2e fixture points the connector at the mock container.
        options.put("base_url", server.url("/").toString());
        options.put("allow_insecure_url", true);
        return options;
    }

    private static MockResponse jsonResponse(String body) {
        return new MockResponse().setHeader("Content-Type", "application/json").setBody(body);
    }

    /** One blocks/bounces record, with an unknown extra field the connector must ignore. */
    static String blockRecord(String email, long created) {
        return "{\"created\":"
                + created
                + ",\"email\":\""
                + email
                + "\",\"reason\":\"error dialing remote address: no route to host\","
                + "\"status\":\"4.0.0\",\"unknown_extra_field\":\"ignored\"}";
    }

    static String spamRecord(String email, long created, String ip) {
        return "{\"created\":" + created + ",\"email\":\"" + email + "\",\"ip\":\"" + ip + "\"}";
    }

    static String page(String... records) {
        StringBuilder rows = new StringBuilder();
        for (String record : records) {
            rows.append(record).append(",");
        }
        return "[" + rows.substring(0, Math.max(0, rows.length() - 1)) + "]";
    }

    static RecordingContext context() {
        return new RecordingContext();
    }

    static Collector<SeaTunnelRow> collector(List<SeaTunnelRow> collected) {
        return new Collector<SeaTunnelRow>() {
            @Override
            public void collect(SeaTunnelRow record) {
                collected.add(record);
            }

            @Override
            public Object getCheckpointLock() {
                return collected;
            }
        };
    }

    private List<SeaTunnelRow> readAll(SendGridSourceReader reader) throws Exception {
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        reader.internalPollNext(collector(collected));
        return collected;
    }

    // 1. request construction: Bearer auth, epoch-second window mapping, limit and offset.
    @Test
    void bouncesRequestCarriesBearerAuthAndEpochWindow() throws Exception {
        server.enqueue(jsonResponse(page(blockRecord("a@example.com", 1704067200))));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions("bounces", "2024-02-01T03:04:05Z"))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertEquals("Bearer " + API_KEY, request.getHeader("Authorization"));
        Assertions.assertEquals(
                "/v3/suppression/bounces?start_time=1704067200&end_time=1706756645&limit=2&offset=0",
                request.getPath());
        Assertions.assertEquals(1, rows.size());
        SeaTunnelRow row = rows.get(0);
        Assertions.assertEquals(4, row.getArity(), "the bounces layout has 4 fixed columns");
        Assertions.assertEquals(1704067200L, row.getField(0), "created is raw epoch seconds");
        Assertions.assertEquals("a@example.com", row.getField(1));
        Assertions.assertEquals("4.0.0", row.getField(3));
    }

    // 2. a non-UTC offset and a bare date both map losslessly to epoch seconds.
    @Test
    void windowWithNonUtcOffsetMapsToEpochSeconds() throws Exception {
        Map<String, Object> map = mockOptions("bounces", "2024-01-31");
        map.put("start_date", "2024-01-02T00:00:00+08:00");
        server.enqueue(jsonResponse(page()));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(ReadonlyConfig.fromMap(map)), context());
        readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertEquals(
                "/v3/suppression/bounces?start_time=1704124800&end_time=1706659200&limit=2&offset=0",
                request.getPath(),
                "2024-01-02T00:00:00+08:00 is 1704124800Z, 2024-01-31 is midnight UTC");
    }

    // 3. spam_reports maps to its own endpoint and emits the three-column ip layout.
    @Test
    void spamReportsRequestMapsIpSchema() throws Exception {
        server.enqueue(
                jsonResponse(page(spamRecord("user@example.com", 1704067200, "10.63.202.100"))));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(
                                ReadonlyConfig.fromMap(mockOptions("spam_reports", "2024-01-02"))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertEquals(
                "/v3/suppression/spam_reports"
                        + "?start_time=1704067200&end_time=1704153600&limit=2&offset=0",
                request.getPath());
        Assertions.assertEquals(1, rows.size());
        SeaTunnelRow row = rows.get(0);
        Assertions.assertEquals(3, row.getArity(), "the spam_reports layout has 3 fixed columns");
        Assertions.assertEquals(1704067200L, row.getField(0));
        Assertions.assertEquals("user@example.com", row.getField(1));
        Assertions.assertEquals("10.63.202.100", row.getField(2), "ip is extracted, not a status");
    }

    // 4. a full page steps the offset; a page shorter than page_size ends the read.
    @Test
    void fullPageStepsOffsetAndShortPageEnds() throws Exception {
        server.enqueue(
                jsonResponse(
                        page(
                                blockRecord("a@example.com", 1704067200),
                                blockRecord("b@example.com", 1704067201))));
        server.enqueue(jsonResponse(page(blockRecord("c@example.com", 1704067202))));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(
                                ReadonlyConfig.fromMap(mockOptions("blocks", "2024-01-02"))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        Assertions.assertEquals(3, rows.size());
        server.takeRequest();
        RecordedRequest second = server.takeRequest();
        Assertions.assertEquals(
                "/v3/suppression/blocks?start_time=1704067200&end_time=1704153600&limit=2&offset=2",
                second.getPath(),
                "page two steps the offset, there is no cursor");
        Assertions.assertEquals(2, server.getRequestCount(), "no request after a short page");
    }

    // 5. an empty first page signals no more element without extra requests.
    @Test
    void emptyFirstPageEndsTheRead() throws Exception {
        server.enqueue(jsonResponse("[]"));
        RecordingContext context = context();
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(
                                ReadonlyConfig.fromMap(mockOptions("bounces", "2024-01-02"))),
                        context);
        Assertions.assertTrue(readAll(reader).isEmpty());
        Assertions.assertTrue(context.noMoreElement);
        Assertions.assertEquals(1, server.getRequestCount());
    }

    // 6. a created value is carried as the raw epoch seconds the server reported.
    @Test
    void createdIsCarriedAsRawEpochSeconds() throws Exception {
        server.enqueue(jsonResponse(page(blockRecord("raw@example.com", 1704067599))));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(
                                ReadonlyConfig.fromMap(mockOptions("bounces", "2024-01-02"))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);
        Assertions.assertEquals(1704067599L, rows.get(0).getField(0), "no timezone shift");
    }

    // 7. a reader re-created mid-pagination re-reads the whole window from offset 0.
    @Test
    void restartRereadsTheWholeWindowFromTheFirstPage() throws Exception {
        SendGridConfig config =
                new SendGridConfig(ReadonlyConfig.fromMap(mockOptions("bounces", "2024-01-02")));

        // First attempt completes after one short page.
        server.enqueue(jsonResponse(page(blockRecord("a@example.com", 1704067200))));
        SendGridSourceReader first = new SendGridSourceReader(config, context());
        List<SeaTunnelRow> firstAttempt = new ArrayList<>(readAll(first));

        // A restart re-reads the same window from offset 0 with a longer listing.
        server.enqueue(
                jsonResponse(
                        page(
                                blockRecord("a@example.com", 1704067200),
                                blockRecord("b@example.com", 1704067201))));
        server.enqueue(jsonResponse(page(blockRecord("c@example.com", 1704067202))));
        SendGridSourceReader restarted = new SendGridSourceReader(config, context());
        List<SeaTunnelRow> secondAttempt = readAll(restarted);

        Assertions.assertEquals(1, firstAttempt.size());
        Assertions.assertEquals(
                3, secondAttempt.size(), "the restart re-reads from offset 0, never resumes");
        RecordedRequest restartRequest = server.takeRequest();
        server.takeRequest();
        RecordedRequest requestTwo = server.takeRequest();
        Assertions.assertTrue(
                restartRequest.getPath().endsWith("offset=0"), "restart begins at offset 0");
        Assertions.assertTrue(requestTwo.getPath().endsWith("offset=2"));
        Assertions.assertEquals("a@example.com", secondAttempt.get(0).getField(1));
    }

    // 8. max_records fails the whole page before any row is emitted, never truncates.
    @Test
    void maxRecordsFailsInsteadOfTruncating() throws Exception {
        Map<String, Object> map = mockOptions("bounces", "2024-01-02");
        map.put("max_records", 1);
        server.enqueue(
                jsonResponse(
                        page(
                                blockRecord("a@example.com", 1704067200),
                                blockRecord("b@example.com", 1704067201))));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(ReadonlyConfig.fromMap(map)), context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        Assertions.assertTrue(error.getMessage().contains("max_records"), error.getMessage());
        Assertions.assertTrue(
                collected.isEmpty(), "an over-limit page never reaches the collector partially");
        Assertions.assertEquals(1, server.getRequestCount());
    }

    // 9. a 429 with Retry-After is retried and then succeeds.
    @Test
    void retryAfter429ThenSuccess() throws Exception {
        Map<String, Object> options = mockOptions("bounces", "2024-01-02");
        options.put("retry_attempts", 2);
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "1")
                        .setBody("{\"errors\":[{\"message\":\"rate limit exceeded\"}]}"));
        server.enqueue(jsonResponse(page(blockRecord("a@example.com", 1704067200))));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(ReadonlyConfig.fromMap(options)), context());
        Assertions.assertEquals(1, readAll(reader).size());
        Assertions.assertEquals(2, server.getRequestCount());
    }

    // 10. retry exhaustion fails with the page index, attempt count, last status and the
    // provider's bounded error summary - not the provider's response text.
    @Test
    void retryExhaustionFailsWithAnActionableError() throws Exception {
        Map<String, Object> options = mockOptions("bounces", "2024-01-02");
        options.put("retry_attempts", 1);
        String throttled = "{\"errors\":[{\"message\":\"rate limit exceeded\",\"field\":null}]}";
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "1")
                        .setBody(throttled));
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "1")
                        .setBody(throttled));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(ReadonlyConfig.fromMap(options)), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("page 0"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("2 attempts"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("429"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("1 error(s)"),
                "the bounded provider error summary is surfaced");
        Assertions.assertFalse(
                error.getMessage().contains("rate limit exceeded"),
                "provider body text never reaches job diagnostics");
        Assertions.assertTrue(
                error.getMessage().contains("restarts the whole window"), error.getMessage());
    }

    // 11. a non-transient 4xx fails immediately, without consuming a retry, with the bounded
    // summary - and without the provider's response text.
    @Test
    void nonTransient4xxFailsImmediatelyWithRedactedError() throws Exception {
        Map<String, Object> options = mockOptions("bounces", "2024-01-02");
        options.put("retry_attempts", 3);
        server.enqueue(
                new MockResponse()
                        .setResponseCode(403)
                        .setBody(
                                "{\"errors\":[{\"message\":\"access forbidden\","
                                        + "\"field\":\"authorization\"}]}"));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(ReadonlyConfig.fromMap(options)), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("403"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("field authorization"), error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains("access forbidden"),
                "provider body text never reaches job diagnostics");
        Assertions.assertEquals(1, server.getRequestCount(), "a 4xx is never retried");
    }

    // 12. retry delays: Retry-After is honored, everything is capped, junk falls back.
    @Test
    void retryDelayHonorsHeaderAndCapsIt() {
        Assertions.assertEquals(1000, SendGridSourceReader.retryDelayMs(0, null));
        Assertions.assertEquals(2000, SendGridSourceReader.retryDelayMs(1, null));
        Assertions.assertEquals(30000, SendGridSourceReader.retryDelayMs(0, "30"));
        Assertions.assertEquals(
                SendGridSourceReader.MAX_RETRY_WAIT_MS,
                SendGridSourceReader.retryDelayMs(0, "3600"),
                "an oversized Retry-After is capped");
        Assertions.assertEquals(
                SendGridSourceReader.MAX_RETRY_WAIT_MS,
                SendGridSourceReader.retryDelayMs(0, "9223372036854775807"),
                "a maximal Retry-Second value cannot overflow the millisecond conversion");
        Assertions.assertEquals(
                4000, SendGridSourceReader.retryDelayMs(2, "not-a-number"), "junk falls back");
    }

    // 13. the retry wait ends early when the reader is closed.
    @Test
    void closeEndsTheRetryWaitEarly() throws Exception {
        Map<String, Object> options = mockOptions("bounces", "2024-01-02");
        options.put("retry_attempts", 2);
        options.put("request_timeout_ms", "500");
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "60")
                        .setBody("{\"errors\":[]}"));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(ReadonlyConfig.fromMap(options)), context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        // The closer waits for the first request to be served, so the 429 is already being
        // handled by the reader before close races it: the fixed delay cannot close the reader
        // before the retry path is exercised.
        Thread closer =
                new Thread(
                        () -> {
                            try {
                                server.takeRequest();
                                Thread.sleep(100);
                                reader.close();
                            } catch (Exception ignored) {
                            }
                        },
                        "sendgrid-test-closer");
        closer.start();
        long began = System.nanoTime();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        long waitedMs = (System.nanoTime() - began) / 1000000L;
        closer.join();
        Assertions.assertTrue(error.getMessage().contains("cancelled"), error.getMessage());
        Assertions.assertTrue(
                waitedMs < 5000, "the close must cut the 60s wait, waited " + waitedMs + " ms");
    }

    // 14. bad options fail at validation before any network activity; page_size is clamped.
    @Test
    void configValidationRejectsAmbiguousInput() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new SendGridConfig(
                                ReadonlyConfig.fromMap(options("bounces", "2024-01-02T00:00:00"))),
                "a time without an offset is ambiguous and rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = options("bounces", null);
                    map.put("end_date", "2023-12-31");
                    new SendGridConfig(ReadonlyConfig.fromMap(map));
                },
                "end before start is rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new SendGridConfig(ReadonlyConfig.fromMap(options("suppressions", null))),
                "an unknown resource is rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = options("bounces", null);
                    map.put("api_key", "");
                    new SendGridConfig(ReadonlyConfig.fromMap(map));
                },
                "an empty api key is rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = options("bounces", "2024-01-02");
                    map.put("retry_attempts", 11);
                    new SendGridConfig(ReadonlyConfig.fromMap(map));
                },
                "retry_attempts outside 0..10 is rejected");
        Assertions.assertEquals(
                500,
                new SendGridConfig(
                                ReadonlyConfig.fromMap(
                                        withPageSize(options("bounces", "2024-01-02"), 9000)))
                        .getPageSize(),
                "page_size is clamped to the API maximum");
        Assertions.assertEquals(
                1,
                new SendGridConfig(
                                ReadonlyConfig.fromMap(
                                        withPageSize(options("bounces", "2024-01-02"), 0)))
                        .getPageSize(),
                "page_size is clamped up to 1");
    }

    // 15. a body that keeps making progress under the socket inactivity gap still fails at
    // the shared elapsed deadline; the failure names the deadline, not a provider body.
    @Test
    void slowBodyFailsAtTheElapsedDeadline() throws Exception {
        Map<String, Object> options = mockOptions("blocks", "2024-01-02");
        options.put("retry_attempts", 0);
        options.put("request_timeout_ms", 1000);
        server.enqueue(
                new MockResponse()
                        .setHeader("Content-Type", "application/json")
                        .setBody(new okio.Buffer().write(new byte[2048]))
                        .throttleBody(1, 100, TimeUnit.MILLISECONDS));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(ReadonlyConfig.fromMap(options)), context());
        long began = System.nanoTime();
        IOException error = Assertions.assertThrows(IOException.class, () -> readAll(reader));
        long tookMs = (System.nanoTime() - began) / 1000000L;
        Assertions.assertTrue(
                error.getMessage().contains("request_timeout_ms deadline"), error.getMessage());
        Assertions.assertTrue(tookMs < 4000, "budget 1000 ms, took " + tookMs + " ms");
    }

    // 16. a close from another thread cuts an in-flight body read and surfaces it as a
    // cancellation instead of waiting for the socket or the deadline.
    @Test
    void closeCutsAnInFlightBodyRead() throws Exception {
        Map<String, Object> options = mockOptions("blocks", "2024-01-02");
        options.put("retry_attempts", 0);
        options.put("request_timeout_ms", 1500);
        server.enqueue(
                new MockResponse()
                        .setHeader("Content-Type", "application/json")
                        .setBody(new okio.Buffer().write(new byte[2048]))
                        .setBodyDelay(2000, TimeUnit.MILLISECONDS));
        SendGridSourceReader reader =
                new SendGridSourceReader(
                        new SendGridConfig(ReadonlyConfig.fromMap(options)), context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        Thread closer =
                new Thread(
                        () -> {
                            try {
                                server.takeRequest();
                                Thread.sleep(300);
                                reader.close();
                            } catch (Exception ignored) {
                            }
                        },
                        "sendgrid-test-closer");
        closer.start();
        long began = System.nanoTime();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        long waitedMs = (System.nanoTime() - began) / 1000000L;
        closer.join();
        Assertions.assertTrue(error.getMessage().contains("cancelled"), error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains("deadline"),
                "a closed reader cancels the read, it is not a deadline failure");
        Assertions.assertTrue(waitedMs < 6000, "close cuts the read, waited " + waitedMs + " ms");
    }

    // 17. unexpected provider error-field values fold into the fixed bounded marker instead of
    // reaching job diagnostics verbatim; a well-formed identifier still passes through.
    @Test
    void unexpectedErrorFieldValuesFoldIntoTheBoundedMarker() throws Exception {
        Map<String, Object> options = mockOptions("blocks", "2024-01-02");
        options.put("retry_attempts", 0);

        String oversized = "a.field-name-that-is-longer-than-thirty-two-characters";
        server.enqueue(
                new MockResponse()
                        .setResponseCode(403)
                        .setBody(
                                "{\"errors\":[{\"message\":\"m\",\"field\":\""
                                        + oversized
                                        + "\"}]}"));
        IOException error =
                Assertions.assertThrows(IOException.class, () -> readAll(newReader(options)));
        Assertions.assertTrue(error.getMessage().contains("unexpected-field"), error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains(oversized),
                "the raw oversized field value never reaches job diagnostics");

        server.enqueue(
                new MockResponse()
                        .setResponseCode(403)
                        .setBody(
                                "{\"errors\":[{\"message\":\"m\",\"field\":\"auth line break\"}]}"));
        error = Assertions.assertThrows(IOException.class, () -> readAll(newReader(options)));
        Assertions.assertTrue(error.getMessage().contains("unexpected-field"), error.getMessage());

        server.enqueue(
                new MockResponse()
                        .setResponseCode(403)
                        .setBody("{\"errors\":[{\"message\":\"m\",\"field\":\"good_name\"}]}"));
        error = Assertions.assertThrows(IOException.class, () -> readAll(newReader(options)));
        Assertions.assertTrue(
                error.getMessage().contains("first on field good_name"), error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains("on field unexpected"), error.getMessage());
    }

    private SendGridSourceReader newReader(Map<String, Object> options) {
        return new SendGridSourceReader(
                new SendGridConfig(ReadonlyConfig.fromMap(options)), context());
    }

    private static Map<String, Object> withPageSize(Map<String, Object> map, int value) {
        map.put("page_size", value);
        return map;
    }

    // 18. transport header deadline: a server that keeps the header phase progressing - one
    // byte every 500 ms, each within the socket inactivity gap - must still fail at the elapsed
    // deadline instead of blocking until the last header byte.
    @Test
    void slowDrippingHeadersFailAtTheElapsedDeadline() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> options = options("blocks", "2024-01-02");
            options.put("base_url", dripping.baseUrl());
            options.put("allow_insecure_url", true);
            options.put("request_timeout_ms", 1500);
            SendGridSourceReader reader =
                    new SendGridSourceReader(
                            new SendGridConfig(ReadonlyConfig.fromMap(options)), context());
            long began = System.nanoTime();
            IOException error = Assertions.assertThrows(IOException.class, () -> readAll(reader));
            long tookMs = (System.nanoTime() - began) / 1000000L;
            Assertions.assertTrue(
                    error.getMessage().contains("request_timeout_ms deadline"), error.getMessage());
            Assertions.assertTrue(
                    tookMs < 4000,
                    "headers that keep progressing still fail at the deadline, took "
                            + tookMs
                            + " ms");
        }
    }

    // 19. reader close ends an in-flight header read: the same progressing header stream,
    // closed while the transport is registered and waiting for headers - synchronized by a
    // barrier on the accepted connection, not a sleep - surfaces as a cancellation instead of a
    // deadline failure, and the header worker thread completes as well.
    @Test
    void closeCutsAnInFlightHeaderRead() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> options = options("blocks", "2024-01-02");
            options.put("base_url", dripping.baseUrl());
            options.put("allow_insecure_url", true);
            options.put("request_timeout_ms", 1500);
            SendGridSourceReader reader =
                    new SendGridSourceReader(
                            new SendGridConfig(ReadonlyConfig.fromMap(options)), context());
            reader.open();
            Thread closer =
                    new Thread(
                            () -> {
                                try {
                                    // The barrier: the transport has admitted the request and
                                    // connected, so this close exercises the registration window
                                    // deterministically instead of racing a fixed sleep.
                                    dripping.awaitAccepted();
                                    reader.close();
                                } catch (Exception ignored) {
                                }
                            },
                            "sendgrid-header-close");
            closer.start();
            long began = System.nanoTime();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () ->
                                    reader.internalPollNext(
                                            collector(new ArrayList<SeaTunnelRow>())));
            long waitedMs = (System.nanoTime() - began) / 1000000L;
            closer.join();
            Assertions.assertTrue(error.getMessage().contains("cancelled"), error.getMessage());
            Assertions.assertFalse(
                    error.getMessage().contains("deadline"),
                    "a closed reader cancels the header read, it is not a deadline failure");
            Assertions.assertTrue(
                    waitedMs < 4000, "close cuts the header wait, waited " + waitedMs);
            assertHeaderWorkersIdle();
        }
    }

    // 21. close before admission: a transport closed before the next request starts must reject
    // the request without ever connecting. The admission fence closes the startup race where an
    // admitted caller would otherwise wait out its whole budget after the close - close runs to
    // completion before the call, so the ordering is deterministic.
    @Test
    void closedTransportRejectsNewWorkWithoutConnecting() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> options = options("blocks", "2024-01-02");
            options.put("base_url", dripping.baseUrl());
            options.put("allow_insecure_url", true);
            options.put("request_timeout_ms", 1500);
            SendGridHttpTransport transport =
                    new SendGridHttpTransport(new SendGridConfig(ReadonlyConfig.fromMap(options)));
            transport.close();
            long began = System.nanoTime();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> transport.get("/v3/suppression/blocks"));
            long tookMs = (System.nanoTime() - began) / 1000000L;
            Assertions.assertTrue(error.getMessage().contains("cancelled"), error.getMessage());
            Assertions.assertTrue(
                    tookMs < 500,
                    "a request rejected at admission returns immediately, took " + tookMs + " ms");
            Assertions.assertEquals(
                    0,
                    dripping.connectionCount(),
                    "the rejected request must not touch the socket");
        }
    }

    // 22. bounded worker lifetime: repeated create/read/close cycles - one complete exchange per
    // transport, mirroring reader lifetimes across jobs - must not accumulate header workers;
    // after the last task the pool has to retire its idle threads back to zero.
    @Test
    void repeatedCyclesLeaveNoHeaderWorkersBehind() throws Exception {
        try (DrippingHeaderServer immediate = new DrippingHeaderServer(1)) {
            Map<String, Object> options = options("blocks", "2024-01-02");
            options.put("base_url", immediate.baseUrl());
            options.put("allow_insecure_url", true);
            options.put("request_timeout_ms", 5000);
            for (int cycle = 0; cycle < 3; cycle++) {
                SendGridHttpTransport transport =
                        new SendGridHttpTransport(
                                new SendGridConfig(ReadonlyConfig.fromMap(options)));
                SendGridHttpTransport.Response response = transport.get("/v3/suppression/blocks");
                Assertions.assertEquals(200, response.status);
                transport.close();
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!SendGridHttpTransport.headerWorkersRetired()) {
                Assertions.assertTrue(
                        System.nanoTime() < deadline,
                        "header workers stayed alive past the keep-alive: "
                                + SendGridHttpTransport.activeHeaderReaders()
                                + " active");
                TimeUnit.MILLISECONDS.sleep(100);
            }
        }
    }

    /** Returns once the header worker has left its task; bounded, so a stuck worker fails fast. */
    private static void assertHeaderWorkersIdle() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (SendGridHttpTransport.activeHeaderReaders() > 0) {
            if (System.nanoTime() >= deadline) {
                Assertions.fail("the header worker did not finish after the close");
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }

    // 20. a plaintext or structured base_url is rejected at validation, before any request: the
    // api_key must never be sent to an unvalidated endpoint.
    @Test
    void insecureBaseUrlIsRejectedAtValidation() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> options = options("blocks", "2024-01-02");
                    options.put("base_url", "http://api.sendgrid.com");
                    new SendGridConfig(ReadonlyConfig.fromMap(options));
                },
                "a plaintext http endpoint ships the key unencrypted");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> options = options("blocks", "2024-01-02");
                    options.put("base_url", "https://api.sendgrid.com/v3");
                    new SendGridConfig(ReadonlyConfig.fromMap(options));
                },
                "an origin with a path is rejected");
        Assertions.assertDoesNotThrow(
                () -> {
                    Map<String, Object> options = options("blocks", "2024-01-02");
                    options.put("base_url", "http://127.0.0.1:8080");
                    options.put("allow_insecure_url", true);
                    new SendGridConfig(ReadonlyConfig.fromMap(options));
                },
                "the explicit test-only switch permits a mock origin");
    }

    /**
     * A raw TCP server that accepts a connection and drips the response headers one byte every
     * {@code intervalMs} milliseconds: every read has progress (so the socket inactivity gap never
     * fires) while the header block completes only after the full drip. MockWebServer cannot
     * express this, a plain socket can.
     */
    private static final class DrippingHeaderServer implements AutoCloseable {
        private final ServerSocket server;
        private final CountDownLatch accepted = new CountDownLatch(1);
        private final AtomicInteger connections = new AtomicInteger();
        private volatile boolean open = true;

        DrippingHeaderServer(long intervalMs) throws IOException {
            server = new ServerSocket(0, 1);
            Thread feed =
                    new Thread(
                            () -> {
                                // Serve connections one at a time until closed: the close cases
                                // keep a single connection, the repeated-cycle test revisits the
                                // same origin.
                                while (open) {
                                    try (Socket socket = server.accept()) {
                                        connections.incrementAndGet();
                                        accepted.countDown();
                                        // Read the request first, like any origin does: leaving
                                        // it unread makes the server's close send a TCP RST,
                                        // and a client that pooled the connection would hand
                                        // the poisoned socket to the next cycle - observed as a
                                        // "Connection reset" on slower JDK builds.
                                        socket.setSoTimeout(5000);
                                        drainRequest(socket.getInputStream());
                                        byte[] headers =
                                                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                                        .getBytes(StandardCharsets.US_ASCII);
                                        for (byte headerByte : headers) {
                                            if (!open) {
                                                return;
                                            }
                                            socket.getOutputStream().write(headerByte);
                                            socket.getOutputStream().flush();
                                            Thread.sleep(intervalMs);
                                        }
                                    } catch (Exception ignored) {
                                        // A client that disconnects mid-drip (a close or an
                                        // early exit) must not kill the listener: the next cycle
                                        // opens a fresh connection. The fixture's own close makes
                                        // accept fail while while (open) is already false, which
                                        // ends the loop.
                                    }
                                }
                            },
                            "sendgrid-dripping-header-server");
            feed.setDaemon(true);
            feed.start();
        }

        String baseUrl() {
            return "http://localhost:" + server.getLocalPort();
        }

        /** Reads one request line and its headers so the server closes without an RST. */
        private static void drainRequest(InputStream input) throws IOException {
            byte[] terminator = {'\r', '\n', '\r', '\n'};
            int matched = 0;
            int next;
            while (matched < terminator.length && (next = input.read()) != -1) {
                if ((byte) next == terminator[matched]) {
                    matched++;
                } else {
                    matched = (byte) next == terminator[0] ? 1 : 0;
                }
            }
        }

        /** Barrier for the close-during-read cases: true once the client has connected. */
        void awaitAccepted() throws InterruptedException {
            Assertions.assertTrue(
                    accepted.await(5, TimeUnit.SECONDS),
                    "the transport never connected to the mock server");
        }

        int connectionCount() {
            return connections.get();
        }

        @Override
        public void close() throws IOException {
            open = false;
            server.close();
        }
    }

    static class RecordingContext extends SingleSplitReaderContext {
        boolean noMoreElement;

        RecordingContext() {
            super(null);
        }

        @Override
        public void signalNoMoreElement() {
            noMoreElement = true;
        }
    }
}
