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

package org.apache.seatunnel.connectors.seatunnel.twilio;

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
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Reader-level tests against a MockWebServer, covering the design-note contract matrix. */
class TwilioSourceReaderTest {
    private static final String SID = "AC00000000000000000000000000000000";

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
        options.put("account_sid", SID);
        options.put("auth_token", "auth-token-fixture");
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

    static String messagePage(String nextUri, String... sids) {
        StringBuilder rows = new StringBuilder();
        for (String sid : sids) {
            rows.append("{\"sid\":\"")
                    .append(sid)
                    .append("\",\"account_sid\":\"")
                    .append(SID)
                    .append(
                            "\",\"messaging_service_sid\":\"MGf\",\"date_created\":\"Mon, 01 Jan 2024 00:00:00 +0000\",")
                    .append(
                            "\"date_sent\":\"Mon, 01 Jan 2024 00:00:01 +0000\",\"date_updated\":\"Mon, 01 Jan 2024 00:00:02 +0000\",")
                    .append(
                            "\"from\":\"+15550001\",\"to\":\"+15550002\",\"body\":\"hello\",\"num_segments\":\"1\",\"num_media\":\"0\",")
                    .append(
                            "\"direction\":\"outbound-api\",\"status\":\"sent\",\"error_code\":null,\"error_message\":null,")
                    .append(
                            "\"price\":\"-0.00750\",\"price_unit\":\"USD\",\"api_version\":\"2010-04-01\",")
                    .append(
                            "\"subresource_uris\":{\"media\":\"/2010-04-01/Accounts/"
                                    + SID
                                    + "/Messages/"
                                    + sid
                                    + "/Media.json\",\"feedback\":\"/2010-04-01/Accounts/"
                                    + SID
                                    + "/Messages/"
                                    + sid
                                    + "/Feedback.json\"},\"uri\":\"/2010-04-01/Accounts/")
                    .append(SID)
                    .append("/Messages/")
                    .append(sid)
                    .append(".json\"},");
        }
        String record = "\"messages\":[" + rows.substring(0, Math.max(0, rows.length() - 1)) + "]";
        String nextField =
                ",\"next_page_uri\":"
                        + (nextUri == null ? "null" : "\"" + nextUri.replace("\"", "\\\"") + "\"");
        return ("{\"end\":1,\"first_page_uri\":\"/x\",\"page\":0,\"page_size\":2,\"previous_page_uri\":null,\"start\":0,\"uri\":\"/x\","
                + record
                + nextField
                + "}");
    }

    private static String callPage(String... callBodies) {
        StringBuilder calls = new StringBuilder();
        for (String body : callBodies) {
            calls.append(body).append(",");
        }
        return ("{\"end\":1,\"first_page_uri\":\"/x\",\"page\":0,\"page_size\":2,\"previous_page_uri\":null,\"start\":0,\"uri\":\"/x\",\"calls\":["
                + calls.substring(0, Math.max(0, calls.length() - 1))
                + "],\"next_page_uri\":null}");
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

    private List<SeaTunnelRow> readAll(TwilioSourceReader reader) throws Exception {
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        reader.internalPollNext(collector(collected));
        return collected;
    }

    // 1. request construction: Basic auth, DateSent window mapping, PageSize.
    @Test
    void messagesRequestCarriesBasicAuthAndDateSentWindow() throws Exception {
        server.enqueue(jsonResponse(messagePage(null, "SM1")));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions("messages", "2024-02-01T03:04:05Z"))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertEquals(
                "Basic "
                        + Base64.getEncoder()
                                .encodeToString(
                                        (SID + ":auth-token-fixture")
                                                .getBytes(StandardCharsets.UTF_8)),
                request.getHeader("Authorization"));
        Assertions.assertEquals(
                "/2010-04-01/Accounts/"
                        + SID
                        + "/Messages.json?DateSent%3E=2024-01-01T00:00:00Z&DateSent%3C=2024-02-01T03:04:05Z&PageSize=2",
                request.getPath());
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("SM1", rows.get(0).getField(0));
        Assertions.assertEquals("hello", rows.get(0).getField(8));
        Assertions.assertEquals(1, rows.get(0).getField(9), "num_segments parses to INT");
        // The API answers subresource_uris as a JSON map; the row keeps it as JSON text.
        Assertions.assertEquals(
                "{\"media\":\"/2010-04-01/Accounts/"
                        + SID
                        + "/Messages/SM1/Media.json\",\"feedback\":\"/2010-04-01/Accounts/"
                        + SID
                        + "/Messages/SM1/Feedback.json\"}",
                rows.get(0).getField(18),
                "an object-valued field is serialized to JSON text, not collapsed");
    }

    // 2. calls map to StartTime and emit the fixed calls schema.
    @Test
    void callsRequestMapsStartTimeAndFixedSchema() throws Exception {
        String call =
                "{\"sid\":\"CA1\",\"account_sid\":\""
                        + SID
                        + "\",\"parent_call_sid\":null,\"phone_number_sid\":\"PNf\","
                        + "\"date_created\":\"Mon, 01 Jan 2024 00:00:00 +0000\",\"date_updated\":\"Mon, 01 Jan 2024 00:00:01 +0000\","
                        + "\"start_time\":\"Mon, 01 Jan 2024 00:00:02 +0000\",\"end_time\":\"Mon, 01 Jan 2024 00:00:15 +0000\","
                        + "\"duration\":\"\",\"from\":\"+15550001\",\"to\":\"+15550002\",\"from_formatted\":\"(555) 000-1\","
                        + "\"to_formatted\":\"(555) 000-2\",\"direction\":\"inbound\",\"status\":\"busy\",\"answered_by\":null,"
                        + "\"forwarded_from\":\"\",\"caller_name\":null,\"trunk_sid\":null,\"stir_verstat\":\"\","
                        + "\"queue_time\":\"1000\",\"price\":\"-0.03\",\"price_unit\":\"USD\",\"api_version\":\"2010-04-01\","
                        + "\"subresource_uris\":{\"recordings\":\"/recordings\"},\"uri\":\"/x\"}";
        server.enqueue(jsonResponse(callPage(call)));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(
                                ReadonlyConfig.fromMap(mockOptions("calls", "2024-01-31"))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertEquals(
                "/2010-04-01/Accounts/"
                        + SID
                        + "/Calls.json?StartTime%3E=2024-01-01T00:00:00Z&StartTime%3C=2024-01-31T00:00:00Z&PageSize=2",
                request.getPath());
        Assertions.assertEquals(1, rows.size());
        SeaTunnelRow row = rows.get(0);
        // Fixed layout: queue_time parses to INT, duration stays null when empty, price stays
        // STRING.
        Assertions.assertEquals("CA1", row.getField(0));
        Assertions.assertNull(row.getField(8), "empty duration maps to NULL, not an exception");
        Assertions.assertEquals(1000, row.getField(20));
        Assertions.assertEquals("-0.03", row.getField(21));
        // The API answers subresource_uris as a JSON map; the row keeps it as JSON text.
        Assertions.assertEquals(
                "{\"recordings\":\"/recordings\"}",
                row.getField(24),
                "an object-valued field is serialized to JSON text, not collapsed");
        Assertions.assertEquals(26, row.getArity(), "the calls layout has 26 fixed columns");
    }

    // 3. ordinary pagination follows next_page_uri and stops on null.
    @Test
    void followsNextPageUriAndStopsOnNull() throws Exception {
        String second = "/2010-04-01/Accounts/" + SID + "/Messages.json?Page=1&PageToken=PAM2";
        server.enqueue(jsonResponse(messagePage(second, "SM1", "SM2")));
        server.enqueue(jsonResponse(messagePage(null, "SM3")));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(
                                ReadonlyConfig.fromMap(mockOptions("messages", "2024-01-02"))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        Assertions.assertEquals(3, rows.size());
        server.takeRequest();
        RecordedRequest secondRequest = server.takeRequest();
        Assertions.assertEquals(second, secondRequest.getPath());
        Assertions.assertEquals(0, server.getRequestCount() - 2);
    }

    // 4. an empty first page signals no more element without extra requests.
    @Test
    void emptyFirstPageEndsTheRead() throws Exception {
        server.enqueue(jsonResponse(messagePage(null)));
        RecordingContext context = context();
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(
                                ReadonlyConfig.fromMap(mockOptions("messages", "2024-01-02"))),
                        context);
        Assertions.assertTrue(readAll(reader).isEmpty());
        Assertions.assertTrue(context.noMoreElement);
        Assertions.assertEquals(1, server.getRequestCount());
    }

    // 5. boundary-timestamp rows are emitted as delivered by the server, unparsed and unfiltered.
    @Test
    void boundaryTimestampRowsAreEmittedAsIs() throws Exception {
        server.enqueue(jsonResponse(messagePage(null, "SMboundary")));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(
                                ReadonlyConfig.fromMap(mockOptions("messages", "2024-01-02"))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);
        Assertions.assertEquals(
                "Mon, 01 Jan 2024 00:00:00 +0000",
                rows.get(0).getField(3),
                "RFC 2822 text is kept");
        Assertions.assertEquals(
                "Mon, 01 Jan 2024 00:00:01 +0000",
                rows.get(0).getField(4),
                "no silent timezone shift");
    }

    // 6. a reader re-created mid-pagination re-reads the whole window from the first page.
    @Test
    void restartRereadsTheWholeWindowFromTheFirstPage() throws Exception {
        String second = "/2010-04-01/Accounts/" + SID + "/Messages.json?Page=1&PageToken=PAM2";
        TwilioConfig config =
                new TwilioConfig(ReadonlyConfig.fromMap(mockOptions("messages", "2024-01-02")));

        // First attempt completes after one page.
        server.enqueue(jsonResponse(messagePage(null, "SM1")));
        TwilioSourceReader first = new TwilioSourceReader(config, context());
        List<SeaTunnelRow> firstAttempt = new ArrayList<>(readAll(first));

        // A restart re-reads the same window from page 0 with a longer listing.
        server.enqueue(jsonResponse(messagePage(second, "SM1", "SM2")));
        server.enqueue(jsonResponse(messagePage(null, "SM3")));
        TwilioSourceReader restarted = new TwilioSourceReader(config, context());
        List<SeaTunnelRow> secondAttempt = readAll(restarted);

        Assertions.assertEquals(1, firstAttempt.size());
        Assertions.assertEquals(
                3,
                secondAttempt.size(),
                "the restart re-reads from page 0, never resumes at the cursor");
        Assertions.assertEquals("SM1", secondAttempt.get(0).getField(0));
    }

    // 7. a repeated next_page_uri fails the read instead of looping.
    @Test
    void repeatedNextPageUriFailsTheRead() throws Exception {
        String repeated = "/2010-04-01/Accounts/" + SID + "/Messages.json?Page=1&PageToken=PAM2";
        server.enqueue(jsonResponse(messagePage(repeated, "SM1")));
        server.enqueue(jsonResponse(messagePage(repeated, "SM2")));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(
                                ReadonlyConfig.fromMap(mockOptions("messages", "2024-01-02"))),
                        context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        Assertions.assertTrue(error.getMessage().contains("repeated next_page_uri"));
        Assertions.assertEquals(2, collected.size());
        Assertions.assertEquals(2, server.getRequestCount());
    }

    // 8. malformed cursors are rejected during parsing, before any request is sent for them.
    @Test
    void malformedCursorsAreRejectedBeforeAnyRequest() throws Exception {
        String[] cursors =
                new String[] {
                    "https://api.twilio.com/2010-04-01/Accounts/" + SID + "/Messages.json?Page=1",
                    "//evil.example/" + SID + "/Messages.json",
                    "/2010-04-01/Accounts/AC0000000000000000000000000000ff00/Messages.json?Page=1",
                    "/2010-04-01/Accounts/" + SID + "/Calls.json?Page=1",
                    "/2010-04-01/Accounts/" + SID + "/Messages.json?Page=1#frag"
                };
        for (String cursor : cursors) {
            server.enqueue(jsonResponse(messagePage(cursor, "SM1")));
            int before = server.getRequestCount();
            TwilioSourceReader reader =
                    new TwilioSourceReader(
                            new TwilioConfig(
                                    ReadonlyConfig.fromMap(mockOptions("messages", "2024-01-02"))),
                            context());
            List<SeaTunnelRow> collected = new ArrayList<>();
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(collected)),
                            "cursor must be rejected: " + cursor);
            Assertions.assertTrue(error.getMessage().contains("next_page_uri"), error.getMessage());
            Assertions.assertEquals(
                    before + 1, server.getRequestCount(), "no request is sent for: " + cursor);
            server.takeRequest();
        }
    }

    // 9. a 429 with Retry-After is retried and then succeeds.
    @Test
    void retryAfter429ThenSuccess() throws Exception {
        Map<String, Object> options = mockOptions("messages", "2024-01-02");
        options.put("retry_attempts", 2);
        server.enqueue(
                new MockResponse().setResponseCode(429).setHeader("Retry-After", "1").setBody(""));
        server.enqueue(jsonResponse(messagePage(null, "SM1")));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(ReadonlyConfig.fromMap(options)), context());
        Assertions.assertEquals(1, readAll(reader).size());
        Assertions.assertEquals(2, server.getRequestCount());
    }

    // 10. retry exhaustion fails with the page index, the attempt count and the last status.
    @Test
    void retryExhaustionFailsWithAnActionableError() throws Exception {
        Map<String, Object> options = mockOptions("messages", "2024-01-02");
        options.put("retry_attempts", 1);
        // Twilio throttles with a 429 plus a JSON error document, so the pages above and the
        // assertion below exercise the realistic body shape a throttled reader has to parse.
        String throttled =
                "{\"code\":20429,\"message\":\"Too many requests\",\"more_info\":\"\",\"status\":429}";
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
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(ReadonlyConfig.fromMap(options)), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("page 0"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("2 attempts"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("429"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("restarts the whole window"), error.getMessage());
    }

    // 11. a non-transient 4xx fails immediately without consuming a retry.
    @Test
    void nonTransient4xxFailsImmediately() throws Exception {
        Map<String, Object> options = mockOptions("messages", "2024-01-02");
        options.put("retry_attempts", 3);
        server.enqueue(new MockResponse().setResponseCode(404));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(ReadonlyConfig.fromMap(options)), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("404"), error.getMessage());
        Assertions.assertEquals(1, server.getRequestCount(), "404 is never retried");
    }

    // 12. retry delays: Retry-After is honored, everything is capped, junk falls back.
    @Test
    void retryDelayHonorsHeaderAndCapsIt() {
        Assertions.assertEquals(1000, TwilioSourceReader.retryDelayMs(0, null));
        Assertions.assertEquals(2000, TwilioSourceReader.retryDelayMs(1, null));
        Assertions.assertEquals(30000, TwilioSourceReader.retryDelayMs(0, "30"));
        Assertions.assertEquals(
                TwilioSourceReader.MAX_RETRY_WAIT_MS,
                TwilioSourceReader.retryDelayMs(0, "3600"),
                "an oversized Retry-After is capped");
        Assertions.assertEquals(
                TwilioSourceReader.MAX_RETRY_WAIT_MS,
                TwilioSourceReader.retryDelayMs(0, "9223372036854775807"),
                "a maximal Retry-Second value cannot overflow the millisecond conversion");
        Assertions.assertEquals(
                4000, TwilioSourceReader.retryDelayMs(2, "not-a-number"), "junk falls back");
    }

    // 13. the retry wait ends early when the reader is closed.
    @Test
    void closeEndsTheRetryWaitEarly() throws Exception {
        Map<String, Object> options = mockOptions("messages", "2024-01-02");
        options.put("retry_attempts", 2);
        options.put("request_timeout_ms", "500");
        server.enqueue(
                new MockResponse().setResponseCode(429).setHeader("Retry-After", "60").setBody(""));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(ReadonlyConfig.fromMap(options)), context());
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
                        "twilio-test-closer");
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

    // 15. empty pages that keep yielding fresh next_page_uri values are bounded: the read fails
    // after the documented boundary instead of following the server forever.
    @Test
    void consecutiveEmptyPagesWithFreshCursorsStopAtTheBound() throws Exception {
        Map<String, Object> map = mockOptions("messages", "2024-01-02");
        map.put("retry_attempts", 0);
        for (int i = 1; i <= TwilioSourceReader.MAX_EMPTY_PAGES; i++) {
            server.enqueue(
                    jsonResponse(
                            messagePage(
                                    "/2010-04-01/Accounts/" + SID + "/Messages.json?Page=" + i)));
        }
        TwilioSourceReader reader =
                new TwilioSourceReader(new TwilioConfig(ReadonlyConfig.fromMap(map)), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("no progress"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("16 consecutive empty pages"), error.getMessage());
        Assertions.assertEquals(
                TwilioSourceReader.MAX_EMPTY_PAGES,
                server.getRequestCount(),
                "one request per bounded empty page, no extra call after the failure");
    }

    // 8.5 a success envelope without the list field is malformed, not an empty export; the API
    // answers empty listings with an empty array under the resource name.
    @Test
    void successWithoutTheListFieldFailsAsMalformed() throws Exception {
        String omitted =
                "{\"end\":1,\"first_page_uri\":\"/x\",\"page\":0,\"page_size\":2,"
                        + "\"previous_page_uri\":null,\"start\":0,\"uri\":\"/x\",\"next_page_uri\":null}";
        server.enqueue(jsonResponse(omitted));
        server.enqueue(jsonResponse(omitted.replace("\"end\":1", "\"end\":1,\"messages\":null")));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(
                                ReadonlyConfig.fromMap(mockOptions("messages", "2024-01-02"))),
                        context());
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        Assertions.assertTrue(
                error.getMessage().contains("omitted its list field"), error.getMessage());
        Assertions.assertEquals(1, server.getRequestCount(), "no follow-up request is sent");

        TwilioSourceReader nullListReader =
                new TwilioSourceReader(
                        new TwilioConfig(
                                ReadonlyConfig.fromMap(mockOptions("messages", "2024-01-02"))),
                        context());
        nullListReader.open();
        IOException nullError =
                Assertions.assertThrows(
                        IOException.class,
                        () -> nullListReader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(
                nullError.getMessage().contains("omitted its list field"), nullError.getMessage());
    }

    // 14. bad options fail at validation, before any network activity.
    @Test
    void configValidationRejectsAmbiguousInput() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TwilioConfig(
                                ReadonlyConfig.fromMap(options("messages", "2024-01-02T00:00:00"))),
                "a time without an offset is ambiguous and rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> options = options("messages", null);
                    options.put("account_sid", "not-a-sid");
                    new TwilioConfig(ReadonlyConfig.fromMap(options));
                },
                "the account SID shape is validated");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> options = options("faxes", null);
                    new TwilioConfig(ReadonlyConfig.fromMap(options));
                },
                "an unknown resource is rejected");
    }

    // 16. a body that keeps making progress under the socket inactivity gap still fails at
    // the shared elapsed deadline; the failure names the deadline, not a provider body.
    @Test
    void slowBodyFailsAtTheElapsedDeadline() throws Exception {
        Map<String, Object> options = mockOptions("messages", "2024-01-02");
        options.put("retry_attempts", 0);
        options.put("request_timeout_ms", 1000);
        server.enqueue(
                new MockResponse()
                        .setHeader("Content-Type", "application/json")
                        .setBody(new okio.Buffer().write(new byte[2048]))
                        .throttleBody(1, 100, TimeUnit.MILLISECONDS));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(ReadonlyConfig.fromMap(options)), context());
        reader.open();
        long began = System.nanoTime();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        long tookMs = (System.nanoTime() - began) / 1000000L;
        Assertions.assertTrue(
                error.getMessage().contains("request_timeout_ms deadline"), error.getMessage());
        Assertions.assertTrue(tookMs < 4000, "budget 1000 ms, took " + tookMs + " ms");
    }

    // 17. a close from another thread cuts an in-flight body read and surfaces it as a
    // cancellation instead of waiting for the socket or the deadline.
    @Test
    void closeCutsAnInFlightBodyRead() throws Exception {
        Map<String, Object> options = mockOptions("messages", "2024-01-02");
        options.put("retry_attempts", 0);
        options.put("request_timeout_ms", 1500);
        server.enqueue(
                new MockResponse()
                        .setHeader("Content-Type", "application/json")
                        .setBody(new okio.Buffer().write(new byte[2048]))
                        .setBodyDelay(2000, TimeUnit.MILLISECONDS));
        TwilioSourceReader reader =
                new TwilioSourceReader(
                        new TwilioConfig(ReadonlyConfig.fromMap(options)), context());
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
                        "twilio-close-interrupt");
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

    // 18. transport header deadline: a server that keeps the header phase progressing - one
    // byte every 500 ms, each within the socket inactivity gap - must still fail at the elapsed
    // deadline instead of blocking until the last header byte.
    @Test
    void slowDrippingHeadersFailAtTheElapsedDeadline() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> options = options("messages", "2024-01-02");
            options.put("base_url", dripping.baseUrl());
            options.put("allow_insecure_url", true);
            options.put("request_timeout_ms", 1500);
            TwilioSourceReader reader =
                    new TwilioSourceReader(
                            new TwilioConfig(ReadonlyConfig.fromMap(options)), context());
            reader.open();
            long began = System.nanoTime();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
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
            Map<String, Object> options = options("messages", "2024-01-02");
            options.put("base_url", dripping.baseUrl());
            options.put("allow_insecure_url", true);
            options.put("request_timeout_ms", 1500);
            TwilioSourceReader reader =
                    new TwilioSourceReader(
                            new TwilioConfig(ReadonlyConfig.fromMap(options)), context());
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
                            "twilio-header-close");
            closer.start();
            long began = System.nanoTime();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            long waitedMs = (System.nanoTime() - began) / 1000000L;
            closer.join();
            Assertions.assertTrue(error.getMessage().contains("cancelled"), error.getMessage());
            Assertions.assertFalse(
                    error.getMessage().contains("deadline"),
                    "a closed reader cancels the header read, it is not a deadline failure");
            Assertions.assertTrue(
                    waitedMs < 4000, "close cuts the header wait, waited " + waitedMs + " ms");
            assertHeaderWorkersIdle();
        }
    }

    // 20. a plaintext or structured base_url is rejected at validation, before any request: the
    // Basic account credentials must never be sent to an unvalidated endpoint.
    @Test
    void insecureBaseUrlIsRejectedAtValidation() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> options = options("messages", "2024-01-02");
                    options.put("base_url", "http://api.twilio.com");
                    new TwilioConfig(ReadonlyConfig.fromMap(options));
                },
                "a plaintext http endpoint ships the credentials unencrypted");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> options = options("messages", "2024-01-02");
                    options.put("base_url", "https://api.twilio.com/2010-04-01");
                    new TwilioConfig(ReadonlyConfig.fromMap(options));
                },
                "an origin with a path is rejected");
        Assertions.assertDoesNotThrow(
                () -> {
                    Map<String, Object> options = options("messages", "2024-01-02");
                    options.put("base_url", "http://127.0.0.1:8080");
                    options.put("allow_insecure_url", true);
                    new TwilioConfig(ReadonlyConfig.fromMap(options));
                },
                "the explicit test-only switch permits a mock origin");
    }

    // 21. close before admission: a transport closed before the next request starts must reject
    // the request without ever connecting. The admission fence closes the startup race where an
    // admitted caller would otherwise wait out its whole budget after the close - close runs to
    // completion before the call, so the ordering is deterministic.
    @Test
    void closedTransportRejectsNewWorkWithoutConnecting() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> options = options("messages", "2024-01-02");
            options.put("base_url", dripping.baseUrl());
            options.put("allow_insecure_url", true);
            options.put("request_timeout_ms", 1500);
            TwilioHttpTransport transport =
                    new TwilioHttpTransport(new TwilioConfig(ReadonlyConfig.fromMap(options)));
            transport.close();
            long began = System.nanoTime();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> transport.get("/2010-04-01/Messages.json"));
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
            Map<String, Object> options = options("messages", "2024-01-02");
            options.put("base_url", immediate.baseUrl());
            options.put("allow_insecure_url", true);
            options.put("request_timeout_ms", 5000);
            for (int cycle = 0; cycle < 3; cycle++) {
                TwilioHttpTransport transport =
                        new TwilioHttpTransport(new TwilioConfig(ReadonlyConfig.fromMap(options)));
                TwilioHttpTransport.Response response = transport.get("/2010-04-01/Messages.json");
                Assertions.assertEquals(200, response.status);
                transport.close();
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!TwilioHttpTransport.headerWorkersRetired()) {
                Assertions.assertTrue(
                        System.nanoTime() < deadline,
                        "header workers stayed alive past the keep-alive: "
                                + TwilioHttpTransport.activeHeaderReaders()
                                + " active");
                TimeUnit.MILLISECONDS.sleep(100);
            }
        }
    }

    /** Returns once the header worker has left its task; bounded, so a stuck worker fails fast. */
    private static void assertHeaderWorkersIdle() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (TwilioHttpTransport.activeHeaderReaders() > 0) {
            if (System.nanoTime() >= deadline) {
                Assertions.fail("the header worker did not finish after the close");
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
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
                            "twilio-dripping-header-server");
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
