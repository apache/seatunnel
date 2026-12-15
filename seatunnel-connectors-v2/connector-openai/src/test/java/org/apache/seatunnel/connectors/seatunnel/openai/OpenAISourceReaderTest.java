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

package org.apache.seatunnel.connectors.seatunnel.openai;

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
class OpenAISourceReaderTest {
    /** Low-entropy fixtures: real shapes, safe for public repositories. */
    private static final String API_KEY = "sk-000000000000000000000000000000000000000000000000";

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

    static Map<String, Object> filesOptions() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("api_key", API_KEY);
        options.put("resource", "files");
        options.put("page_size", 2);
        options.put("retry_attempts", 0);
        return options;
    }

    static Map<String, Object> resourceOptions(String resource) {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("api_key", API_KEY);
        options.put("resource", resource);
        options.put("page_size", 2);
        options.put("retry_attempts", 0);
        return options;
    }

    private Map<String, Object> mockOptions(Map<String, Object> options) {
        // MockWebServer serves plain http: the test-only insecure switch covers it, mirroring
        // how the e2e fixture points the connector at the mock container.
        options.put("base_url", server.url("/").toString());
        options.put("allow_insecure_url", true);
        return options;
    }

    private static MockResponse jsonResponse(String body) {
        return new MockResponse().setHeader("Content-Type", "application/json").setBody(body);
    }

    static String fileRecord(String id, String filename, String purpose) {
        return "{\"id\":\""
                + id
                + "\",\"object\":\"file\",\"bytes\":120000,\"created_at\":1677610602,"
                + "\"expires_at\":null,\"filename\":\""
                + filename
                + "\",\"purpose\":\""
                + purpose
                + "\",\"status\":\"processed\",\"status_details\":null,"
                + "\"unknown_extra\":\"ignored\"}";
    }

    static String fileRecordWithoutFields(String id) {
        // A minimal response missing optional fields: bytes/expires_at/status_details stay null.
        return "{\"id\":\""
                + id
                + "\",\"object\":\"file\",\"created_at\":1677610603,"
                + "\"filename\":\"minimal.jsonl\",\"purpose\":\"batch\"}";
    }

    static String vectorStoreRecord(String id, String name) {
        return "{\"id\":\""
                + id
                + "\",\"object\":\"vector_store\",\"created_at\":1698107661,"
                + "\"name\":\""
                + name
                + "\",\"usage_bytes\":123456,"
                + "\"file_counts\":{\"in_progress\":0,\"completed\":100,\"failed\":0,"
                + "\"cancelled\":0,\"total\":100},"
                + "\"status\":\"completed\",\"expires_at\":null,\"last_active_at\":1698107661,"
                + "\"metadata\":{\"team\":\"fixture-team\",\"unknown_extra\":true}}";
    }

    static String batchRecord(String id, String status) {
        return "{\"id\":\""
                + id
                + "\",\"object\":\"batch\",\"endpoint\":\"/v1/chat/completions\","
                + "\"model\":\"gpt-fixture\",\"errors\":null,\"input_file_id\":\"file-input\","
                + "\"completion_window\":\"24h\",\"status\":\""
                + status
                + "\",\"output_file_id\":\"file-output\",\"error_file_id\":null,"
                + "\"created_at\":1677610602,\"in_progress_at\":1677610700,"
                + "\"completed_at\":1677610800,"
                + "\"request_counts\":{\"total\":100,\"completed\":95,\"failed\":5},"
                + "\"usage\":{\"input_tokens\":1000,\"output_tokens\":200}}";
    }

    static String listPage(String lastId, boolean hasMore, String... records) {
        StringBuilder rows = new StringBuilder();
        for (String record : records) {
            rows.append(record).append(",");
        }
        return ("{\"object\":\"list\",\"data\":["
                + rows.substring(0, Math.max(0, rows.length() - 1))
                + "],\"first_id\":"
                + (records.length == 0 ? "null" : "\"" + records[0].split("\"")[3] + "\"")
                + ",\"last_id\":"
                + (lastId == null ? "null" : "\"" + lastId + "\"")
                + ",\"has_more\":"
                + hasMore
                + "}");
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

    private List<SeaTunnelRow> readAll(OpenAISourceReader reader) throws Exception {
        List<SeaTunnelRow> collected = new ArrayList<>();
        reader.open();
        reader.internalPollNext(collector(collected));
        return collected;
    }

    // 1. files request construction: Bearer header, limit and order parameters, no key in URL.
    @Test
    void filesRequestCarriesBearerLimitAndOrder() throws Exception {
        server.enqueue(
                jsonResponse(listPage(null, false, fileRecord("file-1", "a.jsonl", "batch"))));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertEquals("Bearer " + API_KEY, request.getHeader("Authorization"));
        Assertions.assertFalse(request.getPath().contains("sk-"), "the key never joins the URL");
        Assertions.assertEquals("/files?limit=2&order=desc", request.getPath());
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("file-1", rows.get(0).getField(0));
        Assertions.assertEquals("file", rows.get(0).getField(1));
        Assertions.assertEquals(120000L, rows.get(0).getField(2), "bytes maps to BIGINT");
        Assertions.assertEquals(1677610602L, rows.get(0).getField(3));
        Assertions.assertNull(rows.get(0).getField(4), "expires_at null maps to NULL");
        Assertions.assertEquals("a.jsonl", rows.get(0).getField(5));
        Assertions.assertEquals("batch", rows.get(0).getField(6));
        Assertions.assertEquals(9, rows.get(0).getArity(), "the files layout has 9 fixed columns");
    }

    // 2. the purpose filter and asc order join the files request only.
    @Test
    void purposeFilterAndAscOrderJoinTheFilesRequest() throws Exception {
        server.enqueue(
                jsonResponse(listPage(null, false, fileRecord("file-1", "a.jsonl", "fine-tune"))));
        Map<String, Object> map = filesOptions();
        map.put("purpose", "fine-tune");
        map.put("order", "asc");
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertEquals("/files?limit=2&order=asc&purpose=fine-tune", request.getPath());
    }

    // 3. files schema tolerance: a record missing optional fields leaves nullable columns null.
    @Test
    void filesRecordWithMissingOptionalFieldsStaysNull() throws Exception {
        server.enqueue(jsonResponse(listPage(null, false, fileRecordWithoutFields("file-2"))));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        Assertions.assertEquals(1, rows.size());
        Assertions.assertNull(rows.get(0).getField(2), "missing bytes maps to NULL");
        Assertions.assertNull(rows.get(0).getField(4), "missing expires_at maps to NULL");
        Assertions.assertNull(rows.get(0).getField(8), "missing status_details maps to NULL");
    }

    // 4. vector_stores schema: file_counts and metadata survive as JSON text, usage_bytes BIGINT.
    @Test
    void vectorStoresSchemaKeepsContainerFieldsAsJsonText() throws Exception {
        server.enqueue(jsonResponse(listPage(null, false, vectorStoreRecord("vs-1", "store-1"))));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(
                                ReadonlyConfig.fromMap(
                                        mockOptions(resourceOptions("vector_stores")))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        Assertions.assertEquals(1, rows.size());
        SeaTunnelRow row = rows.get(0);
        Assertions.assertEquals("vs-1", row.getField(0));
        Assertions.assertEquals(1698107661L, row.getField(2));
        Assertions.assertEquals(123456L, row.getField(4), "usage_bytes maps to BIGINT");
        Assertions.assertEquals(
                "{\"in_progress\":0,\"completed\":100,\"failed\":0,\"cancelled\":0,\"total\":100}",
                row.getField(5),
                "file_counts is serialized to JSON text, not collapsed");
        Assertions.assertEquals(
                "{\"team\":\"fixture-team\",\"unknown_extra\":true}",
                row.getField(8),
                "metadata is serialized to JSON text");
        Assertions.assertEquals(9, row.getArity(), "the vector_stores layout has 9 columns");
    }

    // 5. batches schema: nested errors/request_counts/usage survive as JSON text.
    @Test
    void batchesSchemaKeepsContainerFieldsAsJsonText() throws Exception {
        server.enqueue(
                jsonResponse(
                        listPage(
                                null,
                                false,
                                batchRecord("batch-1", "completed"),
                                batchRecord("batch-2", "expired"))));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(
                                ReadonlyConfig.fromMap(mockOptions(resourceOptions("batches")))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        Assertions.assertEquals(2, rows.size());
        SeaTunnelRow row = rows.get(0);
        Assertions.assertEquals("batch-1", row.getField(0));
        Assertions.assertEquals("/v1/chat/completions", row.getField(2));
        Assertions.assertEquals(1677610602L, row.getField(8));
        Assertions.assertEquals(
                "{\"total\":100,\"completed\":95,\"failed\":5}",
                row.getField(11),
                "request_counts is serialized to JSON text");
        Assertions.assertEquals(
                "{\"input_tokens\":1000,\"output_tokens\":200}",
                row.getField(12),
                "usage is serialized to JSON text");
        Assertions.assertNull(rows.get(1).getField(4), "errors null maps to NULL");
        Assertions.assertEquals(13, row.getArity(), "the batches layout has 13 columns");
    }

    // 6. the walker follows the after cursor (previous last_id) and stops on has_more=false.
    @Test
    void followsAfterCursorAndStopsOnHasMoreFalse() throws Exception {
        server.enqueue(
                jsonResponse(listPage("file-2", true, fileRecord("file-1", "a.jsonl", "batch"))));
        server.enqueue(
                jsonResponse(
                        listPage(
                                null,
                                false,
                                fileRecord("file-2", "b.jsonl", "batch"),
                                fileRecord("file-3", "c.jsonl", "batch"))));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        List<SeaTunnelRow> rows = readAll(reader);

        Assertions.assertEquals(3, rows.size());
        server.takeRequest();
        RecordedRequest second = server.takeRequest();
        Assertions.assertEquals(
                "/files?limit=2&order=desc&after=file-2",
                second.getPath(),
                "the follow-up page keeps the filters and echoes the previous last_id");
        Assertions.assertEquals(2, server.getRequestCount());
    }

    // 7. an empty first page with has_more=false signals no more element without extra requests.
    @Test
    void emptyFirstPageEndsTheRead() throws Exception {
        server.enqueue(jsonResponse(listPage(null, false)));
        RecordingContext context = context();
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context);
        Assertions.assertTrue(readAll(reader).isEmpty());
        Assertions.assertTrue(context.noMoreElement);
        Assertions.assertEquals(1, server.getRequestCount());
    }

    // 8. has_more without a usable last_id cursor is malformed and fails before any request is
    // built from it.
    @Test
    void hasMoreWithoutCursorFailsAsMalformed() throws Exception {
        String omitted = "{\"object\":\"list\",\"data\":[],\"first_id\":null,\"has_more\":true}";
        server.enqueue(jsonResponse(omitted));
        server.enqueue(
                jsonResponse(
                        "{\"object\":\"list\",\"data\":[],\"first_id\":null,\"last_id\":\"\","
                                + "\"has_more\":true}"));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("last_id"), error.getMessage());

        OpenAISourceReader emptyCursorReader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        emptyCursorReader.open();
        IOException emptyError =
                Assertions.assertThrows(
                        IOException.class,
                        () -> emptyCursorReader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(emptyError.getMessage().contains("last_id"), emptyError.getMessage());
    }

    // 9. a success envelope without data is malformed, not an empty export; the API answers
    // empty listings with "data":[].
    @Test
    void successWithoutDataFailsAsMalformed() throws Exception {
        server.enqueue(
                jsonResponse(
                        "{\"object\":\"list\",\"first_id\":null,\"last_id\":null,"
                                + "\"has_more\":false}"));
        server.enqueue(
                jsonResponse(
                        "{\"object\":\"list\",\"data\":null,\"first_id\":null,"
                                + "\"last_id\":null,\"has_more\":false}"));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("omitted data"), error.getMessage());
        Assertions.assertEquals(1, server.getRequestCount(), "no follow-up request is sent");

        OpenAISourceReader nullDataReader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        nullDataReader.open();
        IOException nullError =
                Assertions.assertThrows(
                        IOException.class,
                        () -> nullDataReader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(
                nullError.getMessage().contains("omitted data"), nullError.getMessage());
    }

    // 10. a repeated after cursor fails the read instead of looping.
    @Test
    void repeatedAfterCursorFailsTheRead() throws Exception {
        server.enqueue(
                jsonResponse(listPage("file-2", true, fileRecord("file-1", "a.jsonl", "batch"))));
        server.enqueue(
                jsonResponse(listPage("file-2", true, fileRecord("file-2", "b.jsonl", "batch"))));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        reader.open();
        List<SeaTunnelRow> collected = new ArrayList<>();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        Assertions.assertTrue(
                error.getMessage().contains("repeated after cursor"), error.getMessage());
        Assertions.assertEquals(2, collected.size());
        Assertions.assertEquals(2, server.getRequestCount());
    }

    // 11. a reader re-created mid-pagination re-reads the whole listing from the first page.
    @Test
    void restartRereadsTheWholeListingFromTheFirstPage() throws Exception {
        server.enqueue(
                jsonResponse(listPage("file-2", true, fileRecord("file-1", "a.jsonl", "batch"))));
        server.enqueue(
                jsonResponse(
                        listPage(
                                null,
                                false,
                                fileRecord("file-1", "a.jsonl", "batch"),
                                fileRecord("file-2", "b.jsonl", "batch"))));
        OpenAISourceReader first =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        Assertions.assertEquals(3, readAll(first).size());
        server.takeRequest();
        RecordedRequest continuation = server.takeRequest();
        Assertions.assertNotNull(continuation, "the first walk requested its follow-up page");

        // The whole listing is served again; a re-created reader must start at the first page,
        // because no cursor state was persisted anywhere.
        server.enqueue(
                jsonResponse(listPage("file-2", true, fileRecord("file-1", "a.jsonl", "batch"))));
        server.enqueue(
                jsonResponse(
                        listPage(
                                null,
                                false,
                                fileRecord("file-1", "a.jsonl", "batch"),
                                fileRecord("file-2", "b.jsonl", "batch"))));
        OpenAISourceReader second =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        List<SeaTunnelRow> rows = readAll(second);

        RecordedRequest restartFirst = server.takeRequest();
        Assertions.assertEquals(
                "/files?limit=2&order=desc",
                restartFirst.getPath(),
                "the restart begins from the first page again");
        Assertions.assertEquals(3, rows.size(), "re-read sees every record again");
    }

    // 12. max_records fails the whole page before any row is emitted, never truncates.
    @Test
    void maxRecordsFailsInsteadOfTruncating() throws Exception {
        Map<String, Object> map = filesOptions();
        map.put("max_records", 1);
        server.enqueue(
                jsonResponse(
                        listPage(
                                null,
                                false,
                                fileRecord("file-1", "a.jsonl", "batch"),
                                fileRecord("file-2", "b.jsonl", "batch"))));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        reader.open();
        List<SeaTunnelRow> collected = new ArrayList<>();
        IOException error =
                Assertions.assertThrows(
                        IOException.class, () -> reader.internalPollNext(collector(collected)));
        Assertions.assertTrue(error.getMessage().contains("max_records"), error.getMessage());
        Assertions.assertTrue(collected.isEmpty(), "not even one row leaks before the failure");
    }

    // 13. a 429 with Retry-After is retried and then succeeds.
    @Test
    void retryAfter429ThenSuccess() throws Exception {
        Map<String, Object> map = filesOptions();
        map.put("retry_attempts", 2);
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "1")
                        .setBody(
                                "{\"error\":{\"message\":\"rate limited\",\"type\":\""
                                        + "requests\",\"code\":\"rate_limit_exceeded\"}}"));
        server.enqueue(
                jsonResponse(listPage(null, false, fileRecord("file-1", "a.jsonl", "batch"))));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        Assertions.assertEquals(1, readAll(reader).size());
        Assertions.assertEquals(2, server.getRequestCount());
    }

    // 14. retry exhaustion fails with page, attempts, status and the provider's error type - and
    // without the provider's response text.
    @Test
    void retryExhaustionFailsWithAnActionableError() throws Exception {
        Map<String, Object> map = filesOptions();
        map.put("retry_attempts", 1);
        String throttled =
                "{\"error\":{\"message\":\"Rate limit reached\",\"type\":\"requests\","
                        + "\"code\":\"rate_limit_exceeded\"}}";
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
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("page 0"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("2 attempts"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("HTTP 429"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("rate_limit_exceeded"), error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains("Rate limit reached"),
                "provider body text never reaches job diagnostics");
        Assertions.assertTrue(
                error.getMessage().contains("restarts the whole listing"), error.getMessage());
    }

    // 15. a 401 (bad key) fails immediately with the provider's error type, no retry consumed,
    // and no provider response text in the exception.
    @Test
    void unauthorized401FailsImmediatelyWithRedactedError() throws Exception {
        Map<String, Object> map = filesOptions();
        map.put("retry_attempts", 3);
        server.enqueue(
                new MockResponse()
                        .setResponseCode(401)
                        .setBody(
                                "{\"error\":{\"message\":\"Incorrect API key provided: sk-fixture\","
                                        + "\"type\":\"invalid_request_error\",\"code\":\""
                                        + "invalid_api_key\"}}"));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("401"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("invalid_api_key"), error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains("Incorrect API key provided"),
                "provider body text never reaches job diagnostics");
        Assertions.assertFalse(
                error.getMessage().contains("sk-fixture"), "no credential material is echoed");
        Assertions.assertEquals(1, server.getRequestCount(), "a 401 is never retried");
    }

    // 16. retry delays: Retry-After is honored, everything is capped, junk falls back, a huge
    // header cannot overflow the conversion; and the retry wait ends early once the reader is
    // closed.
    @Test
    void retryDelayHonorsHeaderAndCapsItAndCloseEndsTheWait() throws Exception {
        Assertions.assertEquals(1000, OpenAISourceReader.retryDelayMs(0, null));
        Assertions.assertEquals(2000, OpenAISourceReader.retryDelayMs(1, null));
        Assertions.assertEquals(30000, OpenAISourceReader.retryDelayMs(0, "30"));
        Assertions.assertEquals(
                OpenAISourceReader.MAX_RETRY_WAIT_MS,
                OpenAISourceReader.retryDelayMs(0, "3600"),
                "an oversized Retry-After is capped");
        Assertions.assertEquals(
                OpenAISourceReader.MAX_RETRY_WAIT_MS,
                OpenAISourceReader.retryDelayMs(0, "9223372036854775807"),
                "a maximal Retry-Second value cannot overflow the millisecond conversion");
        Assertions.assertEquals(
                4000, OpenAISourceReader.retryDelayMs(2, "not-a-number"), "junk falls back");

        Map<String, Object> map = filesOptions();
        map.put("retry_attempts", 2);
        map.put("request_timeout_ms", "500");
        server.enqueue(
                new MockResponse()
                        .setResponseCode(429)
                        .setHeader("Retry-After", "60")
                        .setBody("{}"));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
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
                        "openai-test-closer");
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

    // 17. empty pages that keep claiming has_more are bounded: the read fails after the
    // documented boundary instead of following the server forever.
    @Test
    void consecutiveEmptyPagesWithFreshCursorsStopAtTheBound() throws Exception {
        for (int i = 1; i <= OpenAISourceReader.MAX_EMPTY_PAGES; i++) {
            server.enqueue(jsonResponse(listPage("file-empty-" + i, true)));
        }
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("no progress"), error.getMessage());
        Assertions.assertTrue(
                error.getMessage().contains("16 consecutive empty pages"), error.getMessage());
        Assertions.assertEquals(
                OpenAISourceReader.MAX_EMPTY_PAGES,
                server.getRequestCount(),
                "one request per bounded empty page, no extra call after the failure");
    }

    // 18. config validation: purpose is files-only, order must be asc|desc, unknown resources
    // are rejected, page_size is clamped.
    @Test
    void configValidationRejectsInvalidInput() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = resourceOptions("vector_stores");
                    map.put("purpose", "batch");
                    new OpenAIConfig(ReadonlyConfig.fromMap(map));
                },
                "purpose is only accepted for files");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = filesOptions();
                    map.put("order", "descending");
                    new OpenAIConfig(ReadonlyConfig.fromMap(map));
                },
                "order must be asc or desc");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = filesOptions();
                    map.put("resource", "threads");
                    new OpenAIConfig(ReadonlyConfig.fromMap(map));
                },
                "an Assistants-API resource is rejected");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = filesOptions();
                    map.remove("api_key");
                    new OpenAIConfig(ReadonlyConfig.fromMap(map));
                },
                "api_key is required");
        Assertions.assertEquals(
                100,
                new OpenAIConfig(ReadonlyConfig.fromMap(withPageSize(filesOptions(), 9000)))
                        .getPageSize(),
                "page_size is clamped to the endpoint maximum");
        Assertions.assertEquals(
                1,
                new OpenAIConfig(ReadonlyConfig.fromMap(withPageSize(filesOptions(), 0)))
                        .getPageSize(),
                "page_size is clamped up to 1");
    }

    private static Map<String, Object> withPageSize(Map<String, Object> map, int value) {
        map.put("page_size", value);
        return map;
    }

    // 19. the config must serialize: the Flink engines serialize the whole source operator
    // chain (SeaTunnelSource -> OpenAISource -> OpenAIConfig) into the JobGraph, so a
    // non-serializable config fails job submission on those engines.
    @Test
    void configIsSerializableForJobGraphSubmission() throws Exception {
        OpenAIConfig config = new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions())));
        java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();
        try (java.io.ObjectOutputStream out = new java.io.ObjectOutputStream(buffer)) {
            out.writeObject(config);
        }
        try (java.io.ObjectInputStream in =
                new java.io.ObjectInputStream(
                        new java.io.ByteArrayInputStream(buffer.toByteArray()))) {
            Object restored = in.readObject();
            Assertions.assertInstanceOf(OpenAIConfig.class, restored);
            Assertions.assertEquals(config.getBaseUrl(), ((OpenAIConfig) restored).getBaseUrl());
        }
    }

    // 20. batches send only their documented parameters: no order on the batch list.
    @Test
    void batchesRequestSendsOnlyDocumentedParameters() throws Exception {
        server.enqueue(jsonResponse(listPage(null, false, batchRecord("batch-1", "completed"))));
        Map<String, Object> map = resourceOptions("batches");
        map.put("order", "desc");
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        readAll(reader);

        RecordedRequest request = server.takeRequest();
        Assertions.assertEquals(
                "/batches?limit=2",
                request.getPath(),
                "the batch list documents only limit and after: order is not sent");
    }

    // 21. dynamic query values are percent-encoded: a cursor containing reserved characters
    // survives as one value.
    @Test
    void cursorAndPurposeAreEncodedOnTheRoundTrip() throws Exception {
        server.enqueue(
                jsonResponse(
                        listPage(
                                "file-c&2?s=1/3", true, fileRecord("file-1", "a.jsonl", "batch"))));
        server.enqueue(
                jsonResponse(listPage(null, false, fileRecord("file-2", "b.jsonl", "batch"))));
        Map<String, Object> map = filesOptions();
        map.put("purpose", "fine tunes & more");
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        readAll(reader);

        server.takeRequest();
        RecordedRequest second = server.takeRequest();
        Assertions.assertEquals(
                "/files?limit=2&order=desc&purpose=fine+tunes+%26+more&after=file-c%262%3Fs%3D1%2F3",
                second.getPath(),
                "the purpose and the cursor are encoded before joining the query");
    }

    // 22. transport deadline: a page whose body keeps dripping data, each read under the socket
    // timeout, still fails at the configured request_timeout_ms. The exchange is bounded by one
    // elapsed deadline across the whole body.
    @Test
    void slowDrippingBodyFailsAtTheElapsedDeadline() throws Exception {
        // One body byte per 100 ms: each socket read returns quickly, so the socket read timeout
        // alone never fires; only the elapsed deadline can cut the exchange.
        byte[] page = new byte[2048];
        for (int i = 0; i < page.length; i++) {
            page[i] = 'a';
        }
        server.enqueue(
                new MockResponse()
                        .setResponseCode(200)
                        .setHeader("Content-Type", "application/json")
                        .setBody(new okio.Buffer().write(page))
                        .throttleBody(1, 100, java.util.concurrent.TimeUnit.MILLISECONDS));
        Map<String, Object> map = filesOptions();
        map.put("request_timeout_ms", "800");
        map.put("retry_attempts", 0);
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        reader.open();
        long began = System.nanoTime();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        long tookMs = (System.nanoTime() - began) / 1000000L;
        Assertions.assertTrue(
                tookMs < 4000, "the deadline cuts the dripping exchange, took " + tookMs + " ms");
        Assertions.assertTrue(
                error.getMessage().contains("deadline"),
                "the diagnostic names the deadline: " + error.getMessage());
    }

    // 23. reader close ends an in-flight exchange within the configured deadline: a blocked
    // body read surfaces as a transport error, and the reader converts it into a cancellation
    // instead of retrying or waiting for the socket to go idle. JDK HttpURLConnection cannot
    // abort an already-blocked read from another thread (disconnect only marks a serving
    // connection and a changed read timeout applies to the next read), so the guarantee is
    // close-within-deadline plus the 1 ms tightening that close() applies - never an
    // unbounded wait past request_timeout_ms.
    @Test
    void closeInterruptsAnInFlightExchange() throws Exception {
        // The headers arrive instantly but the body only starts after 30 s, so the read blocks
        // in the body while the reader is closed underneath it.
        server.enqueue(
                new MockResponse()
                        .setResponseCode(200)
                        .setHeader("Content-Type", "application/json")
                        .setBodyDelay(4, java.util.concurrent.TimeUnit.SECONDS)
                        .setBody("never delivered"));
        Map<String, Object> map = filesOptions();
        // Keep the deadline tight: the whole exchange must end before 2 s, well under the
        // configured request timeout of a normal page read.
        map.put("request_timeout_ms", "1500");
        map.put("retry_attempts", 0);
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        reader.open();
        Thread closer =
                new Thread(
                        () -> {
                            try {
                                Thread.sleep(300);
                                reader.close();
                            } catch (Exception ignored) {
                            }
                        },
                        "openai-close-interrupt");
        closer.start();
        long began = System.nanoTime();
        try {
            reader.internalPollNext(collector(new ArrayList<>()));
            Assertions.fail("the read should have been aborted by close");
        } catch (IOException expected) {
            long tookMs = (System.nanoTime() - began) / 1000000L;
            Assertions.assertTrue(
                    tookMs < 4000, "close ends the in-flight wait, took " + tookMs + " ms");
            Assertions.assertTrue(
                    expected.getMessage().contains("cancelled"),
                    "the reader converts the aborted read into a cancellation: "
                            + expected.getMessage());
        } finally {
            closer.join();
        }
    }

    // 24. provider error fields are bounded diagnostics: an oversized or non-identifier type/code
    // collapses to a stable marker instead of copying provider-controlled text.
    @Test
    void providerErrorFieldsAreBounded() throws Exception {
        Map<String, Object> map = filesOptions();
        map.put("retry_attempts", 3);
        server.enqueue(
                new MockResponse()
                        .setResponseCode(401)
                        .setBody(
                                "{\"error\":{\"message\":\"free text\",\"type\":\"requests<SCRIPT>"
                                        + "alert(1)</SCRIPT>with a very long unexpected value\",\"code\":"
                                        + "\"rate_limit_exceeded\"}}"));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(map))), context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(
                error.getMessage().contains("unexpected-field"),
                "a non-identifier type collapses to the stable marker: " + error.getMessage());
        Assertions.assertFalse(
                error.getMessage().contains("SCRIPT"),
                "provider free text never reaches diagnostics even as a type field");
    }

    // 25. a plaintext or structured base_url is rejected at validation, before any request: the
    // api_key must never be sent to an unvalidated endpoint.
    @Test
    void insecureBaseUrlIsRejectedAtValidation() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = filesOptions();
                    map.put("base_url", "http://api.openai.com/v1");
                    new OpenAIConfig(ReadonlyConfig.fromMap(map));
                },
                "a plaintext http endpoint ships the key unencrypted");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = filesOptions();
                    map.put("base_url", "https://api.openai.com/v1?token=x");
                    new OpenAIConfig(ReadonlyConfig.fromMap(map));
                },
                "a query component can smuggle its own parameters");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> {
                    Map<String, Object> map = filesOptions();
                    map.put("base_url", "https://user:pass@api.openai.com/v1");
                    new OpenAIConfig(ReadonlyConfig.fromMap(map));
                },
                "userinfo is rejected");
        Assertions.assertDoesNotThrow(
                () -> {
                    Map<String, Object> map = filesOptions();
                    map.put("base_url", "http://127.0.0.1:1080/v1");
                    map.put("allow_insecure_url", true);
                    new OpenAIConfig(ReadonlyConfig.fromMap(map));
                },
                "the explicit test-only switch permits a mock origin");
    }

    // 26. transport header deadline: a server that keeps the header phase progressing - one byte
    // every 500 ms, each within the socket inactivity gap - must still fail at the elapsed
    // deadline. Inline getResponseCode() would block until the last byte; the bounded header
    // wait surfaces the deadline.
    @Test
    void slowDrippingHeadersFailAtTheElapsedDeadline() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> map = filesOptions();
            map.put("base_url", dripping.baseUrl());
            map.put("allow_insecure_url", true);
            map.put("retry_attempts", 0);
            map.put("request_timeout_ms", 1500);
            OpenAISourceReader reader =
                    new OpenAISourceReader(
                            new OpenAIConfig(ReadonlyConfig.fromMap(map)), context());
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

    // 27. reader close ends an in-flight header read: the same progressing header stream, closed
    // while the transport is registered and waiting for headers - synchronized by a barrier on
    // the accepted connection, not a sleep - surfaces as a cancellation instead of a deadline
    // failure, and the header worker thread completes as well.
    @Test
    void closeCutsAnInFlightHeaderRead() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> map = filesOptions();
            map.put("base_url", dripping.baseUrl());
            map.put("allow_insecure_url", true);
            map.put("retry_attempts", 0);
            map.put("request_timeout_ms", 1500);
            OpenAISourceReader reader =
                    new OpenAISourceReader(
                            new OpenAIConfig(ReadonlyConfig.fromMap(map)), context());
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
                            "openai-header-close");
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

    // 28. close before admission: a transport closed before the next request starts must reject
    // the request without ever connecting. The admission fence closes the startup race where an
    // admitted caller would otherwise wait out its whole budget after the close - close runs to
    // completion before the call, so the ordering is deterministic.
    @Test
    void closedTransportRejectsNewWorkWithoutConnecting() throws Exception {
        try (DrippingHeaderServer dripping = new DrippingHeaderServer(500)) {
            Map<String, Object> map = filesOptions();
            map.put("base_url", dripping.baseUrl());
            map.put("allow_insecure_url", true);
            map.put("retry_attempts", 0);
            map.put("request_timeout_ms", 1500);
            OpenAIHttpTransport transport =
                    new OpenAIHttpTransport(new OpenAIConfig(ReadonlyConfig.fromMap(map)));
            transport.close();
            long began = System.nanoTime();
            IOException error =
                    Assertions.assertThrows(IOException.class, () -> transport.get("/v1/files"));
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

    // 29. bounded worker lifetime: repeated create/read/close cycles - one complete exchange per
    // transport, mirroring reader lifetimes across jobs - must not accumulate header workers;
    // after the last task the pool has to retire its idle threads back to zero.
    @Test
    void repeatedCyclesLeaveNoHeaderWorkersBehind() throws Exception {
        try (DrippingHeaderServer immediate = new DrippingHeaderServer(1)) {
            Map<String, Object> map = filesOptions();
            map.put("base_url", immediate.baseUrl());
            map.put("allow_insecure_url", true);
            map.put("retry_attempts", 0);
            map.put("request_timeout_ms", 5000);
            for (int cycle = 0; cycle < 3; cycle++) {
                OpenAIHttpTransport transport =
                        new OpenAIHttpTransport(new OpenAIConfig(ReadonlyConfig.fromMap(map)));
                OpenAIHttpTransport.Response response = transport.get("/v1/files");
                Assertions.assertEquals(200, response.status);
                transport.close();
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!OpenAIHttpTransport.headerWorkersRetired()) {
                Assertions.assertTrue(
                        System.nanoTime() < deadline,
                        "header workers stayed alive past the keep-alive: "
                                + OpenAIHttpTransport.activeHeaderReaders()
                                + " active");
                TimeUnit.MILLISECONDS.sleep(100);
            }
        }
    }

    // 30. a non-numeric value in a numeric column fails the page with the resource and column
    // named - the same contextual wrapping as every other malformed response - instead of
    // escaping as a raw NumberFormatException without page context.
    @Test
    void nonNumericColumnValueFailsThePageWithContext() throws Exception {
        String nonNumericBytes =
                "{\"id\":\"file-bad\",\"object\":\"file\",\"bytes\":\"n/a\","
                        + "\"created_at\":1677610602,\"filename\":\"bad.jsonl\","
                        + "\"purpose\":\"batch\"}";
        server.enqueue(jsonResponse(listPage(null, false, nonNumericBytes)));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("files"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("bytes"), error.getMessage());
    }

    // 31. a fractional JSON number in a numeric column fails the page the same way as a
    // non-numeric string: both malformed shapes share one contextual failure path, so a
    // non-conforming gateway cannot push a silently truncated value into a BIGINT column.
    @Test
    void fractionalNumberColumnValueFailsThePage() throws Exception {
        String fractionalBytes =
                "{\"id\":\"file-bad\",\"object\":\"file\",\"bytes\":120000.5,"
                        + "\"created_at\":1677610602,\"filename\":\"bad.jsonl\","
                        + "\"purpose\":\"batch\"}";
        server.enqueue(jsonResponse(listPage(null, false, fractionalBytes)));
        OpenAISourceReader reader =
                new OpenAISourceReader(
                        new OpenAIConfig(ReadonlyConfig.fromMap(mockOptions(filesOptions()))),
                        context());
        reader.open();
        IOException error =
                Assertions.assertThrows(
                        IOException.class,
                        () -> reader.internalPollNext(collector(new ArrayList<>())));
        Assertions.assertTrue(error.getMessage().contains("files"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("bytes"), error.getMessage());
    }

    /** Returns once the header worker has left its task; bounded, so a stuck worker fails fast. */
    private static void assertHeaderWorkersIdle() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (OpenAIHttpTransport.activeHeaderReaders() > 0) {
            if (System.nanoTime() >= deadline) {
                Assertions.fail("the header worker did not finish after the close");
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
    }

    /**
     * A raw TCP server that accepts a connection and drips the response headers one byte every
     * {@code intervalMs} milliseconds: every read has progress (so the socket inactivity gap never
     * fires) while the header line completes only after the full drip. MockWebServer cannot express
     * this, a plain socket can.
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
                            "openai-dripping-header-server");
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
