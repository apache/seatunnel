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

package org.apache.seatunnel.connectors.seatunnel.slack.source;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.multitable.MultiTableFailureHelper;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.slack.exception.SlackConnectorException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class SlackSourceTest {

    private HttpServer server;
    private ExecutorService executor;
    private final List<AbstractSingleSplitReader<SeaTunnelRow>> readers = new ArrayList<>();

    @AfterEach
    void close() throws Exception {
        for (AbstractSingleSplitReader<SeaTunnelRow> reader : readers) {
            reader.close();
        }
        if (server != null) {
            server.stop(0);
        }
        if (executor != null) {
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void distinguishesConfigurationErrorsFromReaderFailures() throws Exception {
        Map<String, Object> invalid = options();
        invalid.put("page_size", 0);
        SlackConnectorException configError =
                Assertions.assertThrows(SlackConnectorException.class, () -> source(invalid));
        Assertions.assertEquals(
                CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT, configError.getSeaTunnelErrorCode());

        AbstractSingleSplitReader<SeaTunnelRow> reader =
                reader(options(), mock(SourceReader.Context.class));
        reader.close();
        SlackConnectorException readerError =
                Assertions.assertThrows(
                        SlackConnectorException.class,
                        () -> reader.pollNext(collector(new ArrayList<>())));
        Assertions.assertEquals(
                CommonErrorCodeDeprecated.READER_OPERATION_FAILED,
                readerError.getSeaTunnelErrorCode());
    }

    @Test
    void acceptsEngineInjectedFailFastButRejectsUnsupportedFailurePolicy() {
        ReadonlyConfig injected =
                MultiTableFailureHelper.withMultiTableFailurePolicy(
                        ReadonlyConfig.fromMap(options()),
                        ReadonlyConfig.fromMap(Collections.emptyMap()));
        Assertions.assertNotNull(
                new SlackSourceFactory()
                        .createSource(
                                new TableSourceFactoryContext(
                                        injected, getClass().getClassLoader()))
                        .createSource());
        Map<String, Object> config = options();
        config.put("multi_table.failure_policy", "CONTINUE_OTHER_TABLES");
        assertFailure(() -> source(config), "FAIL_FAST");
        config.put("multi_table.failure_policy", "invalid");
        assertFailure(() -> source(config), "Invalid option multi_table.failure_policy");
    }

    @Test
    void factoryCreatesSourceWithFixedSchemasAndBatchOnly() {
        SlackSource conversations = source(options());
        Assertions.assertEquals(SlackSource.class, new SlackSourceFactory().getSourceClass());
        Assertions.assertEquals(
                14,
                conversations
                        .getProducedCatalogTables()
                        .get(0)
                        .getTableSchema()
                        .getColumns()
                        .size());
        Assertions.assertEquals(
                "id",
                conversations
                        .getProducedCatalogTables()
                        .get(0)
                        .getTableSchema()
                        .getColumns()
                        .get(0)
                        .getName());

        Map<String, Object> usersOpts = options();
        usersOpts.put("resource", "users");
        usersOpts.put("include_raw_json", true);
        SlackSource users = source(usersOpts);
        Assertions.assertEquals(
                13, users.getProducedCatalogTables().get(0).getTableSchema().getColumns().size());
        Assertions.assertEquals(
                "email",
                users.getProducedCatalogTables()
                        .get(0)
                        .getTableSchema()
                        .getColumns()
                        .get(5)
                        .getName());

        JobContext job = new JobContext().setJobMode(JobMode.STREAMING);
        assertFailure(() -> conversations.setJobContext(job), "BATCH only");
    }

    @Test
    void rejectsInvalidBoundsOriginsAndSecrets() {
        for (String key : Arrays.asList("schema", "unknown_option", "channel_id")) {
            Map<String, Object> opts = options();
            opts.put(key, "unsupported");
            Assertions.assertThrows(RuntimeException.class, () -> source(opts), key);
        }

        Map<String, Object> secretOpts = options();
        secretOpts.put("token", "secret\r\nvalue");
        SlackConnectorException error =
                Assertions.assertThrows(SlackConnectorException.class, () -> source(secretOpts));
        Assertions.assertFalse(error.toString().contains("secret"));

        secretOpts.put("token", "xoxb-real-token");
        secretOpts.put("mock_mode", true);
        assertFailure(() -> source(secretOpts), "mock_mode");

        Map<String, Object> invalid = new HashMap<>();
        invalid.put("page_size", 1001);
        invalid.put("max_pages", 0);
        invalid.put("max_retries", 6);
        invalid.put("retry_delay_ms", 0);
        invalid.put("request_timeout_ms", 0);
        invalid.put("max_response_bytes", Integer.MAX_VALUE);
        invalid.put("parallelism", 2);
        invalid.put("resource", "history");
        invalid.put("types", "public_channel,invalid_type");
        for (Map.Entry<String, Object> entry : invalid.entrySet()) {
            Map<String, Object> opts = options();
            opts.put(entry.getKey(), entry.getValue());
            Assertions.assertThrows(
                    SlackConnectorException.class, () -> source(opts), entry.getKey());
        }

        for (String url :
                Arrays.asList(
                        "http://slack.com/api",
                        "https://user:pass@slack.com/api",
                        "https://slack.com/api?secret=1",
                        "https://slack.com/api#x",
                        "https://slack.com/other")) {
            Map<String, Object> opts = options();
            opts.put("api_base_url", url);
            assertFailure(() -> source(opts), "api_base_url");
        }
    }

    @Test
    void readsTwoPagesOfConversationsAndHandlesNullableFields() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        start(
                "/api/conversations.list",
                exchange -> {
                    int page = requests.incrementAndGet();
                    Assertions.assertEquals(
                            "Bearer mock-token",
                            exchange.getRequestHeaders().getFirst("Authorization"));
                    String query = exchange.getRequestURI().getRawQuery();
                    Assertions.assertTrue(query.contains("limit=2"));
                    Assertions.assertTrue(query.contains("types=public_channel%2Cprivate_channel"));
                    Assertions.assertTrue(query.contains("exclude_archived=true"));
                    if (page == 1) {
                        Assertions.assertFalse(query.contains("cursor="));
                        replyJson(
                                exchange,
                                200,
                                "{\"ok\":true,\"channels\":["
                                        + "{\"id\":\"C01\",\"name\":\"general\",\"is_channel\":true,\"is_group\":false,"
                                        + "\"is_im\":false,\"is_mpim\":false,\"is_private\":false,\"is_archived\":false,"
                                        + "\"created\":1700000000,\"updated\":1700000100000,\"creator\":\"U01\","
                                        + "\"num_members\":42,\"topic\":{\"value\":\"Team talk\"},\"purpose\":{\"value\":\"General\"}}"
                                        + "],\"response_metadata\":{\"next_cursor\":\"dGVhbTpDMDE=\"}}");
                    } else {
                        Assertions.assertTrue(query.contains("cursor=dGVhbTpDMDE%3D"));
                        replyJson(
                                exchange,
                                200,
                                "{\"ok\":true,\"channels\":["
                                        + "{\"id\":\"D01\",\"is_channel\":false,\"is_im\":true,\"is_private\":true,\"is_archived\":false,\"created\":1700000200}"
                                        + "],\"response_metadata\":{\"next_cursor\":\"\"}}");
                    }
                });

        Map<String, Object> opts = localOptions();
        opts.put("types", "public_channel, private_channel");
        opts.put("exclude_archived", true);
        opts.put("include_raw_json", true);
        SourceReader.Context context = mock(SourceReader.Context.class);
        AbstractSingleSplitReader<SeaTunnelRow> reader = reader(opts, context);
        List<SeaTunnelRow> rows = new ArrayList<>();
        Collector<SeaTunnelRow> collector = collector(rows);
        reader.pollNext(collector);
        reader.pollNext(collector);

        Assertions.assertEquals(2, requests.get());
        Assertions.assertEquals(2, rows.size());
        Assertions.assertEquals("C01", rows.get(0).getField(0));
        Assertions.assertEquals("general", rows.get(0).getField(1));
        Assertions.assertEquals(1700000000L, rows.get(0).getField(8));
        Assertions.assertEquals(42, rows.get(0).getField(11));
        Assertions.assertEquals("Team talk", rows.get(0).getField(12));
        Assertions.assertEquals("General", rows.get(0).getField(13));
        Assertions.assertTrue(rows.get(0).getField(14).toString().contains("\"C01\""));

        Assertions.assertEquals("D01", rows.get(1).getField(0));
        Assertions.assertNull(rows.get(1).getField(1));
        Assertions.assertNull(rows.get(1).getField(11));
        Assertions.assertNull(rows.get(1).getField(12));
        verify(context).signalNoMoreElement();
    }

    @Test
    void readsTwoPagesOfUsersWithOptionalEmail() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        start(
                "/api/users.list",
                exchange -> {
                    int page = requests.incrementAndGet();
                    String query = exchange.getRequestURI().getRawQuery();
                    Assertions.assertTrue(query.contains("limit=2"));
                    if (page == 1) {
                        Assertions.assertFalse(query.contains("cursor="));
                        replyJson(
                                exchange,
                                200,
                                "{\"ok\":true,\"members\":["
                                        + "{\"id\":\"U01\",\"team_id\":\"T01\",\"name\":\"alice\",\"real_name\":\"Alice Smith\","
                                        + "\"is_admin\":true,\"is_owner\":false,\"is_bot\":false,\"deleted\":false,"
                                        + "\"tz\":\"America/Los_Angeles\",\"updated\":1700000300,"
                                        + "\"profile\":{\"display_name\":\"alice\",\"email\":\"alice@example.com\"}}"
                                        + "],\"response_metadata\":{\"next_cursor\":\"user_p2\"}}");
                    } else {
                        Assertions.assertTrue(query.contains("cursor=user_p2"));
                        replyJson(
                                exchange,
                                200,
                                "{\"ok\":true,\"members\":["
                                        + "{\"id\":\"B01\",\"team_id\":\"T01\",\"name\":\"bot\",\"is_bot\":true,\"deleted\":false,\"updated\":1700000400,\"profile\":{}}"
                                        + "]}");
                    }
                });

        Map<String, Object> opts = localOptions();
        opts.put("resource", "users");
        SourceReader.Context context = mock(SourceReader.Context.class);
        AbstractSingleSplitReader<SeaTunnelRow> reader = reader(opts, context);
        List<SeaTunnelRow> rows = new ArrayList<>();
        Collector<SeaTunnelRow> collector = collector(rows);
        reader.pollNext(collector);
        reader.pollNext(collector);

        Assertions.assertEquals(2, requests.get());
        Assertions.assertEquals(2, rows.size());
        Assertions.assertEquals("U01", rows.get(0).getField(0));
        Assertions.assertEquals("alice@example.com", rows.get(0).getField(5));
        Assertions.assertEquals(Boolean.TRUE, rows.get(0).getField(6));
        Assertions.assertEquals("B01", rows.get(1).getField(0));
        Assertions.assertNull(rows.get(1).getField(5));
        Assertions.assertEquals(Boolean.TRUE, rows.get(1).getField(8));
        verify(context).signalNoMoreElement();
    }

    @Test
    void emptyPageWithContinuationCursorContinuesToNextPage() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        start(
                "/api/conversations.list",
                exchange -> {
                    int page = requests.incrementAndGet();
                    if (page == 1) {
                        replyJson(
                                exchange,
                                200,
                                "{\"ok\":true,\"channels\":[],\"response_metadata\":{\"next_cursor\":\"p2\"}}");
                    } else {
                        replyJson(
                                exchange,
                                200,
                                "{\"ok\":true,\"channels\":[{\"id\":\"C99\",\"name\":\"alerts\"}],\"response_metadata\":{\"next_cursor\":\"\"}}");
                    }
                });
        SourceReader.Context context = mock(SourceReader.Context.class);
        AbstractSingleSplitReader<SeaTunnelRow> reader = reader(localOptions(), context);
        List<SeaTunnelRow> rows = new ArrayList<>();
        Collector<SeaTunnelRow> collector = collector(rows);
        reader.pollNext(collector);
        reader.pollNext(collector);
        Assertions.assertEquals(2, requests.get());
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(14, rows.get(0).getArity());
        Assertions.assertEquals("C99", rows.get(0).getField(0));
        verify(context).signalNoMoreElement();
    }

    @Test
    void emptyResultCompletesWithoutExtraRequest() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        start(
                "/api/conversations.list",
                exchange -> {
                    requests.incrementAndGet();
                    replyJson(
                            exchange,
                            200,
                            "{\"ok\":true,\"channels\":[],\"response_metadata\":{\"next_cursor\":\"\"}}");
                });
        SourceReader.Context context = mock(SourceReader.Context.class);
        AbstractSingleSplitReader<SeaTunnelRow> reader = reader(localOptions(), context);
        List<SeaTunnelRow> rows = new ArrayList<>();
        reader.pollNext(collector(rows));
        reader.pollNext(collector(rows));
        Assertions.assertEquals(1, requests.get());
        Assertions.assertTrue(rows.isEmpty());
        verify(context).signalNoMoreElement();
    }

    @Test
    void rejectsRepeatedPaginationCursor() throws Exception {
        start(
                "/api/conversations.list",
                exchange ->
                        replyJson(
                                exchange,
                                200,
                                "{\"ok\":true,\"channels\":[],\"response_metadata\":{\"next_cursor\":\"same-cursor\"}}"));
        AbstractSingleSplitReader<SeaTunnelRow> reader =
                reader(localOptions(), mock(SourceReader.Context.class));
        assertFailure(() -> reader.pollNext(collector(new ArrayList<>())), "repeated pagination");
    }

    @Test
    void failsFastOnSlackOkFalseErrorsWithoutRetry() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        start(
                "/api/conversations.list",
                exchange -> {
                    int n = requests.incrementAndGet();
                    if (n == 1) {
                        replyJson(
                                exchange,
                                200,
                                "{\"ok\":false,\"error\":\"missing_scope\",\"needed\":\"channels:read\",\"provided\":\"incoming-webhook\"}");
                    } else {
                        replyJson(exchange, 200, "{\"ok\":false,\"error\":\"invalid_auth\"}");
                    }
                });
        AbstractSingleSplitReader<SeaTunnelRow> reader =
                reader(localOptions(), mock(SourceReader.Context.class));
        assertFailure(() -> reader.pollNext(collector(new ArrayList<>())), "channels:read");
        Assertions.assertEquals(1, requests.get());
    }

    @Test
    void retriesOn429WithRetryAfterAndFailsWhenExhausted() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        start(
                "/api/conversations.list",
                exchange -> {
                    if (attempts.incrementAndGet() == 1) {
                        exchange.getResponseHeaders().add("Retry-After", "1");
                        replyJson(exchange, 429, "{\"ok\":false,\"error\":\"ratelimited\"}");
                    } else {
                        replyJson(exchange, 200, "{\"ok\":true,\"channels\":[]}");
                    }
                });
        AbstractSingleSplitReader<SeaTunnelRow> reader =
                reader(localOptions(), mock(SourceReader.Context.class));
        List<SeaTunnelRow> rows = new ArrayList<>();
        reader.pollNext(collector(rows));
        reader.pollNext(collector(rows));
        Assertions.assertEquals(2, attempts.get());

        // Exhaustion case
        AtomicInteger always429 = new AtomicInteger();
        server.removeContext("/api/conversations.list");
        server.createContext(
                "/api/conversations.list",
                exchange -> {
                    always429.incrementAndGet();
                    replyJson(exchange, 503, "{}");
                });
        Map<String, Object> opts = localOptions();
        opts.put("max_retries", 1);
        opts.put("retry_delay_ms", 1);
        AbstractSingleSplitReader<SeaTunnelRow> failingReader =
                reader(opts, mock(SourceReader.Context.class));
        assertFailure(
                () -> failingReader.pollNext(collector(new ArrayList<>())),
                "retry budget exhausted");
        Assertions.assertEquals(2, always429.get());
    }

    @Test
    void rejectsOversizedResponseAndSupportsCancellationOnClose() throws Exception {
        start(
                "/api/conversations.list",
                exchange -> {
                    byte[] payload = new byte[2048];
                    Arrays.fill(payload, (byte) ' ');
                    exchange.sendResponseHeaders(200, payload.length);
                    exchange.getResponseBody().write(payload);
                    exchange.close();
                });
        Map<String, Object> opts = localOptions();
        opts.put("max_response_bytes", 1024);
        AbstractSingleSplitReader<SeaTunnelRow> reader =
                reader(opts, mock(SourceReader.Context.class));
        assertFailure(() -> reader.pollNext(collector(new ArrayList<>())), "max_response_bytes");

        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        server.removeContext("/api/conversations.list");
        server.createContext(
                "/api/conversations.list",
                exchange -> {
                    started.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                    exchange.close();
                });
        AbstractSingleSplitReader<SeaTunnelRow> slowReader =
                reader(localOptions(), mock(SourceReader.Context.class));
        ExecutorService runner = Executors.newSingleThreadExecutor();
        Future<?> future =
                runner.submit(
                        () -> {
                            try {
                                slowReader.pollNext(collector(new ArrayList<>()));
                            } catch (Exception ignored) {
                            }
                        });
        Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
        slowReader.close();
        release.countDown();
        future.get(5, TimeUnit.SECONDS);
        runner.shutdownNow();
    }

    private void start(String path, HttpHandler handler) throws IOException {
        executor = Executors.newCachedThreadPool();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(executor);
        server.createContext(path, handler);
        server.start();
    }

    private static void replyJson(HttpExchange exchange, int status, String json)
            throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    private Map<String, Object> options() {
        Map<String, Object> opts = new HashMap<>();
        opts.put("token", "mock-token");
        opts.put("page_size", 2);
        return opts;
    }

    private Map<String, Object> localOptions() {
        Map<String, Object> opts = options();
        opts.put("mock_mode", true);
        opts.put("api_base_url", "http://127.0.0.1:" + server.getAddress().getPort() + "/api");
        return opts;
    }

    private SlackSource source(Map<String, Object> opts) {
        return new SlackSource(ReadonlyConfig.fromMap(opts));
    }

    private AbstractSingleSplitReader<SeaTunnelRow> reader(
            Map<String, Object> opts, SourceReader.Context context) throws Exception {
        AbstractSingleSplitReader<SeaTunnelRow> reader =
                (AbstractSingleSplitReader<SeaTunnelRow>)
                        source(opts).createReader(context);
        reader.open();
        reader.addSplits(Collections.singletonList(new SingleSplit(new byte[0])));
        reader.handleNoMoreSplits();
        readers.add(reader);
        return reader;
    }

    private static Collector<SeaTunnelRow> collector(List<SeaTunnelRow> rows) {
        return new Collector<SeaTunnelRow>() {
            @Override
            public void collect(SeaTunnelRow record) {
                rows.add(record);
            }

            @Override
            public Object getCheckpointLock() {
                return new Object();
            }
        };
    }

    private static void assertFailure(ThrowingRunnable action, String expectedSubstring) {
        SlackConnectorException ex =
                Assertions.assertThrows(SlackConnectorException.class, action::run);
        Assertions.assertTrue(
                ex.getMessage().contains(expectedSubstring),
                "Expected '" + expectedSubstring + "' in: " + ex.getMessage());
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }
}
