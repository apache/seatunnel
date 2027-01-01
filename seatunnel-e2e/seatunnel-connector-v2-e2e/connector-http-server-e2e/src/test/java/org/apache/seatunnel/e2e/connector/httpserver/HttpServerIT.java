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

package org.apache.seatunnel.e2e.connector.httpserver;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerRecoveryProbe;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises the packaged HTTP source in real streaming Zeta jobs.
 *
 * <p>A separate Java client drives the source worker and verifies acknowledgements and exact
 * committed test-file records.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class HttpServerIT extends TestSuiteBase {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String TOKEN = "http-ingress-test-token:+/=";
    private static final String KEY_PASSWORD = "http-test-key-password";
    private static final String MEDIA_JSON = "application/json";
    private static final String PRECISE =
            "{\"money\":123456789012345678.12345678900,"
                    + "\"text\":\"\u6d41\u6c34\",\"nested\":[null,true],\"big\":9223372036854775808}";
    private static final AtomicInteger PORTS = new AtomicInteger(18081);

    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;

    @BeforeAll
    void startsOwnedZetaWithClientAndTrustFixtures() throws Exception {
        identity("trusted", "localhost");
        identity("other", "localhost");
        engine = new Engine(directory);
        engine.startUp();
    }

    @AfterAll
    void stopsTheOwnedZeta() throws Exception {
        try {
            if (engine != null) {
                engine.tearDown();
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    @Test
    void acknowledgesOnlyAfterARealCheckpointAndPersistsExactJsonRows() throws Exception {
        Settings settings = new Settings("checkpoint");
        settings.interval = 12000;
        settings.ackTimeout = 1300;
        try (Job job = start(settings)) {
            long before = completed(job);
            String record = PRECISE;
            Call call = new Call("precise-json", record);
            assertEquals(
                    504,
                    send(settings, call).status,
                    "no checkpoint acknowledgement can be issued at admission");
            assertEquals(
                    before,
                    completed(job),
                    "initial client wait ends before a covering checkpoint");
            waitCheckpoint(job, before);
            assertAccepted(send(settings, call), "precise-json", "checkpoint");
            assertRows(settings, expected("precise-json", 0, "POST", MEDIA_JSON, record, null));
        }
    }

    @Test
    void acceptsActualPutChunkingGzipAndExpectContinue() throws Exception {
        Settings settings = new Settings("put-gzip");
        try (Job ignored = start(settings)) {
            Call call = new Call("put-id", "");
            call.method = "PUT";
            call.encoding = "gzip";
            call.mime = "application/json; charset=UTF-8";
            call.body =
                    gzip(("[" + PRECISE + ",{\"value\":null}]").getBytes(StandardCharsets.UTF_8));
            call.chunked = true;
            call.expect = true;
            assertAccepted(send(settings, call), "put-id", "checkpoint");
            assertRows(
                    settings,
                    expected("put-id", 0, "PUT", MEDIA_JSON, PRECISE, null),
                    expected("put-id", 1, "PUT", MEDIA_JSON, "{\"value\":null}", null));
        }
    }

    @Test
    void decodesNdjsonTextAndBinaryWithExactIndicesAndNulls() throws Exception {
        Settings ndjson = new Settings("ndjson");
        ndjson.format = "ndjson";
        try (Job ignored = start(ndjson)) {
            Call request =
                    new Call("lines-json", "{\"sequence\":0}\n\n{\"sequence\":1,\"value\":null}\n");
            request.mime = "application/x-ndjson";
            assertAccepted(send(ndjson, request), "lines-json", "checkpoint");
            assertRows(
                    ndjson,
                    expected("lines-json", 0, "POST", request.mime, "{\"sequence\":0}", null),
                    expected(
                            "lines-json",
                            1,
                            "POST",
                            request.mime,
                            "{\"sequence\":1,\"value\":null}",
                            null));
        }
        Settings text = new Settings("text");
        text.format = "text";
        try (Job ignored = start(text)) {
            Call request = new Call("lines-text", "\u8f93\u5165\r\n\r\n spaced \n");
            request.mime = "text/plain; charset=UTF-8";
            assertAccepted(send(text, request), "lines-text", "checkpoint");
            assertRows(
                    text,
                    expected("lines-text", 0, "POST", "text/plain", "\u8f93\u5165", null),
                    expected("lines-text", 1, "POST", "text/plain", "", null),
                    expected("lines-text", 2, "POST", "text/plain", " spaced ", null));
        }
        Settings binary = new Settings("binary");
        binary.format = "binary";
        try (Job ignored = start(binary)) {
            Call request = new Call("binary-exact", "");
            request.mime = "application/octet-stream";
            request.body = new byte[] {0, (byte) 255, 10, (byte) 128};
            assertAccepted(send(binary, request), "binary-exact", "checkpoint");
            Call empty = new Call("binary-empty", "");
            empty.mime = "-";
            assertAccepted(send(binary, empty), "binary-empty", "checkpoint");
            assertRows(
                    binary,
                    expected(
                            "binary-exact",
                            0,
                            "POST",
                            "application/octet-stream",
                            null,
                            request.body),
                    expected("binary-empty", 0, "POST", null, null, new byte[0]));
        }
    }

    @Test
    void acceptsAnEmptyJsonArrayAndGeneratesAnIdentityWhenOmitted() throws Exception {
        Settings settings = new Settings("empty-array");
        try (Job ignored = start(settings)) {
            Reply empty = send(settings, new Call("empty-array", "[]"));
            assertAccepted(empty, "empty-array", "checkpoint");
            Reply generated = send(settings, new Call("-", "{\"ok\":true}"));
            assertAccepted(generated, UUID.fromString(generated.id).toString(), "checkpoint");
            assertRows(
                    settings, expected(generated.id, 0, "POST", MEDIA_JSON, "{\"ok\":true}", null));
        }
    }

    @Test
    void restrictsExactPathMethodAndBearerAndKeepsPrivateHeadersOutOfRows() throws Exception {
        Settings settings = new Settings("routing-auth");
        try (Job ignored = start(settings)) {
            Call get = new Call("unused-get", "");
            get.method = "GET";
            Reply method = send(settings, get);
            assertEquals(405, method.status);
            assertEquals("POST, PUT", method.allow);
            for (String path :
                    List.of("/ingest/extra", "/%69ngest", "/ingest?token=private-query")) {
                Call route = new Call("unused-path", "{}");
                route.path = path;
                assertEquals(404, send(settings, route).status, path);
            }
            for (String credential : List.of("-", "Bearer wrong", "Basic abc")) {
                Call unauthorized = new Call("unused-auth", "{}");
                unauthorized.authorization = credential;
                Reply response = send(settings, unauthorized);
                assertEquals(401, response.status);
                assertEquals("Bearer", response.challenge);
            }
            Call invalidId = new Call("id with spaces", "{}");
            assertEquals(400, send(settings, invalidId).status);
            Call valid = new Call("visible-id", "{\"valid\":true}");
            valid.cookie = "private-test-cookie";
            valid.mime = "application/json; ignored=private-test-meta";
            assertAccepted(send(settings, valid), "visible-id", "checkpoint");
            assertRows(
                    settings,
                    expected("visible-id", 0, "POST", MEDIA_JSON, "{\"valid\":true}", null));
        }
    }

    @Test
    void rejectsMalformedBodiesBeforeQueuingAnyPrefix() throws Exception {
        Settings settings = new Settings("malformed");
        try (Job ignored = start(settings)) {
            List<String> malformed =
                    List.of(
                            "[{\"valid\":true},null]",
                            "{\"value\":1,\"value\":2}",
                            "{\"value\":1}{\"value\":2}",
                            "{\"a\":",
                            "");
            int i = 0;
            for (String body : malformed) {
                assertEquals(400, send(settings, new Call("bad-" + i++, body)).status, body);
            }
            Call invalid = new Call("invalid-utf8", "");
            invalid.body = new byte[] {'{', '"', (byte) 255, '"', ':', '1', '}'};
            assertEquals(400, send(settings, invalid).status);
            String rows = "[" + "{},".repeat(1024) + "{}]";
            assertEquals(413, send(settings, new Call("too-many-records", rows)).status);
            assertRows(settings);
        }
    }

    @Test
    void enforcesTheIndependentWireAndDecodedBodyBudgets() throws Exception {
        Settings settings = new Settings("body-bounds");
        settings.bytes = 1024;
        try (Job ignored = start(settings)) {
            String big = "{\"a\":\"" + "x".repeat(3000) + "\"}";
            Call known = new Call("wire-known", big);
            known.expect = true;
            assertEquals(413, send(settings, known).status);
            Call chunked = new Call("wire-chunked", big);
            chunked.chunked = true;
            assertEquals(413, send(settings, chunked).status);
            Call compressed = new Call("decoded", "");
            compressed.encoding = "gzip";
            compressed.body = gzip(big.getBytes(StandardCharsets.UTF_8));
            assertTrue(compressed.body.length < settings.bytes);
            assertEquals(413, send(settings, compressed).status);
            Call unsupported = new Call("encoding", "{}");
            unsupported.encoding = "snappy";
            assertEquals(415, send(settings, unsupported).status);
            Call corrupt = new Call("malformed-gzip", "not a gzip stream");
            corrupt.encoding = "gzip";
            assertEquals(400, send(settings, corrupt).status);
            assertRows(settings);
        }
    }

    @Test
    void refusesConflictingLengthAndTransferFramingBeforeReadingBody() throws Exception {
        Settings settings = new Settings("framing");
        try (Job ignored = start(settings)) {
            String start = rawHeaders("framing");
            assertEquals(
                    400,
                    raw(
                                    settings,
                                    start + "Content-Length: 2\r\n" + "Content-Length: 2\r\n\r\n",
                                    "-")
                            .status);
            assertEquals(
                    400,
                    raw(
                                    settings,
                                    start
                                            + "Content-Length: 2\r\n"
                                            + "Transfer-Encoding: chunked\r\n\r\n",
                                    "-")
                            .status);
            assertEquals(
                    417,
                    raw(
                                    settings,
                                    start + "Content-Length: 2\r\n" + "Expect: unsupported\r\n\r\n",
                                    "-")
                            .status);
            assertRows(settings);
        }
    }

    @Test
    void rejectsQueuedPayloadWeightAndIdentityPressureWithRetryFeedback() throws Exception {
        Settings weight = new Settings("weight-bound");
        weight.buffer = 1024;
        try (Job ignored = start(weight)) {
            Reply limit = send(weight, new Call("weight", "{\"a\":\"" + "x".repeat(512) + "\"}"));
            assertEquals(503, limit.status);
            assertEquals("1", limit.retry);
            assertAccepted(send(weight, new Call("fits", "{}")), "fits", "checkpoint");
            assertRows(weight, expected("fits", 0, "POST", MEDIA_JSON, "{}", null));
        }

        Settings pending = new Settings("requests-bound");
        pending.pending = 1;
        pending.interval = 14000;
        pending.ackTimeout = 1300;
        try (Job job = start(pending)) {
            long initial = completed(job);
            assertEquals(504, send(pending, new Call("first", "{}")).status);
            Reply full = send(pending, new Call("second", "{}"));
            assertEquals(503, full.status);
            assertEquals("1", full.retry);
            waitCheckpoint(job, initial);
            assertAccepted(send(pending, new Call("first", "{}")), "first", "checkpoint");
            assertRows(pending, expected("first", 0, "POST", MEDIA_JSON, "{}", null));
        }
    }

    @Test
    void closesExcessConnectionsAndTimesOutAnIncompleteUpload() throws Exception {
        Settings settings = new Settings("upload-bound");
        settings.concurrent = 1;
        settings.readTimeout = 4500;
        try (Job ignored = start(settings)) {
            String marker = "upload-started";
            Future<Reply> holding =
                    tasks.submit(
                            () ->
                                    raw(
                                            settings,
                                            rawHeaders("held") + "Content-Length: 500\r\n\r\n{",
                                            marker));
            Awaitility.await().atMost(Duration.ofSeconds(8)).until(() -> engine.exists(marker));
            assertEquals(0, send(settings, new Call("overflow", "{}")).status);
            assertEquals(0, holding.get(10, TimeUnit.SECONDS).status);
            assertAccepted(send(settings, new Call("after", "{}")), "after", "checkpoint");
            assertRows(settings, expected("after", 0, "POST", MEDIA_JSON, "{}", null));
        }
    }

    @Test
    void servesTrustedTlsAndRejectsAnUntrustedOrMismatchedClientView() throws Exception {
        Settings secure = new Settings("tls");
        secure.tls = true;
        try (Job ignored = start(secure)) {
            Call wrongTrust = new Call("wrong-trust", "{}");
            wrongTrust.trust = "other.pem";
            assertEquals(0, send(secure, wrongTrust).status);
            Call wrongName = new Call("wrong-name", "{}");
            wrongName.host = "127.0.0.1";
            assertEquals(0, send(secure, wrongName).status);
            Call ok = new Call("trusted", PRECISE);
            assertAccepted(send(secure, ok), "trusted", "checkpoint");
            assertRows(secure, expected("trusted", 0, "POST", MEDIA_JSON, PRECISE, null));
        }
    }

    @Test
    void coalescesConcurrentRetriesAndRejectsDigestConflict() throws Exception {
        Settings settings = new Settings("duplicate");
        try (Job ignored = start(settings)) {
            Call value = new Call("retry-key", PRECISE);
            Future<Reply> first = tasks.submit(() -> send(settings, value));
            Future<Reply> second = tasks.submit(() -> send(settings, value));
            assertAccepted(first.get(25, TimeUnit.SECONDS), "retry-key", "checkpoint");
            assertAccepted(second.get(25, TimeUnit.SECONDS), "retry-key", "checkpoint");
            assertEquals(409, send(settings, new Call("retry-key", "{}")).status);
            assertRows(settings, expected("retry-key", 0, "POST", MEDIA_JSON, PRECISE, null));
        }
    }

    @Test
    void admitsVolatileRequestsExplicitlyAndEvictsReceiptsByCount() throws Exception {
        Settings settings = new Settings("evict");
        settings.ack = "admission";
        settings.interval = 10000;
        settings.pending = 1;
        settings.receipts = 2;
        try (Job job = start(settings)) {
            long baseline = completed(job);
            assertAccepted(send(settings, new Call("oldest", "{}")), "oldest", "admission");
            assertEquals(
                    baseline,
                    completed(job),
                    "admission is observable independently of checkpoint");
            assertAccepted(send(settings, new Call("oldest", "{}")), "oldest", "admission");
            assertEquals(409, send(settings, new Call("oldest", "{\"changed\":true}")).status);
            awaitAdmission(settings, "middle", "{}");
            awaitAdmission(settings, "latest", "{}");
            awaitAdmission(settings, "oldest", "{\"changed\":true}");
            assertRows(
                    settings,
                    expected("oldest", 0, "POST", MEDIA_JSON, "{}", null),
                    expected("middle", 0, "POST", MEDIA_JSON, "{}", null),
                    expected("latest", 0, "POST", MEDIA_JSON, "{}", null),
                    expected("oldest", 0, "POST", MEDIA_JSON, "{\"changed\":true}", null));
        }
    }

    @Test
    void restoresCompletedReceiptsFromARealSavepointWithoutRepeatingRows() throws Exception {
        Settings settings = new Settings("completed-savepoint");
        Call acknowledged = new Call("previous", PRECISE);
        String id;
        try (Job initial = start(settings)) {
            assertAccepted(send(settings, acknowledged), "previous", "checkpoint");
            assertRows(settings, expected("previous", 0, "POST", MEDIA_JSON, PRECISE, null));
            id = initial.id;
            initial.savepoint();
        }
        try (Job resumed = start(settings, id)) {
            long before = completed(resumed);
            assertAccepted(send(settings, acknowledged), "previous", "checkpoint");
            assertEquals(409, send(settings, new Call("previous", "{}")).status);
            assertAccepted(send(settings, new Call("new", "{}")), "new", "checkpoint");
            waitCheckpoint(resumed, before);
            assertRows(
                    settings,
                    expected("previous", 0, "POST", MEDIA_JSON, PRECISE, null),
                    expected("new", 0, "POST", MEDIA_JSON, "{}", null));
        }
    }

    @Test
    void allowsStableIdentityRetryAfterSavepointStopsAnIncompleteConnection() throws Exception {
        Settings settings = new Settings("upload-savepoint");
        Future<Reply> original;
        String id;
        try (Job initial = start(settings)) {
            String marker = "savepoint-upload-started";
            original =
                    tasks.submit(
                            () ->
                                    raw(
                                            settings,
                                            rawHeaders("resume-upload")
                                                    + "Content-Length: 500\r\n\r\n[",
                                            marker));
            Awaitility.await().atMost(Duration.ofSeconds(8)).until(() -> engine.exists(marker));
            assertRows(settings);
            id = initial.id;
            initial.savepoint();
        }
        assertNotEquals(202, original.get(10, TimeUnit.SECONDS).status);
        try (Job ignored = start(settings, id)) {
            assertAccepted(
                    send(settings, new Call("resume-upload", "[{\"i\":0},{\"i\":1}]")),
                    "resume-upload",
                    "checkpoint");
            assertRows(
                    settings,
                    expected("resume-upload", 0, "POST", MEDIA_JSON, "{\"i\":0}", null),
                    expected("resume-upload", 1, "POST", MEDIA_JSON, "{\"i\":1}", null));
        }
    }

    @Test
    void cancelsActiveUploadAndReleasesThePortForAnotherJob() throws Exception {
        Settings initialSettings = new Settings("cancel");
        Future<Reply> original;
        try (Job initial = start(initialSettings)) {
            String marker = "cancel-upload-started";
            original =
                    tasks.submit(
                            () ->
                                    raw(
                                            initialSettings,
                                            rawHeaders("canceled") + "Content-Length: 500\r\n\r\n{",
                                            marker));
            Awaitility.await().atMost(Duration.ofSeconds(8)).until(() -> engine.exists(marker));
            initial.close();
            assertNotEquals(202, original.get(10, TimeUnit.SECONDS).status);
            assertRows(initialSettings);
        }
        Settings next = new Settings("rebind");
        next.port = initialSettings.port;
        try (Job ignored = start(next)) {
            assertAccepted(send(next, new Call("new-owner", "{}")), "new-owner", "checkpoint");
            assertRows(next, expected("new-owner", 0, "POST", MEDIA_JSON, "{}", null));
        }
    }

    @Test
    void rejectsAnOccupiedPortAndUnsafeListenerSettings() throws Exception {
        Settings owner = new Settings("owner");
        try (Job ignored = start(owner)) {
            Settings other = new Settings("occupied");
            other.port = owner.port;
            expectJobFailure(other, "could not bind the configured listener");
            assertAccepted(send(owner, new Call("still-owned", "{}")), "still-owned", "checkpoint");
            assertRows(owner, expected("still-owned", 0, "POST", MEDIA_JSON, "{}", null));
        }
        Settings noTls = new Settings("insecure-bind");
        noTls.bind = "0.0.0.0";
        expectJobFailure(noTls, "requires TLS and token");
        Settings parallel = new Settings("invalid-parallel");
        parallel.parallelism = 2;
        expectJobFailure(parallel, "source parallelism must be 1");
    }

    @Test
    void probesExactPartialRowsAndAbortedOrUnrelatedCallbacksInThePackagedReader()
            throws Exception {
        for (String mode : List.of("barriers", "partial", "invalid")) {
            successful(engine.probe(mode));
        }
    }

    private Job start(Settings settings) throws Exception {
        return start(settings, null);
    }

    private Job start(Settings settings, String restoredId) throws Exception {
        String id = restoredId == null ? jobId() : restoredId;
        Future<Container.ExecResult> running =
                tasks.submit(
                        () ->
                                restoredId == null
                                        ? engine.executeJob(
                                                settings.file(), id, settings.variables())
                                        : engine.restoreJob(
                                                settings.file(), id, settings.variables()));
        Job job = new Job(id, running);
        Call ready = new Call("-", "");
        ready.method = "GET";
        try {
            Awaitility.await()
                    .atMost(Duration.ofSeconds(45))
                    .pollInterval(Duration.ofMillis(500))
                    .until(() -> send(settings, ready).status == 405 || running.isDone());
            if (running.isDone()) {
                Container.ExecResult result = running.get();
                throw new AssertionError(
                        "Zeta listener exited before readiness: "
                                + result.getStdout()
                                + result.getStderr());
            }
            return job;
        } catch (Exception | AssertionError error) {
            job.close();
            throw error;
        }
    }

    private void expectJobFailure(Settings settings, String expected) throws Exception {
        Future<Container.ExecResult> attempt =
                tasks.submit(
                        () -> engine.executeJob(settings.file(), jobId(), settings.variables()));
        Container.ExecResult result = attempt.get(45, TimeUnit.SECONDS);
        assertNotEquals(0, result.getExitCode());
        String output = result.getStdout() + result.getStderr();
        assertTrue(output.contains(expected), output);
        assertFalse(output.contains(TOKEN), "configuration failure must mask token");
    }

    private Reply send(Settings settings, Call call) throws Exception {
        String host = call.host == null ? (settings.tls ? "localhost" : "127.0.0.1") : call.host;
        String trust = settings.tls ? Engine.FIXTURE + "/" + call.trust : "-";
        String uri =
                (settings.tls ? "https://" : "http://") + host + ":" + settings.port + call.path;
        return reply(
                engine.client(
                        "request",
                        trust,
                        uri,
                        call.method,
                        call.id,
                        Base64.getEncoder().encodeToString(call.body),
                        call.authorization,
                        call.mime,
                        call.encoding,
                        call.cookie,
                        Boolean.toString(call.chunked),
                        Boolean.toString(call.expect)));
    }

    private Reply raw(Settings settings, String text, String marker) throws Exception {
        return reply(
                engine.client(
                        "raw",
                        Integer.toString(settings.port),
                        Base64.getEncoder()
                                .encodeToString(text.getBytes(StandardCharsets.US_ASCII)),
                        marker.equals("-") ? "-" : Engine.FIXTURE + "/" + marker,
                        "-"));
    }

    private static String rawHeaders(String id) {
        return "POST /ingest HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                + "Authorization: Bearer "
                + TOKEN
                + "\r\nContent-Type: application/json\r\n"
                + "X-Request-Id: "
                + id
                + "\r\n";
    }

    private static Reply reply(Container.ExecResult result) {
        successful(result);
        return new Reply(result.getStdout().trim().split("\\|", -1));
    }

    private long completed(Job job) throws Exception {
        return engine.getCompletedCheckpointCount(job.id);
    }

    private void waitCheckpoint(Job job, long previous) {
        Awaitility.await().atMost(Duration.ofSeconds(38)).until(() -> completed(job) > previous);
    }

    private void awaitAdmission(Settings settings, String id, String data) {
        Awaitility.await()
                .atMost(Duration.ofSeconds(8))
                .untilAsserted(
                        () -> assertAccepted(send(settings, new Call(id, data)), id, "admission"));
    }

    private void assertRows(Settings settings, JsonNode... expectedRows) {
        Map<JsonNode, Integer> wanted = new HashMap<>();
        for (JsonNode expected : expectedRows) {
            wanted.merge(expected, 1, Integer::sum);
        }
        Awaitility.await()
                .atMost(Duration.ofSeconds(28))
                .untilAsserted(
                        () -> {
                            Map<JsonNode, Integer> actual = new HashMap<>();
                            for (String line : engine.rows(settings.output)) {
                                JsonNode value = JSON.readTree(line);
                                assertFalse(line.contains(TOKEN) || line.contains("private-test"));
                                actual.merge(value, 1, Integer::sum);
                            }
                            assertEquals(wanted, actual);
                        });
    }

    private static ObjectNode expected(
            String id, int index, String method, String media, String data, byte[] bytes) {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("request_id", id)
                        .put("record_index", index)
                        .put("method", method)
                        .put("path", "/ingest")
                        .put("content_type", media)
                        .put("data", data);
        return row.put("bytes", bytes == null ? null : Base64.getEncoder().encodeToString(bytes));
    }

    private static void assertAccepted(Reply reply, String id, String mode) {
        assertEquals(202, reply.status);
        assertEquals(id, reply.id);
        assertEquals(mode, reply.mode);
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static void successful(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static byte[] gzip(byte[] value) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(bytes)) {
            gzip.write(value);
        }
        return bytes.toByteArray();
    }

    private void identity(String label, String hostname) throws Exception {
        Path file = directory.resolve(label + ".p12");
        Process command =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "keytool")
                                        .toString(),
                                "-genkeypair",
                                "-alias",
                                "api",
                                "-keyalg",
                                "RSA",
                                "-keysize",
                                "2048",
                                "-validity",
                                "7",
                                "-dname",
                                "CN=" + hostname,
                                "-ext",
                                "SAN=dns:" + hostname,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                file.toString(),
                                "-storepass",
                                KEY_PASSWORD,
                                "-keypass",
                                KEY_PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String commandOutput =
                new String(command.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, command.waitFor(), commandOutput);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(file)) {
            keys.load(input, KEY_PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(label + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
    }

    /**
     * Owns one streaming job and closes it after its request assertions.
     *
     * <p>Saving stops the old owner before any explicit restore on the same port.
     */
    private final class Job implements AutoCloseable {
        final String id;
        final Future<Container.ExecResult> running;
        private boolean stopped;

        Job(String id, Future<Container.ExecResult> running) {
            this.id = id;
            this.running = running;
        }

        void savepoint() throws Exception {
            successful(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
            stopped = true;
        }

        @Override
        public void close() throws Exception {
            if (!stopped && !running.isDone()) {
                successful(engine.cancelJob(id));
                running.get(30, TimeUnit.SECONDS);
            }
            stopped = true;
        }
    }

    /**
     * Declares only the configuration used by one test job.
     *
     * <p>Each job writes separate transactional JSON output.
     */
    private static final class Settings {
        final String output;
        int port = PORTS.getAndIncrement(), interval = 1500, parallelism = 1;
        int bytes = 1048576, pending = 64, buffer = 16777216, concurrent = 8, receipts = 1024;
        int readTimeout = 12000, ackTimeout = 22000;
        String bind = "127.0.0.1", format = "json", ack = "checkpoint";
        boolean tls;

        Settings(String output) {
            this.output = output;
        }

        String file() {
            return tls ? "/http-server-tls.conf" : "/http-server.conf";
        }

        String[] variables() {
            return new String[] {
                "test.output=" + output,
                "test.port=" + port,
                "test.interval=" + interval,
                "test.parallelism=" + parallelism,
                "test.bind=" + bind,
                "test.format=" + format,
                "test.ack=" + ack,
                "test.token=" + TOKEN,
                "test.bytes=" + bytes,
                "test.pending=" + pending,
                "test.buffer=" + buffer,
                "test.concurrent=" + concurrent,
                "test.receipts=" + receipts,
                "test.read_timeout=" + readTimeout,
                "test.ack_timeout=" + ackTimeout
            };
        }
    }

    /**
     * Builds an independent HTTP attempt with explicit wire headers.
     *
     * <p>Only synthetic credentials and fixtures are used.
     */
    private static final class Call {
        final String id;
        String method = "POST", path = "/ingest", mime = MEDIA_JSON;
        String authorization = "Bearer " + TOKEN,
                encoding = "-",
                cookie = "-",
                trust = "trusted.pem";
        String host;
        byte[] body;
        boolean chunked, expect;

        Call(String id, String text) {
            this.id = id;
            body = text.getBytes(StandardCharsets.UTF_8);
        }
    }

    /**
     * Carries only the expected response headers and status.
     *
     * <p>Zero denotes connection close before any HTTP status.
     */
    private static final class Reply {
        final int status;
        final String id, mode, retry, allow, challenge;

        Reply(String[] lines) {
            assertEquals(6, lines.length, String.join("|", lines));
            status = Integer.parseInt(lines[0]);
            id = lines[1];
            mode = lines[2];
            retry = lines[3];
            allow = lines[4];
            challenge = lines[5];
        }
    }

    /**
     * Runs normal SeaTunnel plugins and the independent client in one isolated engine container.
     *
     * <p>Client and probe classes are test-only. TLS files are scoped to this worker.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String FIXTURE = "/tmp/http-server-fixture";
        private final Path files;

        Engine(Path files) {
            this.files = files;
        }

        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> command)
                throws IOException, InterruptedException {
            return container.execInContainer(command.toArray(new String[0]));
        }

        /**
         * Installs scoped test code and certificates while retaining the standard engine setup.
         *
         * <p>The client uses no production transport or serialization helper.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            for (String name : List.of("trusted.p12", "trusted.pem", "other.pem")) {
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(files.resolve(name)), FIXTURE + "/" + name);
            }
            try {
                stage(container, HttpServerClient.class);
                stage(container, HttpServerRecoveryProbe.class);
                Set<Path> jars = new HashSet<>();
                for (Class<?> type :
                        List.of(ObjectMapper.class, JsonFactory.class, JsonProperty.class)) {
                    Path jar =
                            Path.of(
                                    type.getProtectionDomain()
                                            .getCodeSource()
                                            .getLocation()
                                            .toURI());
                    if (jars.add(jar)) {
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(jar),
                                FIXTURE + "/libs/" + jar.getFileName());
                    }
                }
            } catch (URISyntaxException error) {
                throw new IOException("Cannot stage HTTP source fixtures", error);
            }
        }

        private static void stage(GenericContainer<?> container, Class<?> type)
                throws IOException, URISyntaxException {
            Path folder = Path.of(type.getResource("").toURI());
            try (DirectoryStream<Path> classes =
                    Files.newDirectoryStream(folder, type.getSimpleName() + "*.class")) {
                for (Path file : classes) {
                    container.withCopyFileToContainer(
                            MountableFile.forHostPath(file),
                            FIXTURE
                                    + "/classes/"
                                    + type.getPackage().getName().replace('.', '/')
                                    + "/"
                                    + file.getFileName());
                }
            }
        }

        private Container.ExecResult client(String... arguments) throws Exception {
            List<String> command =
                    new ArrayList<>(
                            List.of(
                                    "java",
                                    "-cp",
                                    FIXTURE + "/classes",
                                    HttpServerClient.class.getName()));
            command.addAll(List.of(arguments));
            return server.execInContainer(command.toArray(new String[0]));
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyAllConnectorJarToContainer(
                    server,
                    getConnectorModulePath(),
                    getConnectorNamePrefix(),
                    getConnectorType(),
                    SEATUNNEL_HOME);
            return server.execInContainer(
                    "java",
                    "-cp",
                    FIXTURE
                            + "/classes:"
                            + FIXTURE
                            + "/libs/*:/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*",
                    HttpServerRecoveryProbe.class.getName(),
                    mode);
        }

        private boolean exists(String name) throws Exception {
            return server.execInContainer("test", "-f", FIXTURE + "/" + name).getExitCode() == 0;
        }

        private List<String> rows(String output) throws Exception {
            String path = "/tmp/seatunnel_mnt/http-server-" + output;
            Container.ExecResult result =
                    server.execInContainer(
                            "sh",
                            "-c",
                            "if [ -d "
                                    + path
                                    + " ]; then find "
                                    + path
                                    + " -type f -name 'receipt_*' -exec cat {} +; fi");
            successful(result);
            return result.getStdout()
                    .lines()
                    .filter(line -> !line.isBlank())
                    .collect(Collectors.toList());
        }
    }
}
