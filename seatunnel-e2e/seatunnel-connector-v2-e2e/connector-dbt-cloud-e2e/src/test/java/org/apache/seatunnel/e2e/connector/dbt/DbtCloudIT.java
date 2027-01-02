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
package org.apache.seatunnel.e2e.connector.dbt;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.dbt.DbtCloudRecoveryProbe;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies native DbtCloud API reads through Java 11 Zeta.
 *
 * <p>Independent literal HTTPS fixtures validate each route, Bearer authorization, scope and
 * continuation before committed full rows are compared as a multiset. No production resource table
 * is used to build fixtures.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class DbtCloudIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String ACCOUNT = "1234567890123456789";
    private static final String EXTRA =
            ",\"extra\":{\"unicode\":\"数据🌏\",\"nullable\":null,\"array\":[false,null,[1,2]],\"integer\":9223372036854775808,\"decimal\":123456789012345678.12345678900}";
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust = identity("trusted", DbtCloudPeer.HOST, "");
        wrongTrust = identity("untrusted", DbtCloudPeer.HOST, "");
        wrongNameTrust = identity("wrong-name", "unrelated.invalid", "");
        engine = new Engine(directory);
        engine.startUp();
        peer = tasks.submit(engine::peer);
        Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> engine.exists("ready"));
    }

    @AfterEach
    void rejectsUnexpectedTrafficAndRestoresTheNormalCertificate() throws Exception {
        if (active != null) {
            assertFalse(engine.exists(active + ".invalid"), active);
        }
        selectIdentity("trusted");
    }

    @AfterAll
    void stopsOnlyOwnedServices() throws Exception {
        try {
            if (engine != null) {
                try {
                    if (peer != null) {
                        engine.touch("stop");
                        success(peer.get(20, TimeUnit.SECONDS));
                    }
                } finally {
                    engine.tearDown();
                }
            }
        } finally {
            tasks.shutdownNow();
        }
    }

    private static final String[] ALL = {
        "runs", "projects", "repositories", "users", "environments"
    };

    @Test
    void readsAllFiveAccountResourcesWithExactRoutesAndPayloads() throws Exception {
        Settings s = new Settings("every-account-resource", ALL);
        List<ObjectNode> steps = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (String resource : ALL) {
            String payload = row(resource, "9223372036854775807");
            steps.add(page(resource, 100, 0, 1, payload));
            wanted.add(expected(resource, payload));
        }
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 5);
        assertRows(s.name, wanted);
    }

    @Test
    void followsShortNativePagesUntilTheStableTotalIsConsumed() throws Exception {
        Settings s = new Settings("short-pages", "runs");
        s.pageSize = 3;
        String a = row("runs", "1"),
                b = row("runs", "7"),
                c = row("runs", "8"),
                d = row("runs", "9");
        program(
                s.name,
                List.of(
                        page("runs", 3, 0, 4, a, b),
                        page("runs", 3, 2, 4, c),
                        page("runs", 3, 3, 4, d)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("runs", a),
                        expected("runs", b),
                        expected("runs", c),
                        expected("runs", d)));
    }

    @Test
    void acceptsEmptyResourcesAndResetsIdOrderBetweenResourceFamilies() throws Exception {
        Settings s = new Settings("empty-and-resource-order", "environments", "projects", "users");
        String a = row("environments", "101"), b = row("users", "1");
        program(
                s.name,
                List.of(
                        page("environments", 100, 0, 1, a),
                        page("projects", 100, 0, 0),
                        page("users", 100, 0, 1, b)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("environments", a), expected("users", b)));
    }

    @Test
    void rejectsMissingUnsuccessfulAndMismatchedNativeStatusWithoutLeakingMessages()
            throws Exception {
        for (String status :
                List.of(
                        "{\"is_success\":false,\"user_message\":\"private-provider-message\"}",
                        "{\"is_success\":\"true\"}",
                        "{\"is_success\":true,\"code\":403}",
                        "{}")) {
            Settings s = new Settings("status-" + Math.abs(status.hashCode()), "users");
            ObjectNode response = (ObjectNode) JSON.readTree(envelope(0, new String[0]));
            response.set("status", JSON.readTree(status));
            fails(
                    s,
                    List.of(get("users", 100, 0, response.toString())),
                    "unsuccessful provider status");
            assertRows(s.name, List.of());
        }
        Settings allowed = new Settings("status-code-optional", "users");
        String raw = envelope(0, new String[0]).replace(",\"code\":200", "");
        program(allowed.name, List.of(get("users", 100, 0, raw)));
        success(run(allowed));
        consumed(allowed.name, 1);
        assertRows(allowed.name, List.of());
    }

    @Test
    void checksCountAndTotalMetadataBeforeReturningAnyPageRows() throws Exception {
        String item = row("projects", "1");
        String[] invalid = {
            envelope(1, new String[] {item}).replace("\"count\":1", "\"count\":0"),
            envelope(1, new String[] {item}).replace("\"total_count\":1", "\"total_count\":\"1\""),
            envelope(1, new String[] {item})
                    .replace("\"total_count\":1", "\"total_count\":9223372036854775808"),
            envelope(1, new String[] {item}).replace("\"total_count\":1", "\"total_count\":-1"),
            envelope(0, new String[0]).replace("\"data\":[]", "\"data\":null"),
            envelope(0, new String[0]).replace("\"count\":0,", ""),
            envelope(0, new String[] {item})
        };
        String[] reasons = {
            "page count differs",
            "invalid native pagination",
            "invalid native pagination",
            "invalid native pagination",
            "page count differs",
            "invalid native pagination",
            "made no valid progress"
        };
        for (int i = 0; i < invalid.length; i++) {
            Settings s = new Settings("invalid-meta-" + i, "projects");
            fails(s, List.of(get("projects", 100, 0, invalid[i])), reasons[i]);
            assertRows(s.name, List.of());
        }
        Settings cap = new Settings("page-response-over-limit", "projects");
        cap.pageSize = 1;
        fails(
                cap,
                List.of(page("projects", 1, 0, 2, item, row("projects", "2"))),
                "exceeds page_size");
    }

    @Test
    void failsOnChangedTotalsAndPreventsPrematureEmptyPageSuccess() throws Exception {
        String first = row("runs", "1"), second = row("runs", "2");
        Settings changed = new Settings("changed-total", "runs");
        fails(
                changed,
                List.of(page("runs", 100, 0, 2, first), page("runs", 100, 1, 3, second)),
                "total_count changed");
        Settings early = new Settings("early-empty", "runs");
        fails(
                early,
                List.of(page("runs", 100, 0, 2, first), page("runs", 100, 1, 2)),
                "made no valid progress");
    }

    @Test
    void rejectsMalformedDuplicateAndNonAscendingNativeIds() throws Exception {
        int index = 0;
        for (String invalid : List.of("0", "-1", "\"1\"", "1.5", "9223372036854775808")) {
            Settings s = new Settings("invalid-native-id-" + index++, "runs");
            fails(
                    s,
                    List.of(page("runs", 100, 0, 1, row("runs", invalid))),
                    "native IDs are invalid");
        }
        Settings duplicate = new Settings("duplicate-id", "runs");
        String first = row("runs", "2");
        fails(
                duplicate,
                List.of(page("runs", 100, 0, 2, first, first)),
                "repeated or out of ascending order");
        Settings overlap = new Settings("overlap-across-pages", "runs");
        fails(
                overlap,
                List.of(page("runs", 100, 0, 2, first), page("runs", 100, 1, 2, row("runs", "1"))),
                "repeated or out of ascending order");
    }

    @Test
    void rejectsForeignOrUntypedAccountIdsAndRetainsAccountScopeForUsers() throws Exception {
        for (String value : List.of("99", quote(ACCOUNT), "null")) {
            Settings s =
                    new Settings("foreign-record-" + Math.abs(value.hashCode()), "environments");
            String foreign =
                    row("environments", "1")
                            .replace("\"account_id\":" + ACCOUNT, "\"account_id\":" + value);
            fails(
                    s,
                    List.of(page("environments", 100, 0, 1, foreign)),
                    "record account_id differs");
            assertRows(s.name, List.of());
        }
    }

    @Test
    void honorsTheAdministrativeCooldownRatherThanTheShort429Header() throws Exception {
        int index = 0;
        for (String header : List.of("", "1")) {
            Settings s = new Settings("cooldown-" + index++, "runs");
            s.attempts = 3;
            s.timeout = 3500;
            ObjectNode rate =
                    get("runs", 100, 0, "<html>private-provider-message</html>")
                            .put("status", 429)
                            .put("mime", "text/html");
            if (!header.isEmpty()) {
                rate.put("Retry-After", header);
            }
            fails(s, List.of(rate), "retry delay exceeds request deadline");
            assertRows(s.name, List.of());
        }
    }

    @Test
    void retriesTransient503WithRealDelayAndDisablesImplicitRetries() throws Exception {
        Settings s = new Settings("bounded-503-backoff", "runs");
        s.attempts = 3;
        String payload = row("runs", "1");
        program(
                s.name,
                List.of(
                        get("runs", 100, 0, "").put("status", 503).put("Retry-After", "1"),
                        get("runs", 100, 0, "").put("status", 503).put("Retry-After", "0"),
                        page("runs", 100, 0, 1, payload)));
        success(run(s));
        consumed(s.name, 3);
        List<String> times = engine.lines(s.name + ".times");
        assertTrue(
                Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= 1000L,
                times.toString());
        assertRows(s.name, List.of(expected("runs", payload)));
        Settings once = new Settings("no-hidden-503-replay", "runs");
        fails(
                once,
                List.of(get("runs", 100, 0, "").put("status", 503).put("Retry-After", "0")),
                "HTTP 503 retry budget exhausted");
    }

    @Test
    void stopsOnPermanentAuthorizationAndMissingAccountErrors() throws Exception {
        for (int status : List.of(401, 403, 404)) {
            Settings s = new Settings("permanent-" + status, "users");
            s.attempts = 3;
            fails(
                    s,
                    List.of(
                            get("users", 100, 0, "private-provider-message " + DbtCloudPeer.TOKEN)
                                    .put("status", status)),
                    "HTTP " + status);
            assertRows(s.name, List.of());
        }
    }

    @Test
    void enforcesConfiguredRequestBudgetWithoutTreatingAPartialScanAsComplete() throws Exception {
        Settings s = new Settings("request-budget", "runs");
        s.requests = 1;
        fails(s, List.of(page("runs", 100, 0, 2, row("runs", "1"))), "max_requests exhausted");
    }

    @Test
    void verifiesCertificateTrustHostnamesAndNeverForwardsCredentialsOnRedirect() throws Exception {
        Settings ca = new Settings("wrong-ca", "repositories");
        ca.certificate = wrongTrust;
        fails(ca, List.of(), "TLS certificate");
        selectIdentity("wrong-name");
        Settings hostname = new Settings("wrong-hostname", "repositories");
        hostname.certificate = wrongNameTrust;
        fails(hostname, List.of(), "TLS certificate");
        selectIdentity("trusted");
        fails(
                new Settings("forward-trap", "repositories"),
                List.of(get("repositories", 100, 0, "").put("status", 307).put("mode", "redirect")),
                "HTTP 307");
    }

    @Test
    void boundsDecodedGzipAndRejectsMalformedJsonAndUnsupportedMedia() throws Exception {
        String data = row("environments", "1");
        Settings zip = new Settings("gzip", "environments");
        program(zip.name, List.of(page("environments", 100, 0, 1, data).put("mode", "gzip")));
        success(run(zip));
        assertRows(zip.name, List.of(expected("environments", data)));
        consumed(zip.name, 1);
        Settings cap = new Settings("gzip-cap", "environments");
        cap.bytes = 1024;
        fails(
                cap,
                List.of(
                        page(
                                        "environments",
                                        100,
                                        0,
                                        1,
                                        data.replace(quote("数据🌏"), quote("x".repeat(2048))))
                                .put("mode", "gzip")),
                "max_response_bytes");
        fails(
                new Settings("br", "environments"),
                List.of(page("environments", 100, 0, 0).put("encoding", "br")),
                "unsupported response compression");
        fails(
                new Settings("content-type", "environments"),
                List.of(page("environments", 100, 0, 0).put("mime", "text/plain")),
                "Content-Type");
        fails(
                new Settings("utf8", "environments"),
                List.of(
                        page("environments", 100, 0, 0)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '{', '"', (byte) 0xc3, '(', '"', '}'
                                                        }))),
                "invalid UTF-8 JSON response");
        for (String invalid :
                List.of("{}", "{\"extra\":{},\"extra\":{}}", envelope(0, new String[0]) + " []")) {
            Settings s =
                    new Settings("invalid-json-" + Math.abs(invalid.hashCode()), "environments");
            fails(
                    s,
                    List.of(get("environments", 100, 0, invalid)),
                    invalid.equals("{}")
                            ? "unsuccessful provider status"
                            : "invalid UTF-8 JSON response");
        }
    }

    @Test
    void failsInvalidOptionsBeforeConnectingToTheAccountEndpoint() throws Exception {
        Settings account = new Settings("bad-account-option", "runs");
        account.accountId = "9223372036854775808";
        fails(account, List.of(), "positive int64 account ID");
        Settings endpoint = new Settings("bad-endpoint-option", "runs");
        endpoint.endpoint = "https://" + DbtCloudPeer.HOST + "/api";
        fails(endpoint, List.of(), "HTTPS origin without path");
        Settings cert = new Settings("bad-cert-option", "runs");
        cert.certificate = "";
        fails(cert, List.of(), "trust_certificate");
        Settings size = new Settings("bad-size-option", "runs");
        size.pageSize = 101;
        fails(size, List.of(), "page_size");
        Settings sizeTwo = new Settings("bad-parallelism-option", "runs");
        sizeTwo.parallelism = 2;
        fails(sizeTwo, List.of(), "parallelism 1");
        fails(
                new Settings("duplicate-resource-option", "users", "users"),
                List.of(),
                "duplicate resource");
    }

    @Test
    void scopesSlowResponseDeadlineAndCancellationToTheOwnedRequest() throws Exception {
        Settings timeout = new Settings("trickle", "runs");
        timeout.timeout = 2500;
        ObjectNode slow = page("runs", 100, 0, 1, row("runs", "1")).put("mode", "trickle");
        fails(timeout, List.of(slow), "deadline");
        Awaitility.await()
                .atMost(8, TimeUnit.SECONDS)
                .until(() -> engine.exists(timeout.name + ".disconnect"));
        assertRows(timeout.name, List.of());

        Settings cancelled = new Settings("cancel-read", "runs");
        program(cancelled.name, List.of(slow));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(cancelled.config, id, cancelled.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancelled.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(8, TimeUnit.SECONDS)
                    .until(() -> engine.exists(cancelled.name + ".disconnect"));
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(cancelled.name, 1);
        assertRows(cancelled.name, List.of());
    }

    @Test
    void restoresTheNextNativeOffsetWithoutReplayingPreviouslyCommittedRecords() throws Exception {
        Settings s = new Settings("offset-savepoint", "runs");
        s.pageSize = 1;
        String a = row("runs", "17"), b = row("runs", "19");
        ObjectNode next = page("runs", 1, 1, 2, b);
        String id =
                saveBlocked(
                        s,
                        List.of(page("runs", 1, 0, 2, a), next.deepCopy().put("mode", "partial")));
        program("offset-restored", List.of(next));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("offset-restored", 1);
        assertRows(s.name, List.of(expected("runs", a), expected("runs", b)));
    }

    @Test
    void restoresAcrossVersionsWithoutReopeningTheCompletedResource() throws Exception {
        Settings s = new Settings("resource-savepoint", "repositories", "users");
        String a = row("repositories", "50"), b = row("users", "1");
        ObjectNode next = page("users", 100, 0, 1, b);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("repositories", 100, 0, 1, a),
                                next.deepCopy().put("mode", "partial")));
        program("resource-restored", List.of(next));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("resource-restored", 1);
        assertRows(s.name, List.of(expected("repositories", a), expected("users", b)));
    }

    @Test
    void rejectsRestoredAccountOrPageScopeChangesBeforeAnyNetworkTraffic() throws Exception {
        Settings s = new Settings("scope-savepoint", "runs");
        ObjectNode first = page("runs", 100, 0, 1, row("runs", "1"));
        String id = saveBlocked(s, List.of(first.put("mode", "partial")));
        program("restore-changed-scope", List.of());
        s.accountId = "1234567890123456790";
        failed(engine.restoreJob(s.config, id, s.variables()), "checkpoint");
        consumed("restore-changed-scope", 0);
        assertRows(s.name, List.of());
    }

    @Test
    void restoresTerminalStateWithoutProviderCallsOrDuplicateRows() throws Exception {
        Settings s = new Settings("terminal-savepoint", "users");
        s.config = "/dbt-cloud-terminal.conf";
        String item = row("users", "1");
        List<JsonNode> wanted = List.of(expected("users", item));
        program(s.name, List.of(page("users", 100, 0, 1, item)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.config, id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(s.name, wanted));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        program("terminal-replay", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob(s.config, id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-replay", 0);
            assertRows(s.name, wanted);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void packagedReaderChecksPartialPageFingerprintAndZeroWorkLifecycle() throws Exception {
        List<String> records = new ArrayList<>();
        for (int id = 1; id <= 33; id++) {
            records.add(row("runs", Integer.toString(id)));
        }
        for (String mode : List.of("resume", "changed-prefix", "changed-suffix", "reordered")) {
            List<String> replay = new ArrayList<>(records);
            if (mode.startsWith("changed")) {
                int index = mode.endsWith("prefix") ? 0 : 32;
                replay.set(index, replay.get(index).replace("fixture", "changed"));
            } else if (mode.equals("reordered")) {
                ObjectNode first = (ObjectNode) JSON.readTree(replay.get(0));
                JsonNode id = first.remove("id");
                first.set("id", id);
                replay.set(0, first.toString());
            }
            String name = "probe-" + mode;
            program(
                    name,
                    List.of(
                            page("runs", 100, 0, 33, records.toArray(new String[0])),
                            page("runs", 100, 0, 33, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 2);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String quote(String text) {
        return JSON.getNodeFactory().textNode(text).toString();
    }

    private static String row(String resource, String id) {
        String nativeIdentity =
                "\"id\":"
                        + id
                        + (resource.equals("users")
                                ? ",\"email\":\"fixture@example.invalid\""
                                : ",\"account_id\":" + ACCOUNT + ",\"name\":\"fixture\"");
        return "{"
                + nativeIdentity
                + ",\"created_at\":\"2026-01-11T10:11:12.123Z\""
                + ",\"updated_at\":\"2026-01-12T01:01:01Z\""
                + EXTRA
                + "}";
    }

    private static String envelope(long total, String[] rows) {
        return "{\"data\":["
                + String.join(",", rows)
                + "],\"extra\":{\"filters\":{},"
                + "\"order_by\":\"id\",\"pagination\":{\"count\":"
                + rows.length
                + ",\"total_count\":"
                + total
                + "}},\"status\":{\"is_success\":true,\"code\":200,"
                + "\"user_message\":\"\",\"developer_message\":\"\"}}";
    }

    private static ObjectNode page(
            String resource, int limit, long offset, long total, String... rows) {
        return get(resource, limit, offset, envelope(total, rows));
    }

    private static ObjectNode get(String resource, int limit, long offset, String content) {
        String version = switchVersion(resource);
        return JSON.createObjectNode()
                .put("path", "/api/" + version + "/accounts/" + ACCOUNT + "/" + resource + "/")
                .put("query", "limit=" + limit + "&offset=" + offset + "&order_by=id")
                .put("response", content);
    }

    private static String switchVersion(String resource) {
        switch (resource) {
            case "projects":
            case "users":
                return "v3";
            default:
                return "v2";
        }
    }

    private static JsonNode expected(String resource, String record) throws IOException {
        JsonNode payload = JSON.readTree(record);
        ObjectNode expected =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("record_id", payload.path("id").asText())
                        .put("account_id", ACCOUNT);
        expected.set("payload", payload);
        return expected;
    }

    private String saveBlocked(Settings settings, List<ObjectNode> steps) throws Exception {
        program(settings.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(settings.name + ".started"));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            engine.touch(settings.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, steps.size());
        return id;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 4, line);
            assertTrue(parsed.path("payload").isTextual(), line);
            ObjectNode row = (ObjectNode) parsed;
            row.set("payload", JSON.readTree(parsed.path("payload").textValue()));
            actual.merge(row, 1, Integer::sum);
        }
        expected.forEach(row -> wanted.merge(row, 1, Integer::sum));
        assertEquals(wanted, actual, name);
    }

    private void program(String name, List<ObjectNode> steps) throws Exception {
        ArrayNode script = JSON.createArrayNode();
        steps.forEach(script::add);
        Path file = Files.createTempFile(directory, "script-", ".json");
        Files.writeString(file, script.toString());
        engine.install(file, name + ".json");
        Path selected = Files.createTempFile(directory, "active-", ".txt");
        Files.writeString(selected, name);
        engine.install(selected, "active");
        active = name;
    }

    private void selectIdentity(String identity) throws Exception {
        if (identity.equals("trusted") && !engine.exists("identity")) {
            return;
        }
        Path selected = Files.createTempFile(directory, "identity-", ".txt");
        Files.writeString(selected, identity);
        engine.install(selected, "identity");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.lines("identity-ready").equals(List.of(identity)));
    }

    private void consumed(String name, int count) throws Exception {
        assertFalse(engine.exists(name + ".invalid"), name);
        assertEquals(count, engine.lines(name + ".requests").size(), name);
    }

    private Container.ExecResult run(Settings settings) throws Exception {
        return engine.executeJob(settings.config, jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        failed(run(settings), reason);
        consumed(settings.name, steps.size());
    }

    private static void failed(Container.ExecResult result, String reason) {
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(DbtCloudPeer.TOKEN), "authorization token leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static String identity(String name, String hostname, String additionalSan)
            throws Exception {
        Path store = directory.resolve(name + ".p12");
        Process keytool =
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
                                "SAN=dns:" + hostname + additionalSan,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                DbtCloudPeer.PASSWORD,
                                "-keypass",
                                DbtCloudPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, DbtCloudPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/dbt-cloud-peer/" + name + ".pem";
    }

    /**
     * Configures one job's resource selection, authorization and read limits.
     *
     * <p>A separate TLS origin is owned by the test container.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String certificate = trust;
        String endpoint = "https://" + DbtCloudPeer.HOST;
        String config = "/dbt-cloud.conf";
        String accountId = ACCOUNT;
        int pageSize = 100;
        int requests = 10000;
        int attempts = 1;
        int timeout = 60000;
        int bytes = 8388608;
        int interval;
        int parallelism = 1;

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resources=" + JSON.valueToTree(resources),
                "api.endpoint=" + endpoint,
                "api.token=" + DbtCloudPeer.TOKEN,
                "api.certificate=" + certificate,
                "api.account=" + accountId,
                "api.parallelism=" + parallelism,
                "api.page_size=" + pageSize,
                "api.requests=" + requests,
                "api.attempts=" + attempts,
                "api.timeout=" + timeout,
                "api.interval=" + interval,
                "api.bytes=" + bytes
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/dbt-cloud-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        /**
         * Passes entry-point variables as argv rather than a logged shell command.
         *
         * <p>This also preserves reserved characters in test credentials and timestamp options.
         */
        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> command)
                throws IOException, InterruptedException {
            return container.execInContainer(command.toArray(new String[0]));
        }

        /**
         * Stages only the owned peer, certificates and existing shaded JSON libraries.
         *
         * <p>The synthetic API hostname resolves to loopback only inside this container.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withExtraHost(DbtCloudPeer.HOST, "127.0.0.1");
            container.withExtraHost("dbt-cloud-trap.invalid", "127.0.0.1");
            for (String name :
                    List.of(
                            "trusted.p12",
                            "wrong-name.p12",
                            "trusted.pem",
                            "untrusted.pem",
                            "wrong-name.pem")) {
                container.withCopyFileToContainer(
                        MountableFile.forHostPath(fixtures.resolve(name)), PEER + "/" + name);
            }
            try {
                stage(container, DbtCloudPeer.class);
                stage(container, DbtCloudRecoveryProbe.class);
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
                                PEER + "/libs/" + jar.getFileName());
                    }
                }
            } catch (URISyntaxException failure) {
                throw new IOException("Cannot stage the Java DbtCloud fixture", failure);
            }
        }

        private static void stage(GenericContainer<?> container, Class<?> type)
                throws IOException, URISyntaxException {
            Path folder = Path.of(type.getResource("").toURI());
            try (DirectoryStream<Path> files =
                    Files.newDirectoryStream(folder, type.getSimpleName() + "*.class")) {
                for (Path file : files) {
                    container.withCopyFileToContainer(
                            MountableFile.forHostPath(file),
                            PEER
                                    + "/classes/"
                                    + type.getPackage().getName().replace('.', '/')
                                    + "/"
                                    + file.getFileName());
                }
            }
        }

        private Container.ExecResult peer() throws Exception {
            return server.execInContainer(
                    "java",
                    "-cp",
                    PEER + "/classes:" + PEER + "/libs/*",
                    DbtCloudPeer.class.getName(),
                    PEER);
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
                    PEER
                            + "/classes:"
                            + PEER
                            + "/libs/*:/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*",
                    DbtCloudRecoveryProbe.class.getName(),
                    PEER + "/trusted.pem",
                    mode);
        }

        private void install(Path file, String name) {
            server.copyFileToContainer(MountableFile.forHostPath(file), PEER + "/" + name);
        }

        private void touch(String name) throws Exception {
            success(server.execInContainer("touch", PEER + "/" + name));
        }

        private boolean exists(String name) throws Exception {
            return server.execInContainer("test", "-f", PEER + "/" + name).getExitCode() == 0;
        }

        private List<String> lines(String name) throws Exception {
            if (!exists(name)) {
                return Collections.emptyList();
            }
            Container.ExecResult result = server.execInContainer("cat", PEER + "/" + name);
            success(result);
            return linesOf(result.getStdout());
        }

        private List<String> rows(String name) throws Exception {
            String path = "/tmp/seatunnel_mnt/dbt-cloud-" + name;
            Container.ExecResult result =
                    server.execInContainer(
                            "sh",
                            "-c",
                            "if [ -d "
                                    + path
                                    + " ]; then find "
                                    + path
                                    + " -maxdepth 1 -type f -name 'receipt_*' -exec sh -c 'for f do cat \"$f\"; printf \"\\n\"; done' sh {} +; fi");
            success(result);
            return linesOf(result.getStdout());
        }

        private long completedAcrossPipelines(String id) throws Exception {
            URI uri =
                    new URI(
                            "http",
                            null,
                            server.getHost(),
                            server.getMappedPort(8080),
                            "/jobs/checkpoints/" + id,
                            null,
                            null);
            HttpResponse<String> response =
                    checkpoints.send(
                            HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(5)).build(),
                            BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                return 0L;
            }
            long completed = 0L;
            for (JsonNode pipeline : JSON.readTree(response.body()).path("pipelines")) {
                completed += pipeline.path("counts").path("completed").asLong();
            }
            return completed;
        }

        private static List<String> linesOf(String output) {
            List<String> result = new ArrayList<>();
            for (String line : output.split("\\R")) {
                if (!line.isBlank()) {
                    result.add(line);
                }
            }
            return result;
        }
    }
}
