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
package org.apache.seatunnel.e2e.connector.influxdbv2;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.influxdbv2.InfluxV2RecoveryProbe;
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
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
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
import java.time.Instant;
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
 * Verifies native InfluxDB 2.x writes through the real Java 11 Zeta engine and database.
 *
 * <p>A real OSS service verifies stored fields. An independent TLS peer checks management, partial
 * acceptance, immutable retry bodies and cancellation without customer credentials.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class InfluxV2IT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static String trust, wrongTrust, wrongNameTrust;
    @TempDir static Path directory;
    private final ExecutorService tasks = Executors.newCachedThreadPool();
    private Engine engine;
    private Future<Container.ExecResult> peer;
    private String active;
    private GenericContainer<?> nativeServer;
    private final HttpClient nativeClient =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private static final String REAL_ORG = "native-org",
            REAL_BUCKET = "native-bucket",
            REAL_TOKEN = "synthetic-real-influx-token-123456789012345678901234567890";
    private static final String ORG = "org +/=数据",
            BUCKET = "bucket +/=数据",
            ORG_ID = "0123456789abcdef",
            BUCKET_ID = "fedcba9876543210";
    private static final long EPOCH = 1704067200000000000L;

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        nativeServer =
                new GenericContainer<>(
                                DockerImageName.parse(
                                        "influxdb:2.7.12@sha256:b8d940ca9376f85118260f5b6bd236b8a00b1749c3350c5578d4cde8e27f31f2"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("native-influx")
                        .withExposedPorts(8086)
                        .withEnv("DOCKER_INFLUXDB_INIT_MODE", "setup")
                        .withEnv("DOCKER_INFLUXDB_INIT_USERNAME", "native-admin")
                        .withEnv("DOCKER_INFLUXDB_INIT_PASSWORD", "synthetic-password-long-enough")
                        .withEnv("DOCKER_INFLUXDB_INIT_ORG", REAL_ORG)
                        .withEnv("DOCKER_INFLUXDB_INIT_BUCKET", REAL_BUCKET)
                        .withEnv("DOCKER_INFLUXDB_INIT_ADMIN_TOKEN", REAL_TOKEN)
                        .waitingFor(
                                Wait.forHttp("/health")
                                        .forPort(8086)
                                        .forStatusCode(200)
                                        .withStartupTimeout(Duration.ofMinutes(3)));
        nativeServer.start();
        Awaitility.await()
                .atMost(90, TimeUnit.SECONDS)
                .until(
                        () ->
                                nativeRequest(
                                                        "GET",
                                                        "/api/v2/orgs?org=" + REAL_ORG,
                                                        null,
                                                        "application/json")
                                                .statusCode()
                                        == 200);
        trust = identity("trusted", InfluxV2Peer.HOST);
        wrongTrust = identity("untrusted", InfluxV2Peer.HOST);
        wrongNameTrust = identity("wrong-name", "unrelated.invalid");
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
            if (nativeServer != null) nativeServer.stop();
        }
    }

    @Test
    void writesDynamicMeasurementsEscapedTagsAndTypedFieldsToTheRealNativeService()
            throws Exception {
        Settings s = real("native-typed");
        s.values = List.of("value", "text", "flag", "ratio");
        s.fields =
                "{\"metric\":\"string\",\"host\":\"string\",\"point_time\":\"bigint\",\"value\":\"bigint\",\"text\":\"string\",\"flag\":\"boolean\",\"ratio\":\"double\"}";
        String metric = "native cpu,数据";
        s.rows.add(
                input(
                        point(metric, "us west,a=b", EPOCH, Long.MAX_VALUE)
                                .put("text", "quoted \"value\" and \\ path 数据")
                                .put("flag", true)
                                .put("ratio", 12.5)));
        s.rows.add(
                input(
                        point(metric, "second", EPOCH + 1, -7)
                                .put("text", "")
                                .put("flag", false)
                                .put("ratio", -0.25)));
        s.rows.add(
                input(
                        point(metric, "unused", EPOCH + 2, 42)
                                .putNull("host")
                                .putNull("text")
                                .putNull("flag")
                                .putNull("ratio")));
        success(run(s));
        assertNative(
                s.bucket,
                metric,
                List.of(
                        nativeValue(
                                metric,
                                "us west,a=b",
                                EPOCH,
                                "value",
                                Long.toString(Long.MAX_VALUE)),
                        nativeValue(
                                metric,
                                "us west,a=b",
                                EPOCH,
                                "text",
                                "quoted \"value\" and \\ path 数据"),
                        nativeValue(metric, "second", EPOCH + 1, "value", "-7"),
                        nativeValue(metric, "second", EPOCH + 1, "text", ""),
                        nativeValue(metric, "us west,a=b", EPOCH, "flag", "true"),
                        nativeValue(metric, "us west,a=b", EPOCH, "ratio", "12.5"),
                        nativeValue(metric, "second", EPOCH + 1, "flag", "false"),
                        nativeValue(metric, "second", EPOCH + 1, "ratio", "-0.25"),
                        nativeValue(metric, "", EPOCH + 2, "value", "42")));
    }

    @Test
    void createsANativeBucketWithRetentionAndWritesWithoutAnyV1DbrpConfiguration()
            throws Exception {
        Settings s = real("native-create");
        s.bucket = "created-native-" + jobId();
        s.create = true;
        s.retention = 3600;
        long recent =
                Math.multiplyExact(Instant.now().minusSeconds(60).getEpochSecond(), 1000000000L);
        s.rows.add(input(point(s.name, "created", recent, 9)));
        success(run(s));
        HttpResponse<String> response =
                nativeRequest("GET", "/api/v2/buckets?name=" + s.bucket, null, "application/json");
        assertEquals(200, response.statusCode());
        JsonNode buckets = JSON.readTree(response.body()).path("buckets");
        assertEquals(1, buckets.size());
        assertEquals(s.bucket, buckets.get(0).path("name").asText());
        assertEquals(
                3600, buckets.get(0).path("retentionRules").get(0).path("everySeconds").asLong());
        assertNative(
                s.bucket, s.name, List.of(nativeValue(s.name, "created", recent, "value", "9")));
    }

    @Test
    void preservesRealTimestampMeaningForEveryNativeWritePrecision() throws Exception {
        String[] units = {"s", "ms", "us", "ns"};
        long[] ticks = {1704067200L, 1704067200000L, 1704067200000000L, EPOCH};
        for (int i = 0; i < units.length; i++) {
            Settings s = real("precision-" + units[i]);
            s.precision = units[i];
            s.rows.add(input(point(s.name, "precision", ticks[i], 3)));
            success(run(s));
            assertNative(
                    s.bucket,
                    s.name,
                    List.of(nativeValue(s.name, "precision", EPOCH, "value", "3")));
        }
    }

    @Test
    void exposesRealPartialAcceptanceWithoutReplayingOrUndoingAnAppliedPoint() throws Exception {
        String conflict = "existing-type-" + jobId(), accepted = "partial-good-" + jobId();
        String initial = conflict + ",host=target value=1i " + EPOCH + "\n";
        assertEquals(
                204,
                nativeRequest(
                                "POST",
                                "/api/v2/write?org="
                                        + REAL_ORG
                                        + "&bucket="
                                        + REAL_BUCKET
                                        + "&precision=ns",
                                initial,
                                "text/plain; charset=utf-8")
                        .statusCode());
        Settings s = real("real-partial");
        s.fields =
                "{\"metric\":\"string\",\"host\":\"string\",\"point_time\":\"bigint\",\"value\":\"string\"}";
        s.retries = 3;
        ObjectNode good = point(accepted, "good", EPOCH, 0).put("value", "new string"),
                bad = point(conflict, "target", EPOCH, 0).put("value", "conflicting string");
        s.rows.add(input(good));
        s.rows.add(input(bad));
        Container.ExecResult result = run(s);
        assertNotEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
        assertTrue(
                (result.getStdout() + result.getStderr()).contains("may have partially applied"));
        assertNative(
                s.bucket,
                accepted,
                List.of(nativeValue(accepted, "good", EPOCH, "value", "new string")));
        assertNative(
                s.bucket, conflict, List.of(nativeValue(conflict, "target", EPOCH, "value", "1")));
    }

    @Test
    void flushesExactlyAtTheRowThresholdAndOnceAtTheTerminalBarrier() throws Exception {
        Settings s = new Settings("row-boundary");
        for (int i = 0; i < 3; i++) s.rows.add(input(point("cpu", "h" + i, EPOCH + i, i)));
        program(
                s.name,
                List.of(
                        write(s, line("h0", EPOCH, 0) + line("h1", EPOCH + 1, 1)),
                        write(s, line("h2", EPOCH + 2, 2))));
        success(run(s));
        consumed(s.name, 2);
        assertBodies(
                s.name,
                List.of(line("h0", EPOCH, 0) + line("h1", EPOCH + 1, 1), line("h2", EPOCH + 2, 2)));
    }

    @Test
    void resolvesAnExactOrganizationAndBucketBeforeOptionalCreationOnly() throws Exception {
        for (boolean exists : List.of(false, true)) {
            Settings s = one("management-" + exists);
            s.create = true;
            s.retention = 3600;
            List<ObjectNode> script = new ArrayList<>();
            script.add(orgs());
            script.add(buckets(exists));
            if (!exists) script.add(create(201));
            script.add(write(s, line("h", EPOCH, 7)));
            program(s.name, script);
            success(run(s));
            consumed(s.name, script.size());
            assertBodies(s.name, List.of(line("h", EPOCH, 7)));
        }
        Settings id = one("org-id");
        id.orgId = ORG_ID;
        id.create = true;
        program(id.name, List.of(buckets(true), write(id, line("h", EPOCH, 7))));
        success(run(id));
        consumed(id.name, 2);
    }

    @Test
    void reconcilesDuplicateOrUnknownBucketCreationUsingReadOnlyExactLookup() throws Exception {
        for (String outcome : List.of("409", "422", "500", "disconnect")) {
            Settings s = one("create-race-" + outcome);
            s.create = true;
            s.retention = 3600;
            ObjectNode creation =
                    create(outcome.equals("disconnect") ? 201 : Integer.parseInt(outcome));
            if (outcome.equals("disconnect")) creation.put("mode", "disconnect");
            program(
                    s.name,
                    List.of(
                            orgs(),
                            buckets(false),
                            creation,
                            buckets(true),
                            write(s, line("h", EPOCH, 7))));
            success(run(s));
            consumed(s.name, 5);
            assertBodies(s.name, List.of(line("h", EPOCH, 7)));
        }
        Settings absent = one("create-unconfirmed");
        absent.create = true;
        absent.retention = 3600;
        fails(
                absent,
                List.of(orgs(), buckets(false), create(422), buckets(false)),
                "bucket creation was not confirmed");
        assertBodies(absent.name, List.of());
    }

    @Test
    void rejectsIncompleteAmbiguousOrCrossOrganizationManagementResultsBeforeDataWrites()
            throws Exception {
        for (String failure : List.of("org", "bucket", "pagination", "json", "limit")) {
            Settings s = one("management-invalid-" + failure);
            s.create = true;
            ObjectNode first = orgs(), second = buckets(true);
            String reason;
            if (failure.equals("org")) {
                first.put("response", "{\"orgs\":[]}");
                reason = "one exact match";
            } else if (failure.equals("bucket")) {
                second.put(
                        "response",
                        "{\"buckets\":[{\"id\":\""
                                + BUCKET_ID
                                + "\",\"name\":\"other\",\"orgID\":\""
                                + ORG_ID
                                + "\"}]}");
                reason = "did not match";
            } else if (failure.equals("pagination")) {
                second.put(
                        "response",
                        "{\"buckets\":[],\"links\":{\"next\":\"https://influxdbv2-trap.invalid/private\"}}");
                reason = "complete exact result";
            } else if (failure.equals("json")) {
                second.put("response", "{\"buckets\":[],\"buckets\":[]}");
                reason = "invalid management response JSON";
            } else {
                second.put(
                        "response", "{\"padding\":\"" + "x".repeat(66000) + "\",\"buckets\":[]}");
                reason = "management response";
            }
            fails(s, failure.equals("org") ? List.of(first) : List.of(first, second), reason);
            assertBodies(s.name, List.of());
        }
    }

    @Test
    void retriesOnlyExplicitNativeRefusalsWithIdenticalSerializedPointBodies() throws Exception {
        for (String mode : List.of("429", "503", "date")) {
            Settings s = one("write-retry-" + mode);
            s.retries = 1;
            ObjectNode retry =
                    write(s, line("h", EPOCH, 7)).put("status", mode.equals("503") ? 503 : 429);
            if (mode.equals("date")) retry.put("retry_after_date_seconds", 3);
            else retry.put("Retry-After", "1");
            program(s.name, List.of(retry, write(s, line("h", EPOCH, 7))));
            success(run(s));
            consumed(s.name, 2);
            delayAtLeast(s.name, mode.equals("date") ? 1500 : 900);
            assertBodies(s.name, List.of(line("h", EPOCH, 7), line("h", EPOCH, 7)));
        }
        Settings exhausted = one("retry-exhausted");
        exhausted.retries = 1;
        fails(
                exhausted,
                List.of(
                        write(exhausted, line("h", EPOCH, 7))
                                .put("status", 429)
                                .put("Retry-After", "0"),
                        write(exhausted, line("h", EPOCH, 7))
                                .put("status", 429)
                                .put("Retry-After", "0")),
                "write rejected with HTTP 429");
    }

    @Test
    void neverReplaysPartialUnknownOrPermanentBatchesDuringFailureCleanup() throws Exception {
        for (int status : List.of(400, 401, 403, 404, 413, 422, 500, 503, 200)) {
            Settings s = one("write-reject-" + status);
            s.retries = 3;
            String expected =
                    status == 400 || status == 422
                            ? "may have partially applied"
                            : status == 413
                                    ? "reduce batch_bytes"
                                    : status == 500 || status == 503 || status == 200
                                            ? "outcome unknown"
                                            : "write rejected with HTTP " + status;
            fails(
                    s,
                    List.of(
                            write(s, line("h", EPOCH, 7))
                                    .put("status", status)
                                    .put("response", "private-provider-message")
                                    .put("accepted_lines", status == 422 ? 1 : 0)),
                    expected);
            assertBodies(s.name, List.of(line("h", EPOCH, 7)));
            if (status == 422)
                assertEquals(
                        List.of(line("h", EPOCH, 7).trim()), engine.lines(s.name + ".accepted"));
        }
        Settings unknown = one("write-unknown");
        unknown.retries = 3;
        fails(
                unknown,
                List.of(
                        write(unknown, line("h", EPOCH, 7))
                                .put("accepted_lines", 1)
                                .put("mode", "disconnect")),
                "native POST outcome is unknown");
        assertEquals(List.of(line("h", EPOCH, 7).trim()), engine.lines(unknown.name + ".accepted"));
        assertBodies(unknown.name, List.of(line("h", EPOCH, 7)));
    }

    @Test
    void rejectsRedirectsAndUntrustedCertificatesWithoutForwardingTheToken() throws Exception {
        Settings redirect = one("redirect");
        fails(
                redirect,
                List.of(
                        write(redirect, line("h", EPOCH, 7))
                                .put("status", 307)
                                .put("mode", "redirect")),
                "write rejected with HTTP 307");
        Settings bad = one("tls-untrusted");
        bad.trust = wrongTrust;
        fails(bad, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings name = one("tls-name");
        name.trust = wrongNameTrust;
        fails(name, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
    }

    @Test
    void freezesProcessingTimestampsDuringRetriesInsteadOfReserializingTheSourceRow()
            throws Exception {
        Settings s = one("processing-time");
        s.time = null;
        s.precision = "ms";
        s.retries = 1;
        ObjectNode
                first =
                        write(s, null)
                                .put("capture_body", true)
                                .put("status", 429)
                                .put("Retry-After", "1"),
                next = write(s, null).put("capture_body", true);
        long before = System.currentTimeMillis();
        program(s.name, List.of(first, next));
        success(run(s));
        long after = System.currentTimeMillis();
        consumed(s.name, 2);
        List<String> bodies = decodedBodies(s.name);
        assertEquals(2, bodies.size());
        assertEquals(bodies.get(0), bodies.get(1));
        String body = bodies.get(0);
        assertTrue(body.startsWith("cpu,host=h value=7i ") && body.endsWith("\n"), body);
        long timestamp = Long.parseLong(body.substring(body.lastIndexOf(' ') + 1).trim());
        assertTrue(timestamp >= before && timestamp <= after);
    }

    @Test
    void boundsRetryDelaysAndUnknownInFlightWritesByTheOperationDeadline() throws Exception {
        Settings wait = one("retry-deadline");
        wait.retries = 1;
        wait.delay = 250;
        fails(
                wait,
                List.of(
                        write(wait, line("h", EPOCH, 7))
                                .put("status", 429)
                                .put("Retry-After", "1")),
                "retry delay");
        Settings blocked = one("write-deadline");
        blocked.request = 1500;
        blocked.operation = 1500;
        program(blocked.name, List.of(write(blocked, line("h", EPOCH, 7)).put("mode", "hold")));
        try {
            Container.ExecResult result = run(blocked);
            assertNotEquals(0, result.getExitCode());
            assertTrue(
                    (result.getStdout() + result.getStderr())
                            .contains("native POST outcome is unknown"));
            consumed(blocked.name, 1);
        } finally {
            engine.touch(blocked.name + ".release");
        }
    }

    @Test
    void cancelsABlockedWriteWithoutSendingTheBatchAgainFromClose() throws Exception {
        Settings s = one("cancel");
        s.request = 60000;
        s.operation = 120000;
        program(s.name, List.of(write(s, line("h", EPOCH, 7)).put("mode", "hold")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(15, TimeUnit.SECONDS);
            consumed(s.name, 1);
            assertBodies(s.name, List.of(line("h", EPOCH, 7)));
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresATerminalSavepointWithoutAnotherNativeWrite() throws Exception {
        Settings s = one("terminal-savepoint");
        s.config = "/influx-terminal.conf";
        program(s.name, List.of(write(s, line("h", EPOCH, 7))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.lines(s.name + ".write_bodies").size() == 1);
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 1);
        program("terminal-restored", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob(s.file(), id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertBodies(s.name, List.of(line("h", EPOCH, 7)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPackagedTypedBoundaryFlushFailureLatchAndZeroTrafficLifecycles() throws Exception {
        for (String mode :
                List.of("typed", "bytes", "bounds", "failure", "zero", "clock", "interrupt")) {
            List<ObjectNode> script = new ArrayList<>();
            if (mode.equals("typed"))
                script.add(
                        write(
                                new Settings("unused"),
                                "probe,ta/g~h=west\\ zone value=9223372036854775807i,ratio=12.50,flag=true,text=\"quoted \\\"x\\\" and \\\\ y\" 1704067200000000000\n"));
            if (mode.equals("bounds"))
                script.add(
                        write(
                                new Settings("unused"),
                                "cpu,host=h value=7i -9223372036854775806\n"
                                        + "cpu,host=h value=8i 9223372036854775806\n"));
            if (mode.equals("bytes")) {
                script.add(
                        write(
                                new Settings("unused"),
                                "cpu,host=h value=\""
                                        + "x".repeat(24)
                                        + "\" 1704067200000000000\n"));
                script.add(
                        write(
                                new Settings("unused"),
                                "cpu,host=h value=\""
                                        + "界".repeat(8)
                                        + "\" 1704067200000000000\n"));
                script.add(
                        write(new Settings("unused"), "cpu,host=h value=7i 1704067200000000000\n"));
                script.add(
                        write(new Settings("unused"), "cpu,host=h value=8i 1704067200000000001\n"));
            }
            if (mode.equals("failure"))
                script.add(
                        write(new Settings("unused"), line("h", EPOCH, 7))
                                .put("status", 422)
                                .put("accepted_lines", 1));
            if (mode.equals("clock")) {
                Settings clock = new Settings("unused");
                clock.precision = "ms";
                script.add(write(clock, null).put("capture_body", true));
            }
            if (mode.equals("interrupt"))
                script.add(write(new Settings("unused"), line("h", EPOCH, 7)).put("mode", "hold"));
            program("probe-" + mode, script);
            try {
                success(engine.probe(mode));
            } finally {
                if (mode.equals("interrupt")) engine.touch("probe-interrupt.release");
            }
            consumed("probe-" + mode, script.size());
            if (mode.equals("failure"))
                assertEquals(
                        List.of(line("h", EPOCH, 7).trim()),
                        engine.lines("probe-" + mode + ".accepted"));
        }
    }

    private static Settings one(String name) {
        Settings s = new Settings(name);
        s.rows.add(input(point("cpu", "h", EPOCH, 7)));
        return s;
    }

    private static Settings real(String name) {
        Settings s = new Settings(name);
        s.url = "http://native-influx:8086";
        s.trust = null;
        s.token = REAL_TOKEN;
        s.org = REAL_ORG;
        s.bucket = REAL_BUCKET;
        return s;
    }

    private static ObjectNode point(String measurement, String host, long timestamp, long value) {
        return JSON.createObjectNode()
                .put("metric", measurement)
                .put("host", host)
                .put("point_time", timestamp)
                .put("value", value);
    }

    private static JsonNode input(ObjectNode fields) {
        ObjectNode row = JSON.createObjectNode().put("kind", "INSERT");
        row.set("fields", fields);
        return row;
    }

    private static String line(String host, long time, long value) {
        return "cpu,host=" + host + " value=" + value + "i " + time + "\n";
    }

    private static ObjectNode write(Settings s, String body) {
        ObjectNode step =
                JSON.createObjectNode().put("method", "POST").put("path", "/api/v2/write");
        if (body != null) step.put("body", body);
        ObjectNode query =
                step.putObject("query").put("bucket", s.bucket).put("precision", s.precision);
        query.put(s.orgId == null ? "org" : "orgID", s.orgId == null ? s.org : s.orgId);
        return step;
    }

    private static ObjectNode orgs() {
        ObjectNode root = JSON.createObjectNode();
        root.putArray("orgs").addObject().put("id", ORG_ID).put("name", ORG);
        return JSON.createObjectNode()
                .put("path", "/api/v2/orgs")
                .put("status", 200)
                .put("response", root.toString())
                .set("query", JSON.createObjectNode().put("org", ORG));
    }

    private static ObjectNode bucket() {
        return JSON.createObjectNode()
                .put("id", BUCKET_ID)
                .put("name", BUCKET)
                .put("orgID", ORG_ID);
    }

    private static ObjectNode buckets(boolean exists) {
        ObjectNode root = JSON.createObjectNode();
        ArrayNode rows = root.putArray("buckets");
        if (exists) rows.add(bucket());
        ObjectNode step =
                JSON.createObjectNode()
                        .put("path", "/api/v2/buckets")
                        .put("status", 200)
                        .put("response", root.toString());
        step.putObject("query").put("orgID", ORG_ID).put("name", BUCKET);
        return step;
    }

    private static ObjectNode create(int status) {
        ObjectNode desired = JSON.createObjectNode().put("orgID", ORG_ID).put("name", BUCKET);
        desired.putArray("retentionRules")
                .addObject()
                .put("type", "expire")
                .put("everySeconds", 3600);
        ObjectNode step =
                JSON.createObjectNode()
                        .put("method", "POST")
                        .put("path", "/api/v2/buckets")
                        .put("status", status)
                        .put("response", bucket().toString());
        step.set("json_body", desired);
        return step;
    }

    private List<String> decodedBodies(String name) throws Exception {
        List<String> bodies = new ArrayList<>();
        for (String body : engine.lines(name + ".write_bodies"))
            bodies.add(new String(Base64.getDecoder().decode(body), StandardCharsets.UTF_8));
        return bodies;
    }

    private void assertBodies(String name, List<String> expected) throws Exception {
        assertEquals(expected, decodedBodies(name), name);
    }

    private HttpResponse<String> nativeRequest(String method, String path, String body, String type)
            throws Exception {
        HttpRequest.Builder request =
                HttpRequest.newBuilder(
                                URI.create(
                                        "http://"
                                                + nativeServer.getHost()
                                                + ":"
                                                + nativeServer.getMappedPort(8086)
                                                + path))
                        .timeout(Duration.ofSeconds(15))
                        .header("Authorization", "Token " + REAL_TOKEN)
                        .header(
                                "Accept",
                                path.startsWith("/api/v2/query")
                                        ? "application/csv"
                                        : "application/json");
        if (body == null) request.GET();
        else
            request.header("Content-Type", type)
                    .method(
                            method,
                            HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        return nativeClient.send(request.build(), BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private void assertNative(String bucket, String metric, List<Map<String, String>> expected)
            throws Exception {
        String flux =
                "from(bucket:"
                        + JSON.getNodeFactory().textNode(bucket)
                        + ") |> range(start: 1970-01-01T00:00:00Z, stop: 2260-01-01T00:00:00Z) |> filter(fn:(r)=>r._measurement=="
                        + JSON.getNodeFactory().textNode(metric)
                        + ")";
        ObjectNode request = JSON.createObjectNode().put("query", flux).put("type", "flux");
        request.putObject("dialect")
                .put("header", true)
                .put("dateTimeFormat", "RFC3339Nano")
                .putArray("annotations");
        HttpResponse<String> response =
                nativeRequest(
                        "POST",
                        "/api/v2/query?org=" + REAL_ORG,
                        request.toString(),
                        "application/json");
        assertEquals(200, response.statusCode(), response.body());
        List<Map<String, String>> actual = new ArrayList<>();
        List<String> header = List.of();
        for (List<String> row : csv(response.body())) {
            if (row.isEmpty() || row.get(0).startsWith("#")) continue;
            if (row.contains("_measurement") && row.contains("_field") && row.contains("_value")) {
                header = row;
                continue;
            }
            if (header.isEmpty() || row.size() != header.size()) continue;
            Map<String, String> values = new HashMap<>();
            for (int i = 0; i < header.size(); i++) values.put(header.get(i), row.get(i));
            if (!metric.equals(values.get("_measurement"))) continue;
            actual.add(
                    Map.of(
                            "measurement",
                            metric,
                            "host",
                            values.getOrDefault("host", ""),
                            "time",
                            Instant.parse(values.get("_time")).toString(),
                            "field",
                            values.get("_field"),
                            "value",
                            values.get("_value")));
        }
        Map<Map<String, String>, Integer> wanted = new HashMap<>(), seen = new HashMap<>();
        expected.forEach(row -> wanted.merge(row, 1, Integer::sum));
        actual.forEach(row -> seen.merge(row, 1, Integer::sum));
        assertEquals(wanted, seen, response.body());
    }

    private static Map<String, String> nativeValue(
            String metric, String host, long ns, String field, String value) {
        return Map.of(
                "measurement",
                metric,
                "host",
                host,
                "time",
                Instant.ofEpochSecond(
                                Math.floorDiv(ns, 1000000000L), Math.floorMod(ns, 1000000000L))
                        .toString(),
                "field",
                field,
                "value",
                value);
    }

    private static List<List<String>> csv(String text) {
        List<List<String>> rows = new ArrayList<>();
        List<String> row = new ArrayList<>();
        StringBuilder field = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '"') {
                if (quoted && i + 1 < text.length() && text.charAt(i + 1) == '"') {
                    field.append('"');
                    i++;
                } else quoted = !quoted;
            } else if (c == ',' && !quoted) {
                row.add(field.toString());
                field.setLength(0);
            } else if (c == '\n' && !quoted) {
                row.add(field.toString());
                field.setLength(0);
                rows.add(row);
                row = new ArrayList<>();
            } else if (c != '\r' || quoted) field.append(c);
        }
        assertFalse(quoted, "native query returned unterminated CSV");
        if (field.length() > 0 || !row.isEmpty()) {
            row.add(field.toString());
            rows.add(row);
        }
        return rows;
    }

    private void delayAtLeast(String name, long millis) throws Exception {
        List<String> times = engine.lines(name + ".times");
        assertTrue(
                Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= millis,
                times.toString());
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
        return engine.executeJob(settings.file(), jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(InfluxV2Peer.SECRET), "client secret leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
        consumed(settings.name, steps.size());
    }

    private static String jobId() {
        return Long.toString(
                ThreadLocalRandom.current().nextLong(1_000_000_000_000L, 9_000_000_000_000L));
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
    }

    private static String identity(String name, String hostname) throws Exception {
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
                                "CN=" + hostname.split(",")[0],
                                "-ext",
                                "SAN=dns:" + hostname,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                InfluxV2Peer.PASSWORD,
                                "-keypass",
                                InfluxV2Peer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, InfluxV2Peer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return Base64.getEncoder().encodeToString(keys.getCertificate("api").getEncoded());
    }

    /**
     * Builds named typed source values and explicit native sink settings.
     *
     * <p>Only the owned native service uses HTTP; scripted peer requests retain TLS verification.
     */
    private static final class Settings {
        final String name;
        String config = "/influx.conf",
                url = "https://" + InfluxV2Peer.HOST,
                trust = InfluxV2IT.trust,
                token = InfluxV2Peer.SECRET;
        String org = ORG, orgId, bucket = BUCKET, precision = "ns", time = "point_time";
        String fields =
                "{\"metric\":\"string\",\"host\":\"string\",\"point_time\":\"bigint\",\"value\":\"bigint\"}";
        List<JsonNode> rows = new ArrayList<>();
        List<String> values = List.of("value");
        boolean create;
        long retention;
        int batchRows = 2,
                batchBytes = 1048576,
                request = 10000,
                operation = 60000,
                retries = 0,
                delay = 60000;

        Settings(String name) {
            this.name = name;
        }

        String file() {
            return config;
        }

        String[] variables() throws Exception {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "FakeSource")
                            .put("result_table_name", "source_rows")
                            .put("parallelism", 1)
                            .put("row.num", rows.size())
                            .put("split.num", 1);
            source.putObject("schema").set("fields", JSON.readTree(fields));
            ArrayNode data = source.putArray("rows");
            rows.forEach(data::add);
            ObjectNode sink =
                    JSON.createObjectNode()
                            .put("plugin_name", "InfluxDBV2")
                            .put("source_table_name", "source_rows")
                            .put("parallelism", 1)
                            .put("url", url)
                            .put("token", token)
                            .put("bucket", bucket)
                            .put("measurement_field", "metric")
                            .put("precision", precision)
                            .put("create_bucket", create)
                            .put("retention_seconds", retention)
                            .put("batch_rows", batchRows)
                            .put("batch_bytes", batchBytes)
                            .put("connect_timeout_ms", 5000)
                            .put("request_timeout_ms", request)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", delay);
            sink.put(
                    orgId == null ? "organization" : "organization_id",
                    orgId == null ? org : orgId);
            if (time != null) sink.put("time_field", time);
            if (trust != null) sink.put("tls_trust_certificate", trust);
            sink.putArray("tag_fields").add("host");
            ArrayNode selected = sink.putArray("value_fields");
            values.forEach(selected::add);
            return new String[] {"api.source=" + source, "api.sink=" + sink};
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/influxdbv2-peer";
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
         * <p>The production API alias resolves to loopback only inside this container.
         */
        @Override
        protected void executeExtraCommands(GenericContainer<?> container)
                throws IOException, InterruptedException {
            super.executeExtraCommands(container);
            container.withExtraHost(InfluxV2Peer.HOST, "127.0.0.1");
            container.withExtraHost("influxdbv2-trap.invalid", "127.0.0.1");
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
                stage(container, InfluxV2Peer.class);
                stage(container, InfluxV2RecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java InfluxV2 fixture", failure);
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
                    InfluxV2Peer.class.getName(),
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
                    InfluxV2RecoveryProbe.class.getName(),
                    trust,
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
