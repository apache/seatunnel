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
package org.apache.seatunnel.e2e.connector.aircall;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.DependencyJar;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.Driver;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the packaged source on Zeta against independent HTTPS responses and JDBC output. Visible SQL
 * rows, native completed checkpoints and actual savepoints remain distinct acceptance observations.
 */
class AircallSourceIT extends TestSuiteBase {
    private static final String HOST = "tenant.aircall.test";
    private static final String ORIGIN = "https://" + HOST + ":8443";
    private static final String TRAP = "https://redirect.aircall.test:8443/trap";
    private static final String TRUST_PASSWORD = "fixture-trust";
    private static final String PRIVATE = "sensitive-provider-fixture-content";
    private static final String LARGE_ID = "1234567890123456789012345678901234567890";
    private static final long START = 1704067200L;
    private static final String CATALOG = "/aircall_catalog.conf";
    private static final String CALLS = "/aircall_calls.conf";
    private static final String TRANSCRIPTS = "/aircall_transcriptions.conf";
    private static final String ENGAGEMENTS = "/aircall_engagements.conf";
    private static final String CAMPAIGNS = "/aircall_campaigns.conf";
    private static final String TERMINAL = "/aircall_terminal.conf";
    private static final AtomicLong IDS = new AtomicLong(System.currentTimeMillis());
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir private static Path temporary;

    private final String username = UUID.randomUUID().toString();
    private final String password = UUID.randomUUID().toString();
    private GenericContainer<?> fixture;
    private PostgreSQLContainer<?> postgres;
    private Engine engine;
    private final ExecutorService submissions = Executors.newFixedThreadPool(3);
    private final ScheduledThreadPoolExecutor restDeadlines = new ScheduledThreadPoolExecutor(1);
    private final Map<String, OwnedExecution> invocations = new LinkedHashMap<>();
    private final List<OwnedExecution> commands = new ArrayList<>();
    // A later fixture reset must not erase failed remote-settlement evidence after host CLI exit.
    private Throwable unresolvedCleanup;
    // Only direct current-thread cleanup wait/closer catches set this origin marker. Caller TWR
    // boundaries consume it after their final body-and-all-closer aggregate is available.
    private Thread cleanupInterruptedThread;

    @BeforeAll
    void startFixtures() throws Exception {
        restDeadlines.setRemoveOnCancelPolicy(true);
        generateCertificate();
        Path loggers = temporary.resolve("http-debug.properties");
        Files.writeString(
                loggers,
                "appender.console.type=Console\nappender.console.name=OUT\n"
                        + "appender.console.layout.type=PatternLayout\nappender.console.layout.pattern=%p %c %m%n\n"
                        + "rootLogger.level=info\nrootLogger.appenderRef.out.ref=OUT\n"
                        + "logger.http.name=org.apache.http\nlogger.http.level=debug\n");
        fixture =
                new GenericContainer<>(DockerImageName.parse("python:3.11-alpine"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST, "wrong.aircall.test", "redirect.aircall.test")
                        .withExposedPorts(8080)
                        .withEnv("FIXTURE_USER", username)
                        .withEnv("FIXTURE_PASSWORD", password)
                        .withCopyFileToContainer(
                                MountableFile.forClasspathResource("aircall_fixture.py"),
                                "/provider.py")
                        .withCopyFileToContainer(
                                MountableFile.forHostPath(temporary.resolve("provider.crt")),
                                "/aircall-cert.pem")
                        .withCopyFileToContainer(
                                MountableFile.forHostPath(temporary.resolve("provider.key")),
                                "/aircall-key.pem")
                        .withCommand("python", "/provider.py")
                        .waitingFor(Wait.forHttp("/ready").forPort(8080));
        fixture.start();

        postgres =
                new PostgreSQLContainer<>(DockerImageName.parse("postgres:14-alpine"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("aircall-db")
                        .withDatabaseName("test")
                        .withUsername("test")
                        .withPassword("test");
        postgres.start();
        try (Connection sql = sql();
                Statement query = sql.createStatement()) {
            query.execute(
                    "CREATE TABLE aircall_rows (resource TEXT, id TEXT, parent_id TEXT, "
                            + "call_started_at BIGINT, record TEXT)");
        }
        Path jdbc = DependencyJar.of(Driver.class).path();
        engine =
                new Engine() {
                    @Override
                    protected void executeExtraCommands(GenericContainer<?> container) {
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(temporary.resolve("trust.jks")),
                                "/tmp/aircall.jks");
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(loggers), "/tmp/aircall-log.properties");
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(jdbc),
                                "/tmp/seatunnel/plugins/Jdbc/lib/postgresql.jar");
                    }

                    @Override
                    protected String getJavaToolOptions() {
                        return "-Djavax.net.ssl.trustStore=/tmp/aircall.jks -Djavax.net.ssl.trustStorePassword="
                                + TRUST_PASSWORD
                                + " -Dlog4j2.configurationFile=/tmp/aircall-log.properties";
                    }
                };
        engine.startUp();
    }

    /**
     * Stops tracked jobs before tearing down the owning engine, then joins submission and deadline
     * executors. All native resource closers still run on failure and retain later errors as
     * suppressed causes.
     */
    @AfterAll
    void shutdownFixtures() throws Exception {
        try (AutoCloseable closeDatabase =
                        () -> {
                            if (postgres != null) postgres.stop();
                        };
                AutoCloseable closeFixture =
                        () -> {
                            if (fixture != null) fixture.stop();
                        };
                AutoCloseable closeDeadlines =
                        () -> {
                            restDeadlines.shutdownNow();
                            try {
                                if (!restDeadlines.awaitTermination(5, TimeUnit.SECONDS)) {
                                    throw new IOException(
                                            "Aircall REST watchdog did not terminate");
                                }
                            } catch (InterruptedException ex) {
                                recordCleanupInterrupt();
                                throw ex;
                            }
                        };
                AutoCloseable closeSubmissions =
                        () -> {
                            for (Runnable pending : submissions.shutdownNow()) {
                                if (pending instanceof Future<?>)
                                    ((Future<?>) pending).cancel(true);
                            }
                            try {
                                if (!submissions.awaitTermination(5, TimeUnit.SECONDS)) {
                                    throw new IOException(
                                            "Aircall execution thread did not terminate");
                                }
                            } catch (InterruptedException ex) {
                                recordCleanupInterrupt();
                                throw ex;
                            }
                        };
                AutoCloseable closeEngine =
                        () -> {
                            if (engine != null) {
                                try {
                                    engine.tearDown();
                                } catch (InterruptedException ex) {
                                    recordCleanupInterrupt();
                                    throw ex;
                                }
                            }
                        }) {
            if (!invocations.isEmpty()) cleanup(invocations.keySet().toArray(new String[0]));
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    @Test
    void retainsExactRowsForAllTwentyFiveResourcesAcrossPaginationAndParents() throws Exception {
        select("catalog");
        int mark = engine.getServerLogs().length();
        success(run(CATALOG, defaults()));
        List<String> result = new ArrayList<>();
        result.addAll(callRows(101, 103));
        result.add(row("company", 200));
        result.addAll(
                Arrays.asList(
                        row("contacts", 210),
                        row("contacts", 211),
                        row("contacts", 212),
                        row("numbers", 301),
                        row("numbers", 302),
                        row("tags", 310),
                        row("user_availability", 320),
                        row("users", 401),
                        row("users", 402),
                        row("teams", 410),
                        row("webhooks", 420),
                        row("conversations", 501),
                        row("conversations", 502),
                        row("campaigns", 520),
                        row("campaigns", 521),
                        row("campaign_outcomes", 530),
                        row("campaign_outcomes", 531),
                        row("trackers", 540),
                        row("sms_templates", 550)));
        result.addAll(
                Arrays.asList(
                        childRow("conversation_engagements", 601, 501, null),
                        childRow("conversation_engagements", 602, 502, null),
                        childRow("whatsapp_templates", 610, 301, null),
                        childRow("whatsapp_templates", 611, 301, null),
                        childRow("user_numbers", 621, 401, null),
                        childRow("user_numbers", 622, 402, null),
                        childRow("dialer_campaigns", 631, 401, null),
                        childRow("dialer_campaign_phone_numbers", 641, 401, null)));
        for (int parent = 101; parent <= 102; parent++) {
            int idx = parent - 100;
            long time = START + parent - 101;
            result.addAll(
                    Arrays.asList(
                            childRow("call_transcriptions", 700 + idx, parent, time),
                            childRow("call_sentiments", 710 + idx, parent, time),
                            childRow("call_topics", 720 + idx, parent, time),
                            childRow("call_action_items", 740 + idx, parent, time),
                            childRow("call_playbook_results", 750 + idx, parent, time)));
            if (parent == 101) {
                result.add(childRow("call_summaries", 731, parent, time));
            }
        }
        assertRows(result);
        assertEquals(25, result.stream().map(row -> row.split("\\|", 2)[0]).distinct().count());

        Set<String> observed = new HashSet<>();
        JsonNode requests = calls();
        long prior = 0;
        int contactPages = 0;
        int whatsappPages = 0;
        for (JsonNode request : requests) {
            String path = request.path("path").asText();
            observed.add(path);
            assertTrue(request.path("auth").asBoolean());
            assertTrue(request.path("gzip").asBoolean());
            assertEquals(HOST + ":8443", request.path("host").asText());
            long started = request.path("start_ms").asLong();
            // Peer arrival is a retained smoke assumption, not a pre-connect attempt timestamp.
            if (prior != 0) {
                assertTrue(started - prior >= 430, "Request pacing violated");
            }
            prior = started;
            if ("/v1/contacts".equals(path)) {
                contactPages++;
            } else if ("/v1/numbers/301/templates".equals(path)) {
                whatsappPages++;
            } else if ("/v1/sms/templates".equals(path)) {
                assertEquals("100", param(request, "per_page"));
            }
        }
        assertEquals(2, contactPages);
        assertEquals(2, whatsappPages);
        assertTrue(
                observed.containsAll(
                        Arrays.asList(
                                "/v1/calls/102/summary",
                                "/v1/numbers/302/templates",
                                "/v1/users/402/dialer_campaign",
                                "/v1/users/402/dialer_campaign/phone_numbers")));
        assertFalse(observed.contains("/trap"));
        assertTrue(valuesFor("/v1/campaigns", "cursor").contains("opaque+/=value"));
        assertTrue(valuesFor("/v1/campaign_outcomes", "cursor").contains("opaque+/=value"));
        assertEquals(Arrays.asList("", "10"), valuesFor("/v1/numbers/301/templates", "token"));
        privateLogs(engine.getServerLogs().substring(mark));

        select("compatibility");
        success(run(CALLS, defaults()));
        StringBuilder longKey = new StringBuilder("extension-");
        for (int i = 0; i < 4096; i++) longKey.append('x');
        String expected = call(101, START);
        expected =
                expected.substring(0, expected.length() - 1)
                        + ",\"extension\":{\""
                        + longKey
                        + "\":\"雪 🦊\"}}";
        assertRows(Collections.singletonList(expected));
        assertEquals(Collections.singletonList("/v1/calls"), paths());
    }

    @Test
    void partitionsResultCeilingsBeforeEmittingAnyRows() throws Exception {
        select("saturated");
        success(run(CALLS, defaults()));
        assertEquals(
                Arrays.asList(Long.toString(START), Long.toString(START), Long.toString(START + 2)),
                valuesFor("/v1/calls", "from"));
        assertEquals(
                Arrays.asList(
                        Long.toString(START + 3),
                        Long.toString(START + 1),
                        Long.toString(START + 3)),
                valuesFor("/v1/calls", "to"));
        assertRows(callRows(101, 105));

        select("cap-400");
        success(
                run(
                        CALLS,
                        arguments(
                                ORIGIN, password, START, START + 2, 0, 2, 5, 6000, 65536, 100000)));
        assertEquals(
                Arrays.asList(Long.toString(START), Long.toString(START), Long.toString(START + 1)),
                valuesFor("/v1/calls", "from"));
        assertRows(callRows(101, 103));

        select("still-saturated");
        int mark = engine.getServerLogs().length();
        failure(
                run(
                        CALLS,
                        arguments(
                                ORIGIN, password, START, START + 1, 0, 2, 5, 6000, 65536, 100000)),
                mark,
                "10,000-result boundary in one second");
        assertRows(Collections.emptyList());
        assertEquals(1, calls().size());

        select("capped-child");
        mark = engine.getServerLogs().length();
        failure(
                run(ENGAGEMENTS, defaults()),
                mark,
                "10,000-result boundary for a child without a date filter");
        assertRows(Collections.emptyList());
    }

    @Test
    void separatesCreationAcquisitionFromStartedAtAndRereadsTheLookback() throws Exception {
        select("overlap");
        long cut = START + 259200;
        List<String> settings =
                arguments(ORIGIN, password, cut, cut + 4, 3, 3, 5, 6000, 65536, 100000);
        success(run(CALLS, settings));
        List<String> repeated = new ArrayList<>(Arrays.asList(call(101, cut), call(102, cut - 1)));
        assertRows(repeated);
        success(run(CALLS, settings));
        repeated.addAll(Arrays.asList(call(101, cut), call(102, cut - 1)));
        assertRows(repeated);
        assertEquals(Collections.nCopies(2, Long.toString(START)), valuesFor("/v1/calls", "from"));
        assertEquals(Collections.nCopies(2, Long.toString(cut + 3)), valuesFor("/v1/calls", "to"));
    }

    @Test
    void discoversParentsWhenOnlyChildrenAreSelectedAndDoesNotHidePermissionErrors()
            throws Exception {
        select("no-child-filter");
        success(run(ENGAGEMENTS, defaults()));
        assertRows(
                Arrays.asList(
                        childRow("conversation_engagements", 601, 501, null),
                        childRow("conversation_engagements", 602, 502, null)));
        assertEquals(
                Arrays.asList(
                        "/v1/conversations",
                        "/v1/conversations/501/engagements",
                        "/v1/conversations/502/engagements"),
                paths());
        assertFalse(calls().get(1).path("q").has("from"));
        assertFalse(calls().get(2).path("q").has("to"));

        rejected(TRANSCRIPTS, "ai-forbidden", "call_transcriptions HTTP 403", 2, 6000, 65536);
        rejected(TRANSCRIPTS, "ai-unknown", "call_transcriptions HTTP 404", 2, 6000, 65536);

        select("user-numbers");
        success(run(CALLS, userNumberArguments()));
        assertRows(
                Arrays.asList(
                        childRow("user_numbers", 621, 401, null),
                        childRow("user_numbers", 623, 401, null),
                        childRow("user_numbers", 624, 401, null),
                        childRow("user_numbers", 622, 402, null)));
        assertEquals(
                Arrays.asList(
                        "/v1/users",
                        "/v2/users/401/numbers",
                        "/v2/users/401/numbers",
                        "/v2/users/402/numbers"),
                paths());
        assertEquals(Arrays.asList("1", "2"), valuesFor("/v2/users/401/numbers", "page"));
        assertEquals(Collections.singletonList("1"), valuesFor("/v2/users/402/numbers", "page"));
        assertEquals(Arrays.asList("asc", "asc"), valuesFor("/v2/users/401/numbers", "order"));
        assertEquals(Collections.singletonList("asc"), valuesFor("/v2/users/402/numbers", "order"));
        for (JsonNode request : calls()) assertTrue(request.path("auth").asBoolean());
    }

    @Test
    void followsCredibleEmptyPageAndRejectsHostPathAndCursorChanges() throws Exception {
        select("empty-continuation");
        success(run(CALLS, defaults()));
        assertRows(callRows(103, 104));
        assertEquals(Arrays.asList("1", "2"), valuesFor("/v1/calls", "page"));
        rejected(
                CALLS,
                "foreign",
                "continuation violates the configured HTTPS origin or path",
                1,
                6000,
                65536);
        rejected(
                CALLS,
                "wrong-path",
                "continuation violates the configured HTTPS origin or path",
                1,
                6000,
                65536);
        rejected(
                CALLS,
                "wrong-page",
                "continuation changes the query or does not advance",
                1,
                6000,
                65536);
        rejected(CAMPAIGNS, "cursor-cycle", "pagination cursor repeated", 2, 6000, 65536);

        for (String mode : Arrays.asList("user-numbers-v1-link", "user-numbers-parent-link")) {
            select(mode);
            int mark = engine.getServerLogs().length();
            failure(
                    run(CALLS, userNumberArguments()),
                    mark,
                    "continuation violates the configured HTTPS origin or path");
            assertEquals(Arrays.asList("/v1/users", "/v2/users/401/numbers"), paths());
            assertRows(Collections.emptyList());
        }
    }

    @Test
    void rejectsOutOfScopeTransportAndKeepsCredentialsOutOfLogs() throws Exception {
        rejected(CALLS, "forbidden", "HTTP 403", 1, 4000, 65536);
        rejected(CALLS, "redirect", "HTTP 302", 1, 4000, 65536);
        assertEquals(Collections.singletonList("/v1/calls"), paths());
        rejected(CALLS, "bad-json", "invalid JSON response", 1, 4000, 65536);
        rejected(CALLS, "bad-utf8", "invalid JSON response", 1, 4000, 65536);
        rejected(CALLS, "huge", "response exceeds max_response_bytes", 1, 4000, 2048);

        select("catalog");
        int mark = engine.getServerLogs().length();
        String bad = UUID.randomUUID().toString();
        Container.ExecResult badAuth =
                run(CALLS, arguments(ORIGIN, bad, START, START + 4, 0, 2, 5, 5000, 65536, 100000));
        failure(badAuth, mark, "HTTP 401");
        assertFalse(
                (engine.getServerLogs().substring(mark) + badAuth.getStdout() + badAuth.getStderr())
                        .contains(bad));
        assertFalse(calls().get(0).path("auth").asBoolean());

        select("catalog");
        mark = engine.getServerLogs().length();
        failure(
                run(
                        CALLS,
                        arguments(
                                "https://wrong.aircall.test:8443",
                                password,
                                START,
                                START + 4,
                                0,
                                2,
                                5,
                                5000,
                                65536,
                                100000)),
                mark,
                "TLS peer verification");
        assertTrue(calls().isEmpty());
    }

    @Test
    void honorsResetHeadersAndBoundsRetryAttemptsAndElapsedTime() throws Exception {
        select("retry");
        success(
                run(
                        CALLS,
                        arguments(
                                ORIGIN, password, START, START + 4, 0, 2, 5, 8000, 65536, 100000)));
        assertRows(callRows(101, 103));
        JsonNode observed = calls();
        assertEquals(3, observed.size());
        assertTrue(
                observed.get(1).path("start_ms").asLong()
                                - observed.get(0).path("start_ms").asLong()
                        >= 950,
                "Fixture did not observe the server's delay");
        rejected(CALLS, "busy", "HTTP 503 after 3 attempts", 3, 8000, 65536);
        rejected(CALLS, "long-reset", "retry delay exceeds the remaining deadline", 1, 2500, 65536);
    }

    @Test
    void closesStalledAndTricklingResponsesIncludingCancellation() throws Exception {
        rejected(CALLS, "stall", "page deadline exceeded", 1, 2500, 65536);
        awaitClose(0, 10000);
        rejected(CALLS, "trickle", "page deadline exceeded", 1, 2500, 65536);
        awaitClose(0, 10000);

        select("cancel");
        String job = nextJob();
        Future<Container.ExecResult> running =
                submit(
                        CALLS,
                        job,
                        arguments(
                                ORIGIN, password, START, START + 4, 0, 2, 5, 60000, 65536, 100000));
        try (Cleanup cleanup = new Cleanup(job)) {
            awaitHold(0);
            awaitCheckpoint(job);
            success(invoke(job, false, () -> engine.cancelJob(job), 30));
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> "CANCELED".equals(engine.getJobStatus(job)));
            running.get(45, TimeUnit.SECONDS);
            awaitClose(0, 45000);
            assertRows(Collections.emptyList());
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    @Test
    void restoresPagePositionFromANewCheckpointAndRejectsDifferentScope() throws Exception {
        select("hold-offset");
        String job = nextJob();
        String mismatch = nextJob();
        String accountMismatch = nextJob();
        List<String> settings =
                arguments(ORIGIN, password, START, START + 4, 0, 2, 5, 60000, 65536, 100000);
        Future<Container.ExecResult> running = submit(CALLS, job, settings);
        try (Cleanup cleanup = new Cleanup(job, mismatch, accountMismatch)) {
            awaitHold(1);
            await().atMost(25, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(callRows(101, 103)));
            awaitCheckpoint(job);
            success(invoke(job, false, () -> engine.savepointJob(job), 30));
            success(running.get(60, TimeUnit.SECONDS));
            awaitClose(1, 45000);

            int mark = engine.getServerLogs().length();
            failure(
                    invoke(
                            mismatch,
                            true,
                            () ->
                                    engine.restoreJobWithCheckpoint(
                                            CALLS,
                                            job,
                                            mismatch,
                                            arguments(
                                                    ORIGIN, password, START, START + 4, 0, 3, 5,
                                                    60000, 65536, 100000)),
                            120),
                    mark,
                    "Aircall checkpoint is incompatible");
            assertEquals(2, calls().size());
            List<String> otherAccount =
                    settings.stream()
                            .map(
                                    value ->
                                            value.startsWith("fixture_user=")
                                                    ? "fixture_user=" + username + "-other"
                                                    : value.startsWith("fixture_password=")
                                                            ? "fixture_password="
                                                                    + password
                                                                    + "-other"
                                                            : value)
                            .collect(Collectors.toList());
            mark = engine.getServerLogs().length();
            failure(
                    invoke(
                            accountMismatch,
                            true,
                            () ->
                                    engine.restoreJobWithCheckpoint(
                                            CALLS, job, accountMismatch, otherAccount),
                            120),
                    mark,
                    "Aircall checkpoint is incompatible");
            assertEquals(2, calls().size());
            control("/release");
            success(
                    invoke(
                            job,
                            true,
                            () -> engine.restoreJob(CALLS, job, settings.toArray(new String[0])),
                            120));
            assertRows(callRows(101, 104));
            assertEquals(Arrays.asList("1", "2", "2"), valuesFor("/v1/calls", "page"));
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
        select("other-account");
        List<String> otherAccount =
                settings.stream()
                        .map(
                                value ->
                                        value.startsWith("fixture_user=")
                                                ? "fixture_user=" + username + "-other"
                                                : value.startsWith("fixture_password=")
                                                        ? "fixture_password=" + password + "-other"
                                                        : value)
                        .collect(Collectors.toList());
        success(run(CALLS, otherAccount));
        assertRows(callRows(101, 103));
        assertTrue(calls().get(0).path("auth").asBoolean());
    }

    @Test
    void restoresAHeldChildWithoutExportingOrLosingParents() throws Exception {
        select("hold-child");
        String job = nextJob();
        List<String> settings =
                arguments(ORIGIN, password, START, START + 4, 0, 2, 5, 60000, 65536, 100000);
        Future<Container.ExecResult> running = submit(TRANSCRIPTS, job, settings);
        try (Cleanup cleanup = new Cleanup(job)) {
            awaitHold(1);
            assertRows(Collections.emptyList());
            awaitCheckpoint(job);
            success(invoke(job, false, () -> engine.savepointJob(job), 30));
            success(running.get(60, TimeUnit.SECONDS));
            awaitClose(1, 45000);
            assertFalse(calls().get(1).path("released").asBoolean());
            control("/release");
            success(
                    invoke(
                            job,
                            true,
                            () ->
                                    engine.restoreJob(
                                            TRANSCRIPTS, job, settings.toArray(new String[0])),
                            120));
            assertRows(
                    Arrays.asList(
                            childRow("call_transcriptions", 701, 101, START),
                            childRow("call_transcriptions", 702, 102, START + 1)));
            assertEquals(
                    Arrays.asList(
                            "/v1/calls",
                            "/v1/calls/101/transcription",
                            "/v1/calls",
                            "/v1/calls/101/transcription",
                            "/v1/calls/102/transcription"),
                    paths());
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    /**
     * Requires later ordinary checkpoints while a decoded page remains partial, then restores each
     * true savepoint once. The normal50-row control is independent of the fresh changed-
     * unaccepted-tail family.
     */
    @Test
    void restoresWithinTheSamePageWithoutDuplicatingRows() throws Exception {
        select("long-page");
        String job = nextJob();
        List<String> slow =
                arguments(ORIGIN, password, START, START + 60, 0, 50, 5, 60000, 65536, 1);
        List<String> fast =
                arguments(ORIGIN, password, START, START + 60, 0, 50, 5, 60000, 65536, 100000);
        Future<Container.ExecResult> running = submit(CALLS, job, slow);
        try (Cleanup cleanup = new Cleanup(job)) {
            await().atMost(40, TimeUnit.SECONDS).until(() -> rows().size() >= 4);
            long baseline = completedCheckpoints(job);
            await().atMost(12, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertTrue(completedCheckpoints(job) >= baseline + 2);
                                assertTrue(
                                        rows().size() < 20,
                                        "Checkpoint progress missed the partial page");
                            });
            success(invoke(job, false, () -> engine.savepointJob(job), 30));
            awaitSavepointDone(job);
            success(running.get(60, TimeUnit.SECONDS));
            int committed = rows().size();
            assertTrue(
                    committed > 0 && committed < 50,
                    "Savepoint did not cut inside a response page");
            success(
                    invoke(
                            job,
                            true,
                            () -> engine.restoreJob(CALLS, job, fast.toArray(new String[0])),
                            120));
            assertRows(callRows(101, 151));
            assertEquals(Arrays.asList("1", "1"), valuesFor("/v1/calls", "page"));
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }

        // This family owns a fresh true SAVEPOINT and restores that same ID exactly once.
        select("surrogate-tail");
        String opaque = nextJob();
        Future<Container.ExecResult> opaqueRun = submit(CALLS, opaque, slow);
        try (Cleanup cleanup = new Cleanup(opaque)) {
            await().atMost(20, TimeUnit.SECONDS).until(() -> rows().size() >= 4);
            long baseline = completedCheckpoints(opaque);
            await().atMost(12, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertTrue(completedCheckpoints(opaque) >= baseline + 2);
                                assertTrue(
                                        rows().size() < 20,
                                        "Checkpoint progress missed the opaque partial page");
                            });
            success(invoke(opaque, false, () -> engine.savepointJob(opaque), 30));
            awaitSavepointDone(opaque);
            success(opaqueRun.get(60, TimeUnit.SECONDS));
            List<String> prefix = rows();
            assertTrue(!prefix.isEmpty() && prefix.size() < 20);
            assertEquals(Collections.singletonList("1"), valuesFor("/v1/calls", "page"));
            control("/surrogate-changed");
            int mark = engine.getServerLogs().length();
            failure(
                    invoke(
                            opaque,
                            true,
                            () -> engine.restoreJob(CALLS, opaque, fast.toArray(new String[0])),
                            120),
                    mark,
                    "saved page changed while resuming");
            assertEquals(prefix, rows());
            assertEquals(Arrays.asList("1", "1"), valuesFor("/v1/calls", "page"));
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    @Test
    void restoresAnAlreadyFinishedSourceWithoutAnotherRequest() throws Exception {
        select("catalog");
        String job = nextJob();
        List<String> slow =
                arguments(ORIGIN, password, START, START + 4, 0, 2, 5, 60000, 65536, 24);
        List<String> fast =
                arguments(ORIGIN, password, START, START + 4, 0, 2, 5, 60000, 65536, 100000);
        Future<Container.ExecResult> running = submit(TERMINAL, job, slow);
        try (Cleanup cleanup = new Cleanup(job)) {
            await().atMost(40, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertRows(Collections.singletonList(row("company", 200)));
                                assertEquals("RUNNING", engine.getJobStatus(job));
                                assertTrue(engine.completedPipeline(job));
                            });
            success(invoke(job, false, () -> engine.savepointJob(job), 30));
            success(running.get(60, TimeUnit.SECONDS));
            success(
                    invoke(
                            job,
                            true,
                            () -> engine.restoreJob(TERMINAL, job, fast.toArray(new String[0])),
                            120));
            assertEquals(Collections.singletonList("/v1/company"), paths());
            assertRows(Collections.singletonList(row("company", 200)));
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    private static void generateCertificate() throws Exception {
        Path store = temporary.resolve("tls.p12");
        Process process =
                new ProcessBuilder(
                                Paths.get(System.getProperty("java.home"), "bin", "keytool")
                                        .toString(),
                                "-genkeypair",
                                "-noprompt",
                                "-alias",
                                "provider",
                                "-keyalg",
                                "RSA",
                                "-keysize",
                                "2048",
                                "-validity",
                                "2",
                                "-dname",
                                "CN=" + HOST,
                                "-ext",
                                "SAN=dns:" + HOST + ",dns:redirect.aircall.test",
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                TRUST_PASSWORD)
                        .redirectErrorStream(true)
                        .redirectOutput(temporary.resolve("keytool.log").toFile())
                        .start();
        if (!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("Fixture certificate command timed out");
        }
        assertEquals(0, process.exitValue());
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream source = Files.newInputStream(store)) {
            keys.load(source, TRUST_PASSWORD.toCharArray());
        }
        Certificate server = keys.getCertificate("provider");
        pem("CERTIFICATE", server.getEncoded(), temporary.resolve("provider.crt"));
        pem(
                "PRIVATE KEY",
                keys.getKey("provider", TRUST_PASSWORD.toCharArray()).getEncoded(),
                temporary.resolve("provider.key"));
        KeyStore trust = KeyStore.getInstance("JKS");
        trust.load(null, null);
        trust.setCertificateEntry("provider", server);
        try (OutputStream sink = Files.newOutputStream(temporary.resolve("trust.jks"))) {
            trust.store(sink, TRUST_PASSWORD.toCharArray());
        }
    }

    private static void pem(String type, byte[] bytes, Path target) throws Exception {
        String data = Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(bytes);
        Files.writeString(
                target, "-----BEGIN " + type + "-----\n" + data + "\n-----END " + type + "-----\n");
    }

    private List<String> defaults() {
        return arguments(ORIGIN, password, START, START + 4, 0, 2, 5, 8000, 65536, 100000);
    }

    /**
     * Reuses the existing packaged calls fixture with only the selected resource changed. Hidden V1
     * user discovery and the V2 child route therefore run through the real source traversal.
     */
    private List<String> userNumberArguments() {
        return defaults().stream()
                .map(
                        value ->
                                value.startsWith("fixture_resource=")
                                        ? "fixture_resource=user_numbers"
                                        : value)
                .collect(Collectors.toList());
    }

    private List<String> arguments(
            String origin,
            String token,
            long from,
            long to,
            int lookback,
            int size,
            int pages,
            int deadline,
            int bytes,
            int rate) {
        return Arrays.asList(
                "fixture_origin=" + origin,
                "fixture_user=" + username,
                "fixture_password=" + token,
                "fixture_start=" + Instant.ofEpochSecond(from),
                "fixture_end=" + Instant.ofEpochSecond(to),
                "fixture_overlap=" + lookback,
                "fixture_size=" + size,
                "fixture_max_pages=" + pages,
                "fixture_deadline=" + deadline,
                "fixture_bytes=" + bytes,
                "fixture_rate=" + rate,
                "fixture_resource=calls");
    }

    private void rejected(
            String config, String mode, String message, int expectedCalls, int timeout, int bytes)
            throws Exception {
        select(mode);
        int mark = engine.getServerLogs().length();
        failure(
                run(
                        config,
                        arguments(
                                ORIGIN, password, START, START + 4, 0, 2, 5, timeout, bytes,
                                100000)),
                mark,
                message);
        assertEquals(expectedCalls, calls().size());
    }

    private void failure(Container.ExecResult result, int mark, String message) {
        assertNotEquals(0, result.getExitCode());
        String logs =
                engine.getServerLogs().substring(mark) + result.getStdout() + result.getStderr();
        assertTrue(logs.contains(message), "Expected a sanitized failure containing " + message);
        privateLogs(logs);
    }

    private void privateLogs(String logs) {
        String encoded =
                Base64.getEncoder()
                        .encodeToString(
                                (username + ":" + password).getBytes(StandardCharsets.US_ASCII));
        assertFalse(
                logs.contains(username)
                        || logs.contains(password)
                        || logs.contains(encoded)
                        || logs.contains(PRIVATE)
                        || logs.contains("opaque+/=value"),
                "Provider data or credentials leaked");
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode());
    }

    /**
     * Owns the generated job before its native synchronous call can admit work. Cleanup observes
     * that exact generation even when the result wait fails before the caller receives a result.
     */
    private Container.ExecResult run(String config, List<String> args) throws Exception {
        String job = nextJob();
        try (Cleanup cleanup = new Cleanup(false, job)) {
            return invoke(
                    job,
                    true,
                    () -> engine.executeJob(config, job, args.toArray(new String[0])),
                    120);
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    private static String nextJob() {
        return Long.toString(IDS.incrementAndGet());
    }

    /**
     * Registers each execution generation before scheduling. Existing asynchronous callers retain
     * their raw Future and original observation windows, independently of cleanup's exit latch.
     */
    private Future<Container.ExecResult> submit(String config, String job, List<String> args)
            throws Exception {
        return schedule(
                job, true, () -> engine.executeJob(config, job, args.toArray(new String[0])));
    }

    /**
     * Bounds formerly synchronous native CLI calls without replacing their result assertions. A
     * failed result wait remains sticky even when cleanup later observes an old terminal state.
     */
    private Container.ExecResult invoke(
            String job, boolean generation, Callable<Container.ExecResult> task, long seconds)
            throws Exception {
        try {
            return schedule(job, generation, task).get(seconds, TimeUnit.SECONDS);
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause();
            unresolvedCleanup = cause;
            if (cause instanceof AssertionError) throw (AssertionError) cause;
            if (cause instanceof Exception) throw (Exception) cause;
            throw ex;
        } catch (Exception | AssertionError ex) {
            unresolvedCleanup = ex;
            throw ex;
        }
    }

    /**
     * Keeps controls alongside every retained generation, while only execute/restore replaces the
     * latest job owner. A completed result is not enough to replace an invocation still unwinding.
     */
    private OwnedExecution schedule(
            String job, boolean generation, Callable<Container.ExecResult> task) throws Exception {
        try {
            OwnedExecution previous = invocations.get(job);
            if (generation && previous != null && !previous.exited.await(5, TimeUnit.SECONDS)) {
                throw new IOException("Prior Aircall generation did not unwind: " + job);
            }
            OwnedExecution execution = new OwnedExecution(job, task);
            commands.add(execution);
            if (generation) invocations.put(job, execution);
            try {
                submissions.execute(execution);
            } catch (RuntimeException ex) {
                execution.cancel(false);
                throw ex;
            }
            return execution;
        } catch (Exception | AssertionError ex) {
            unresolvedCleanup = ex;
            throw ex;
        }
    }

    private void awaitHold(int index) {
        await().atMost(45, TimeUnit.SECONDS)
                .until(() -> calls().path(index).path("held").asBoolean());
    }

    private void awaitClose(int index, long limit) {
        await().atMost(15, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            long millis = calls().path(index).path("closed_ms").asLong(-1);
                            assertTrue(
                                    millis >= 0 && millis <= limit,
                                    "Provider did not observe the connection close");
                        });
    }

    private void awaitCheckpoint(String job) throws Exception {
        long previous = completedCheckpoints(job);
        await().atMost(30, TimeUnit.SECONDS).until(() -> completedCheckpoints(job) > previous);
    }

    /**
     * Visits every owned job even after release, status or assertion failure. Each invocation is
     * joined independently, and later cleanup errors retain their cause/suppressed provenance.
     */
    private void cleanup(String... jobs) throws Exception {
        cleanup(true, jobs);
    }

    /**
     * A normally returned synchronous run must leave the peer's independent EOF oracle intact.
     * Active scopes, failed result waits and unfinished commands still release the peer first;
     * result completion is separate from the actual-exit latch required during settlement.
     */
    private void cleanup(boolean releasePeer, String... jobs) throws Exception {
        boolean release = releasePeer || unresolvedCleanup != null;
        for (OwnedExecution command : commands) {
            if (Arrays.asList(jobs).contains(command.job) && !command.isDone()) release = true;
        }
        Throwable failure = null;
        if (release) {
            try {
                control("/release");
            } catch (Exception | AssertionError ex) {
                failure = ex;
            }
        }
        for (String job : jobs) {
            OwnedExecution execution = invocations.get(job);
            try (AutoCloseable join = () -> settleCommands(job)) {
                awaitTerminal(job, execution);
            } catch (Exception | AssertionError ex) {
                if (ex instanceof InterruptedException) recordCleanupInterrupt();
                if (failure == null) failure = ex;
                else failure.addSuppressed(ex);
            }
        }
        if (failure != null) unresolvedCleanup = failure;
        if (failure instanceof Error) throw (Error) failure;
        if (failure != null) throw (Exception) failure;
    }

    /**
     * Native job-info can temporarily contain only its job ID during submission. Missing state is
     * accepted twice only after invocation exit; every concrete nonterminal state is force-stopped.
     */
    private void awaitTerminal(String job, OwnedExecution execution) throws Exception {
        List<String> terminal = Arrays.asList("FINISHED", "FAILED", "CANCELED", "SAVEPOINT_DONE");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
        int absent = 0;
        boolean stopped = false;
        while (System.nanoTime() < deadline) {
            JsonNode info = engineRequest("GET", "/job-info/" + job, null);
            assertEquals(job, info.path("jobId").asText(), "Mismatched Aircall job status");
            String status = info.path("jobStatus").asText();
            boolean exited = execution == null || execution.exited.getCount() == 0;
            if (terminal.contains(status)) {
                if (exited) return;
                // An old terminal generation cannot settle a still-admitting same-ID invocation.
                absent = 0;
                stopped = false;
            } else if (status.isEmpty() || "UNKNOWABLE".equals(status)) {
                if (exited && ++absent >= 2) return;
                if (!exited) absent = 0;
                stopped = false;
            } else {
                absent = 0;
                if (!stopped) {
                    byte[] body =
                            JSON.writeValueAsBytes(
                                    JSON.createObjectNode()
                                            .put("jobId", job)
                                            .put("force", true)
                                            .put("isStopWithSavePoint", false));
                    JsonNode ack = engineRequest("POST", "/stop-job", body);
                    assertEquals(job, ack.path("jobId").asText(), "Mismatched Aircall force-stop");
                    stopped = true;
                }
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
        throw new IOException("Aircall job did not reach a terminal state: " + job);
    }

    /**
     * Settles every command associated with this job, including old generations and controls. One
     * failed result or exit join must not prevent attempts to join the other owned commands.
     */
    private void settleCommands(String job) throws Exception {
        Throwable failure = null;
        for (OwnedExecution command : commands) {
            if (!job.equals(command.job)) continue;
            try {
                settle(command);
            } catch (Exception | AssertionError ex) {
                if (failure == null) failure = ex;
                else failure.addSuppressed(ex);
            }
        }
        if (failure != null) unresolvedCleanup = failure;
        if (failure instanceof Error) throw (Error) failure;
        if (failure != null) throw (Exception) failure;
    }

    /**
     * A Future result alone is insufficient after cancel: wait independently for run-finally exit.
     * Stop/status failures still reach this bounded join, with cancellation only an unfinished
     * fallback.
     */
    private void settle(OwnedExecution execution) throws Exception {
        if (execution == null) return;
        try (AutoCloseable exited =
                () -> {
                    try {
                        if (!execution.exited.await(5, TimeUnit.SECONDS)) {
                            throw new IOException("Aircall invocation did not unwind");
                        }
                    } catch (InterruptedException ex) {
                        recordCleanupInterrupt();
                        throw ex;
                    }
                }) {
            try {
                execution.get(10, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                recordCleanupInterrupt();
                throw ex;
            } finally {
                if (!execution.isDone()) execution.cancel(true);
            }
        }
    }

    /**
     * Records interruption only at a direct current-thread owned cleanup wait or closer. A native
     * background command's ExecutionException cause is never treated as this thread's signal.
     */
    private void recordCleanupInterrupt() {
        cleanupInterruptedThread = Thread.currentThread();
    }

    /**
     * Runs after the caller's entire TWR has formed its final body/close aggregate. A recorded
     * interrupt beneath another primary is restored only after all that scope's cleanup; direct
     * InterruptedException propagation remains the primary signal without resetting the flag.
     */
    private void restoreCleanupInterrupt(Throwable failure) {
        Thread current = Thread.currentThread();
        if (cleanupInterruptedThread == current) {
            cleanupInterruptedThread = null;
            if (!(failure instanceof InterruptedException)) current.interrupt();
        }
    }

    /**
     * Uses the owning engine's REST origin with finite I/O, a captured disconnect watchdog and a
     * response cap. Native business CLI commands use separate owned invocations; this endpoint
     * never substitutes a status acknowledgment for an actual CLI exit.
     */
    private JsonNode engineRequest(String method, String path, byte[] body) throws Exception {
        HttpURLConnection client =
                (HttpURLConnection) engine.endpoint(path).openConnection(Proxy.NO_PROXY);
        client.setConnectTimeout(2000);
        client.setReadTimeout(2000);
        client.setInstanceFollowRedirects(false);
        client.setRequestMethod(method);
        client.setRequestProperty("Connection", "close");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        ScheduledFuture<?> abort = restDeadlines.schedule(client::disconnect, 2, TimeUnit.SECONDS);
        try {
            if (body != null) {
                client.setDoOutput(true);
                client.setRequestProperty("Content-Type", "application/json");
                client.setFixedLengthStreamingMode(body.length);
                try (OutputStream out = client.getOutputStream()) {
                    out.write(body);
                }
            }
            int status = client.getResponseCode();
            if (status != 200) throw new IOException("Aircall engine REST HTTP " + status);
            try (InputStream input = client.getInputStream()) {
                try {
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                    byte[] buffer = new byte[4096];
                    int count;
                    while ((count = input.read(buffer)) != -1) {
                        if (System.nanoTime() >= deadline || count > 1048576 - bytes.size()) {
                            throw new IOException("Aircall engine REST exceeded cleanup budget");
                        }
                        bytes.write(buffer, 0, count);
                    }
                    JsonNode result = JSON.readTree(bytes.toByteArray());
                    if (System.nanoTime() >= deadline || result == null || !result.isObject()) {
                        throw new IOException(
                                "Aircall engine REST returned an invalid cleanup response");
                    }
                    return result;
                } catch (Exception ex) {
                    client.disconnect();
                    throw ex;
                }
            }
        } finally {
            client.disconnect();
            abort.cancel(false);
        }
    }

    /**
     * Reads the native first-pipeline completed count through the owned finite transport. A count
     * is progress evidence; it is not a claim that a completed-point was stored as a savepoint.
     */
    private long completedCheckpoints(String job) throws Exception {
        JsonNode overview = engineRequest("GET", "/jobs/checkpoints/" + job, null);
        if (!job.equals(overview.path("jobId").asText())) {
            throw new IOException("Aircall checkpoint overview belongs to a different job");
        }
        return overview.path("pipelines").path(0).path("counts").path("completed").asLong();
    }

    /**
     * Waits for the native post-savepoint terminal status after a successful CLI response. The
     * asynchronous job-state publication must identify this exact family before its one restore.
     */
    private void awaitSavepointDone(String job) throws Exception {
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            JsonNode info = engineRequest("GET", "/job-info/" + job, null);
                            assertEquals(job, info.path("jobId").asText());
                            assertEquals("SAVEPOINT_DONE", info.path("jobStatus").asText());
                        });
    }

    private void select(String mode) throws Exception {
        if (unresolvedCleanup != null) {
            throw new IllegalStateException(
                    "Prior Aircall cleanup did not prove remote settlement", unresolvedCleanup);
        }
        for (OwnedExecution execution : commands) {
            if (execution.exited.getCount() != 0) {
                IllegalStateException failure =
                        new IllegalStateException("A prior Aircall invocation is still active");
                unresolvedCleanup = failure;
                throw failure;
            }
        }
        control("/select?mode=" + mode);
        try (Connection sql = sql();
                Statement statement = sql.createStatement()) {
            statement.execute("TRUNCATE TABLE aircall_rows");
        }
    }

    private List<String> paths() throws Exception {
        List<String> paths = new ArrayList<>();
        for (JsonNode call : calls()) {
            paths.add(call.path("path").asText());
        }
        return paths;
    }

    private List<String> valuesFor(String path, String parameter) throws Exception {
        List<String> found = new ArrayList<>();
        for (JsonNode observed : calls()) {
            if (path.equals(observed.path("path").asText())) {
                found.add(param(observed, parameter));
            }
        }
        return found;
    }

    private static String param(JsonNode observed, String parameter) {
        return observed.path("q").path(parameter).path(0).asText("");
    }

    private JsonNode calls() throws Exception {
        return control("/calls");
    }

    private JsonNode control(String path) throws Exception {
        return get(new URL("http", fixture.getHost(), fixture.getMappedPort(8080), path));
    }

    private static JsonNode get(URL address) throws Exception {
        HttpURLConnection connection = (HttpURLConnection) address.openConnection();
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        try (InputStream data = connection.getInputStream()) {
            return JSON.readTree(data);
        } finally {
            connection.disconnect();
        }
    }

    private Connection sql() throws Exception {
        return DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    private List<String> rows() throws Exception {
        List<String> data = new ArrayList<>();
        try (Connection sql = sql();
                Statement statement = sql.createStatement();
                ResultSet result =
                        statement.executeQuery(
                                "SELECT resource, id, parent_id, call_started_at, record FROM aircall_rows")) {
            while (result.next()) {
                data.add(
                        result.getString(1)
                                + "|"
                                + result.getString(2)
                                + "|"
                                + result.getString(3)
                                + "|"
                                + result.getString(4)
                                + "|"
                                + result.getString(5));
            }
        }
        Collections.sort(data);
        return data;
    }

    private void assertRows(List<String> expected) throws Exception {
        List<String> ordered = new ArrayList<>(expected);
        Collections.sort(ordered);
        assertEquals(ordered, rows());
    }

    private static List<String> callRows(int first, int end) {
        return IntStream.range(first, end)
                .mapToObj(id -> call(id, START + id - 101))
                .collect(Collectors.toList());
    }

    private static String call(int id, long started) {
        return row("calls", id, null, started);
    }

    private static String row(String resource, int id) {
        return row(resource, id, null, null);
    }

    private static String childRow(String resource, int id, int parent, Long started) {
        return row(resource, id, parent, started);
    }

    private static String row(String resource, int id, Integer parent, Long started) {
        String key = "webhooks".equals(resource) ? "webhook_id" : "id";
        String identifier =
                "contacts".equals(resource) && id == 210 ? LARGE_ID : Integer.toString(id);
        StringBuilder result =
                new StringBuilder("{\"")
                        .append(key)
                        .append("\":")
                        .append(identifier)
                        .append(",\"name\":\"café 雪\"");
        if ("calls".equals(resource)) {
            result.append(",\"started_at\":")
                    .append(started)
                    .append(",\"recording\":\"")
                    .append(TRAP)
                    .append("\"");
        } else if ("conversations".equals(resource)) {
            String epoch = Instant.ofEpochSecond(START + id - 501).toString();
            result.append(",\"last_engagement_at\":\"")
                    .append(epoch.replace("Z", ".500Z"))
                    .append("\"");
        }
        result.append(
                ",\"nested\":{\"nullable\":null,\"values\":[true,17,1234567890123456789.123456789012345678900]}");
        if ("call_playbook_results".equals(resource)) {
            result.append(",\"call_id\":").append(parent);
        }
        return resource
                + "|"
                + identifier
                + "|"
                + parent
                + "|"
                + started
                + "|"
                + result.append('}');
    }

    /**
     * Scenario scopes use TWR so an assertion retains stop/join errors as suppressed failures. This
     * wrapper owns only the requested jobs and never creates a second execution.
     */
    private final class Cleanup implements AutoCloseable {
        private final boolean releasePeer;
        private final String[] jobs;

        private Cleanup(String... jobs) {
            this(true, jobs);
        }

        private Cleanup(boolean releasePeer, String... jobs) {
            this.releasePeer = releasePeer;
            this.jobs = jobs.clone();
        }
        /**
         * Runs cleanup as a resource close so Java retains any existing scenario failure as the
         * primary exception and attaches the owned stop/join failure instead of replacing it.
         */
        @Override
        public void close() throws Exception {
            cleanup(releasePeer, jobs);
        }
    }

    /**
     * Tracks raw callable exit separately from Future cancellation. A canceled task that never
     * entered run cannot call the native engine; a running task must reach its finally signal.
     */
    private static final class OwnedExecution extends FutureTask<Container.ExecResult> {
        private final String job;
        private final AtomicBoolean started = new AtomicBoolean();
        private final CountDownLatch exited = new CountDownLatch(1);

        private OwnedExecution(String job, Callable<Container.ExecResult> task) {
            super(task);
            this.job = job;
        }
        /**
         * Marks entry before the native FutureTask guard and signals actual callable unwind in
         * finally. A racing pre-run cancellation prevents the native callable from being invoked.
         */
        @Override
        public void run() {
            started.set(true);
            try {
                super.run();
            } finally {
                exited.countDown();
            }
        }
        /**
         * Settles a task canceled before run without pretending that a running callable exited.
         * Native FutureTask state prevents that canceled task from invoking its callable later.
         */
        @Override
        protected void done() {
            if (!started.get()) exited.countDown();
        }
    }

    /**
     * Exposes only the owned engine origin and the existing terminal-pipeline observation. A
     * completed-point is an acknowledged terminal event, not proof of savepoint storage or a
     * shared-engine gate fix.
     */
    private static class Engine extends SeaTunnelContainer {
        boolean completedPipeline(String job) throws Exception {
            URL rest =
                    new URL(
                            "http",
                            server.getHost(),
                            server.getMappedPort(8080),
                            "/jobs/checkpoints/" + job);
            for (JsonNode item : get(rest).path("pipelines")) {
                if ("completed-point"
                        .equals(item.path("latestCompleted").path("checkpointType").asText())) {
                    return true;
                }
            }
            return false;
        }

        private URL endpoint(String path) throws Exception {
            return new URL("http", server.getHost(), server.getMappedPort(8080), path);
        }
    }
}
