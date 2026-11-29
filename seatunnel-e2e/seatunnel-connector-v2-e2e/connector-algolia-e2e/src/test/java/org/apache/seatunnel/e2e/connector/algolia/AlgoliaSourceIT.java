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
package org.apache.seatunnel.e2e.connector.algolia;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises the packaged Algolia source, exact JDBC outputs, and failure and savepoint boundaries
 * on Zeta.
 */
class AlgoliaSourceIT extends TestSuiteBase {
    private static final String HOST = "tenant.algolia.test";
    private static final String ORIGIN = "https://" + HOST + ":8443";
    private static final String TRUST_PASSWORD = "fixture-trust";
    private static final String PRIVATE = "algolia-fixture-private-query-header";
    private static final String ROOT = "/1/indexes";
    private static final String LOG_ROUTE = "/1/logs";
    private static final String LANG_ROUTE = "/1/dictionaries/*/languages";
    private static final String INDEX = "shops é+";
    private static final String ENCODED_QUERY = ROOT + "/shops%20%C3%A9%2B/query";
    private static final String ENCODED_SETTINGS = ROOT + "/shops%20%C3%A9%2B/settings";
    private static final String START = "2026-11-27T00:00:00Z";
    private static final String END = "2026-11-27T00:05:00Z";
    private static final String MILLIS = "2026-11-27T00:00:00.125Z";
    private static final String QUERY =
            "query=caf%C3%A9+calme&filters=price%3E10&hitsPerPage=2&getRankingInfo=1";
    private static final String CATALOG = "/algolia_catalog.conf";
    private static final String INDICES = "/algolia_indices.conf";
    private static final String LOGS = "/algolia_logs.conf";
    private static final String QUERY_JOB = "/algolia_query.conf";
    private static final String LANGS = "/algolia_languages.conf";
    private static final String TERMINAL = "/algolia_terminal.conf";
    private static final String THROTTLED = "/algolia_throttled.conf";
    private static final AtomicLong IDS = new AtomicLong(System.currentTimeMillis());
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir private static Path temporary;

    private final String applicationId = "APP123";
    private final String token = UUID.randomUUID().toString();
    private GenericContainer<?> fixture;
    private PostgreSQLContainer<?> postgres;
    private Engine engine;
    private final List<Command> pendingCommands = new CopyOnWriteArrayList<>();
    private final ExecutorService commands =
            Executors.newCachedThreadPool(
                    task -> {
                        Thread thread = new Thread(task, "algolia-test-command");
                        thread.setDaemon(true);
                        return thread;
                    });
    private volatile boolean cleanupUnproven;

    @BeforeAll
    void startFixtures() throws Exception {
        try {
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
                            .withNetworkAliases(HOST, "wrong.algolia.test", "redirect.algolia.test")
                            .withExposedPorts(8080)
                            .withEnv("FIXTURE_APP", applicationId)
                            .withEnv("FIXTURE_TOKEN", token)
                            .withCopyFileToContainer(
                                    MountableFile.forClasspathResource("algolia_fixture.py"),
                                    "/provider.py")
                            .withCopyFileToContainer(
                                    MountableFile.forHostPath(temporary.resolve("provider.crt")),
                                    "/algolia-cert.pem")
                            .withCopyFileToContainer(
                                    MountableFile.forHostPath(temporary.resolve("provider.key")),
                                    "/algolia-key.pem")
                            .withCommand("python", "/provider.py")
                            .waitingFor(Wait.forHttp("/ready").forPort(8080));
            fixture.start();

            postgres =
                    new PostgreSQLContainer<>(DockerImageName.parse("postgres:14-alpine"))
                            .withNetwork(NETWORK)
                            .withNetworkAliases("algolia-db")
                            .withDatabaseName("test")
                            .withUsername("test")
                            .withPassword("test");
            postgres.start();
            try (Connection sql = sql();
                    Statement query = sql.createStatement()) {
                query.execute(
                        "CREATE TABLE algolia_rows (resource TEXT, id TEXT, parent_id TEXT, record TEXT)");
            }
            Path jdbc = DependencyJar.of(Driver.class).path();
            engine =
                    new Engine(this) {
                        @Override
                        protected void executeExtraCommands(GenericContainer<?> container) {
                            container.withCopyFileToContainer(
                                    MountableFile.forHostPath(temporary.resolve("trust.jks")),
                                    "/tmp/algolia.jks");
                            container.withCopyFileToContainer(
                                    MountableFile.forHostPath(loggers),
                                    "/tmp/algolia-log.properties");
                            container.withCopyFileToContainer(
                                    MountableFile.forHostPath(jdbc),
                                    "/tmp/seatunnel/plugins/Jdbc/lib/postgresql.jar");
                        }

                        @Override
                        protected String getJavaToolOptions() {
                            return "-Djavax.net.ssl.trustStore=/tmp/algolia.jks -Djavax.net.ssl.trustStorePassword="
                                    + TRUST_PASSWORD
                                    + " -Dlog4j2.configurationFile=/tmp/algolia-log.properties";
                        }
                    };
            engine.startUp();
        } catch (Exception | AssertionError primary) {
            try {
                shutdownFixtures();
            } catch (Exception | AssertionError cleanup) {
                primary.addSuppressed(cleanup);
            }
            restoreSuppressedInterrupt(primary);
            throw primary;
        }
    }

    @AfterAll
    void shutdownFixtures() throws Exception {
        // Defer an existing caller signal while this final owner attempts every remaining join.
        boolean interrupted = Thread.interrupted();
        Throwable failure = null;
        try {
            List<String> jobs =
                    pendingCommands.stream()
                            .map(command -> command.job)
                            .distinct()
                            .collect(Collectors.toList());
            failure = append(failure, new JobScope(true, jobs.toArray(new String[0])).cleanup());
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        for (AutoCloseable owner :
                Arrays.<AutoCloseable>asList(
                        () -> {
                            if (engine != null) {
                                engine.tearDown();
                            }
                        },
                        () -> {
                            if (fixture != null) {
                                fixture.stop();
                            }
                        },
                        () -> {
                            if (postgres != null) {
                                postgres.stop();
                            }
                        })) {
            try {
                owner.close();
            } catch (Exception | AssertionError error) {
                failure = append(failure, error);
            }
        }
        try {
            commands.shutdownNow();
            assertTrue(
                    commands.awaitTermination(30, TimeUnit.SECONDS),
                    "Owned command executor did not exit");
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        rethrow(failure);
    }

    @Test
    void exportsAllFiveResourcesWithExactQueriesAndIndependentParentDiscovery() throws Exception {
        select("all");
        success(run(CATALOG, defaults()));
        List<String> expected = new ArrayList<>();
        expected.add(index(INDEX, START));
        expected.add(index("new", MILLIS));
        expected.add(index("tie", START));
        expected.add(languages(false));
        expected.addAll(windowLogs());
        expected.addAll(hits(INDEX, 1, 4));
        List<String> rest = Arrays.asList("archive", "new", "cutoff", "tie");
        for (int i = 0; i < rest.size(); i++) {
            expected.add(hit(rest.get(i), 10 + i));
            expected.add(settingsRow(rest.get(i)));
        }
        expected.add(settingsRow(INDEX));
        assertRows(expected);
        assertEquals(Arrays.asList("0", "1", "2"), valuesFor(ROOT, "page"));
        assertEquals(Arrays.asList("0", "2", "4"), valuesFor(LOG_ROUTE, "offset"));
        assertEquals(Arrays.asList("0", "1"), valuesFor(ENCODED_QUERY, "page"));
        assertTrue(paths().contains(ENCODED_SETTINGS));
        assertEquals(Arrays.asList(QUERY + "&page=0", QUERY + "&page=1"), sentForms(ENCODED_QUERY));
        for (JsonNode request : calls()) {
            assertTrue(request.path("auth").asBoolean());
            if ("POST".equals(request.path("kind").asText())) {
                assertTrue(request.path("path").asText().endsWith("/query"));
            }
        }
    }

    @Test
    void preservesBothEmptyAndPopulatedLanguageMaps() throws Exception {
        select("empty-languages");
        success(run(LANGS, defaults()));
        assertRows(Collections.singletonList(languages(true)));
        assertEquals(Collections.singletonList(LANG_ROUTE), paths());
        select("all");
        success(run(LANGS, defaults()));
        assertRows(Collections.singletonList(languages(false)));
    }

    @Test
    void distinguishesFullSearchFromOnePageOrOffsetWindow() throws Exception {
        select("explicit-page");
        String requestedPage = "getRankingInfo=1&hitsPerPage=2&page=4&query=caf%C3%A9";
        success(
                run(
                        QUERY_JOB,
                        settings(ORIGIN, token, requestedPage, 2, 2, 10, 10000, 65536, 100000)));
        assertRows(Collections.singletonList(hit(INDEX, 44)));
        assertEquals(Collections.singletonList(requestedPage), sentForms(ENCODED_QUERY));
        select("explicit-offset");
        String requestedOffset = "offset=5&length=2&query=caf%C3%A9";
        success(
                run(
                        QUERY_JOB,
                        settings(ORIGIN, token, requestedOffset, 2, 2, 10, 10000, 65536, 100000)));
        assertRows(Collections.singletonList(hit(INDEX, 95)));
        assertEquals(Collections.singletonList(requestedOffset), sentForms(ENCODED_QUERY));

        for (String invalid :
                Arrays.asList("page=0&offset=1", "hitsPerPage=2&%70age=0&page=1", "length=2")) {
            select("all");
            int mark = engine.getServerLogs().length();
            failure(
                    run(
                            QUERY_JOB,
                            settings(ORIGIN, token, invalid, 2, 2, 10, 10000, 65536, 100000)),
                    mark,
                    "search_query has invalid or conflicting");
            assertTrue(calls().isEmpty());
        }
    }

    @Test
    void failsCompleteSearchOnReportedCapsApproximationOrBadContinuation() throws Exception {
        rejected(QUERY_JOB, "cap", "search results exceed accessible pagination", 2);
        rejected(QUERY_JOB, "approximate", "search hit count is approximate", 2);
        rejected(QUERY_JOB, "wrong-page", "search pagination metadata differs", 2);

        select("final-clipped");
        int mark = engine.getServerLogs().length();
        failure(run(QUERY_JOB, defaults()), mark, "search results exceed accessible pagination");
        assertEquals(Arrays.asList("0", "1", "2"), valuesFor(ENCODED_QUERY, "page"));
        assertRows(hits(INDEX, 1, 5));

        select("search-repeat");
        mark = engine.getServerLogs().length();
        failure(run(QUERY_JOB, defaults()), mark, "pagination repeated a record identity");
        assertRows(hits(INDEX, 1, 3));

        select("zero-hits");
        success(run(QUERY_JOB, defaults()));
        assertRows(Collections.emptyList());
        assertEquals(Arrays.asList(ROOT, ENCODED_QUERY), paths());
    }

    @Test
    void followsAnnouncedIndexPagesAndDetectsRepeatedOrExcessivePages() throws Exception {
        select("empty-index-middle");
        success(run(INDICES, defaults()));
        assertRows(Arrays.asList(index(INDEX, START), index("new", MILLIS)));
        assertEquals(Arrays.asList("0", "1", "2"), valuesFor(ROOT, "page"));

        select("repeat-indices");
        int mark = engine.getServerLogs().length();
        failure(run(INDICES, defaults()), mark, "repeated index page");
        assertRows(Arrays.asList(index(INDEX, START), index("new", MILLIS)));

        select("all");
        mark = engine.getServerLogs().length();
        failure(
                run(INDICES, settings(ORIGIN, token, QUERY, 2, 2, 1, 10000, 65536, 100000)),
                mark,
                "index enumeration exceeds max_pages");
        assertRows(Collections.emptyList());

        select("zero-indices");
        success(run(INDICES, defaults()));
        assertRows(Collections.emptyList());
    }

    @Test
    void readsTheBoundedLogHorizonAndDetectsShiftedOffsets() throws Exception {
        select("retention");
        success(run(LOGS, settings(ORIGIN, token, QUERY, 2, 400, 10, 10000, 1048576, 100000)));
        List<String> retained =
                IntStream.range(0, 1000)
                        .mapToObj(i -> log(String.format(Locale.ROOT, "retained-%04d", i), START))
                        .collect(Collectors.toList());
        assertRows(retained);
        assertEquals(Arrays.asList("0", "400", "800"), valuesFor(LOG_ROUTE, "offset"));
        assertEquals(Arrays.asList("400", "400", "200"), valuesFor(LOG_ROUTE, "length"));

        select("repeat-logs");
        int mark = engine.getServerLogs().length();
        failure(run(LOGS, defaults()), mark, "pagination repeated a record identity");
        assertRows(Collections.singletonList(log("log-millis", MILLIS)));
    }

    @Test
    void confinesCredentialsAndKeepsProviderFailuresOutOfTheDiagnostics() throws Exception {
        rejected(LOGS, "denied", "logs: HTTP 403", 1);
        rejected(INDICES, "redirect", "indices: HTTP 302", 1);
        rejected(LANGS, "oversize", "response exceeds max_response_bytes", 1);
        rejected(INDICES, "bad-json", "invalid JSON response", 1);

        select("all");
        int mark = engine.getServerLogs().length();
        String wrong = UUID.randomUUID().toString();
        Container.ExecResult bad =
                run(INDICES, settings(ORIGIN, wrong, QUERY, 2, 2, 10, 10000, 65536, 100000));
        failure(bad, mark, "indices: HTTP 401");
        assertFalse(
                (engine.getServerLogs().substring(mark) + bad.getStdout() + bad.getStderr())
                        .contains(wrong));
        assertFalse(calls().get(0).path("auth").asBoolean());

        select("all");
        mark = engine.getServerLogs().length();
        failure(
                run(
                        INDICES,
                        settings(
                                "https://wrong.algolia.test:8443",
                                token,
                                QUERY,
                                2,
                                2,
                                10,
                                10000,
                                65536,
                                100000)),
                mark,
                "TLS peer verification");
        assertTrue(calls().isEmpty());
        assertRows(Collections.emptyList());
    }

    @Test
    void honorsRetryAfterAndBoundsAttemptsAndElapsedTime() throws Exception {
        select("retry");
        success(run(LANGS, defaults()));
        assertRows(Collections.singletonList(languages(false)));
        JsonNode wire = calls();
        assertEquals(3, wire.size());
        assertTrue(
                wire.get(1).path("start_ms").asLong() - wire.get(0).path("start_ms").asLong()
                        >= 950);
        rejected(INDICES, "busy", "HTTP 503 after 3 attempts", 3);
        rejected(INDICES, "long-wait", "retry delay exceeds the remaining deadline", 1);
    }

    @Test
    void closesStalledAndTricklingResponsesAndAnEngineCancellation() throws Exception {
        for (String mode : Arrays.asList("stall", "trickle")) {
            select(mode);
            int mark = engine.getServerLogs().length();
            failure(
                    run(INDICES, settings(ORIGIN, token, QUERY, 2, 2, 10, 2700, 65536, 100000)),
                    mark,
                    "page deadline exceeded");
            awaitClose(0, 10000);
            assertRows(Collections.emptyList());
        }
        select("cancel");
        String job = nextJob();
        try (JobScope ignored = scope(job)) {
            CompletableFuture<Container.ExecResult> running =
                    submit(INDICES, job, recovery(QUERY, 2, 100000));

            awaitHold(0);
            awaitCheckpoint(job);
            success(engine.cancelJob(job));
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> "CANCELED".equals(engine.getJobStatus(job)));
            running.get(45, TimeUnit.SECONDS);
            awaitClose(0, 45000);
            assertRows(Collections.emptyList());
        }
    }

    @Test
    void restoresAnEarlyCheckpointWithNoRowsEmitted() throws Exception {
        select("hold-first");
        String job = nextJob();
        List<String> options = recovery(QUERY, 2, 100000);
        try (JobScope ignored = scope(job)) {
            CompletableFuture<Container.ExecResult> running = submit(INDICES, job, options);

            awaitHold(0);
            awaitCheckpoint(job);
            assertRows(Collections.emptyList());
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            awaitClose(0, 45000);
            control("/release");
            success(engine.restoreJob(INDICES, job, options.toArray(new String[0])));
            assertRows(Collections.singletonList(index(INDEX, START)));
            assertEquals(Arrays.asList("0", "0"), valuesFor(ROOT, "page"));
        }
    }

    @Test
    void restoresAQueryPageAndRejectsChangedParametersBeforeFetching() throws Exception {
        select("hold-query");
        String job = nextJob();
        String changed = nextJob();
        List<String> options = recovery(QUERY, 2, 100000);
        try (JobScope ignored = scope(job, changed)) {
            CompletableFuture<Container.ExecResult> running = submit(QUERY_JOB, job, options);

            awaitHold(2);
            await().atMost(25, TimeUnit.SECONDS).untilAsserted(() -> assertRows(hits(INDEX, 1, 3)));
            awaitCheckpoint(job);
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            awaitClose(2, 45000);
            int mark = engine.getServerLogs().length();
            failure(
                    engine.restoreJobWithCheckpoint(
                            QUERY_JOB, job, changed, recovery(QUERY + "&distinct=1", 2, 100000)),
                    mark,
                    "checkpoint does not match the configured source scope");
            assertEquals(3, calls().size());
            control("/release");
            success(engine.restoreJob(QUERY_JOB, job, options.toArray(new String[0])));
            assertRows(hits(INDEX, 1, 4));
            assertEquals(Arrays.asList("0", "1", "1"), valuesFor(ENCODED_QUERY, "page"));
            assertEquals(Arrays.asList("0", "0"), valuesFor(ROOT, "page"));
        }
    }

    @Test
    void restoresLogOffsetsWithEqualTimestamps() throws Exception {
        select("hold-logs");
        String job = nextJob();
        List<String> options = recovery(QUERY, 2, 100000);
        try (JobScope ignored = scope(job)) {
            CompletableFuture<Container.ExecResult> running = submit(LOGS, job, options);

            awaitHold(1);
            await().atMost(25, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> assertRows(Collections.singletonList(log("log-millis", MILLIS))));
            awaitCheckpoint(job);
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            awaitClose(1, 45000);
            control("/release");
            success(engine.restoreJob(LOGS, job, options.toArray(new String[0])));
            assertRows(windowLogs());
            assertEquals(Arrays.asList("0", "2", "2", "4"), valuesFor(LOG_ROUTE, "offset"));
        }
    }

    @Test
    void rejectsChangedMidPageContentsAndResumesExactRows() throws Exception {
        select("long-index");
        String job = nextJob();
        String changed = nextJob();
        List<String> fast = recovery(QUERY, 50, 100000);
        try (JobScope ignored = scope(job, changed)) {
            CompletableFuture<Container.ExecResult> running =
                    submit(INDICES, job, recovery(QUERY, 50, 2));

            await().atMost(40, TimeUnit.SECONDS).until(() -> rows().size() >= 4);
            // Ordinary COMPLETED is published after storage, unlike an ACKed completed-point.
            awaitOrdinary(job, -1, 50);
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            List<String> committed = rows();
            assertTrue(
                    committed.size() > 0 && committed.size() < 50,
                    "Savepoint must fall inside the page");
            control("/change?value=1");
            int mark = engine.getServerLogs().length();
            failure(
                    engine.restoreJobWithCheckpoint(INDICES, job, changed, fast),
                    mark,
                    "saved page has changed");
            assertRows(committed);
            control("/change?value=0");
            success(engine.restoreJob(INDICES, job, fast.toArray(new String[0])));
            assertRows(
                    IntStream.range(0, 50)
                            .mapToObj(
                                    i -> index(String.format(Locale.ROOT, "batch-%02d", i), START))
                            .collect(Collectors.toList()));
            assertEquals(Arrays.asList("0", "0", "0"), valuesFor(ROOT, "page"));
        }
    }

    @Test
    void restoresTheTerminalSourceWithoutRepeatingItsRequest() throws Exception {
        select("empty-languages");
        String job = nextJob();
        try (JobScope ignored = scope(job)) {
            CompletableFuture<Container.ExecResult> running =
                    submit(TERMINAL, job, recovery(QUERY, 2, 24));

            await().atMost(40, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertRows(Collections.singletonList(languages(true)));
                                assertEquals("RUNNING", engine.getJobStatus(job));
                                assertTrue(engine.completedPipeline(job));
                            });
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            success(
                    engine.restoreJob(
                            TERMINAL, job, recovery(QUERY, 2, 100000).toArray(new String[0])));
            assertRows(Collections.singletonList(languages(true)));
            assertEquals(Collections.singletonList(LANG_ROUTE), paths());
        }
    }

    /**
     * Ordinary checkpoints must complete between decoded rows before one real same-ID savepoint.
     *
     * <p>Fresh stable and changed-tail families never reuse a savepoint deleted by FINISHED.
     */
    @Test
    void checkpointsDecodedRowsAndRejectsAnExactCharacterTailChange() throws Exception {
        for (boolean changed : Arrays.asList(false, true)) {
            select(changed ? "checkpoint-surrogate" : "checkpoint-page");
            String job = nextJob();
            try (JobScope ignored = scope(job)) {
                CompletableFuture<Container.ExecResult> running =
                        submit(THROTTLED, job, recovery(QUERY, 64, 1));
                await().atMost(40, TimeUnit.SECONDS).until(() -> !rows().isEmpty());
                long baseline = awaitOrdinary(job, -1, 20);
                long first = awaitOrdinary(job, baseline, 20);
                awaitOrdinary(job, first, 20);
                success(engine.savepointJob(job));
                success(running.get(60, TimeUnit.SECONDS));
                await().atMost(30, TimeUnit.SECONDS)
                        .until(() -> "SAVEPOINT_DONE".equals(engine.getJobStatus(job)));
                List<String> prefix = rows();
                assertTrue(prefix.size() > 0 && prefix.size() < 20);
                assertRows(
                        IntStream.range(0, prefix.size())
                                .mapToObj(
                                        i ->
                                                index(
                                                        String.format(
                                                                Locale.ROOT, "checkpoint-%02d", i),
                                                        START))
                                .collect(Collectors.toList()));
                assertEquals(Collections.singletonList("0"), valuesFor(ROOT, "page"));
                if (changed) {
                    control("/change?value=1");
                    int mark = engine.getServerLogs().length();
                    failure(
                            engine.restoreJob(
                                    THROTTLED,
                                    job,
                                    recovery(QUERY, 64, 100000).toArray(new String[0])),
                            mark,
                            "saved page has changed");
                    assertRows(prefix);
                } else {
                    success(
                            engine.restoreJob(
                                    THROTTLED,
                                    job,
                                    recovery(QUERY, 64, 100000).toArray(new String[0])));
                    await().atMost(30, TimeUnit.SECONDS)
                            .until(() -> "FINISHED".equals(engine.getJobStatus(job)));
                    assertRows(
                            IntStream.range(0, 64)
                                    .mapToObj(
                                            i ->
                                                    index(
                                                            String.format(
                                                                    Locale.ROOT,
                                                                    "checkpoint-%02d",
                                                                    i),
                                                            START))
                                    .collect(Collectors.toList()));
                    assertEquals(64, rows().size());
                }
                assertEquals(Arrays.asList("0", "0"), valuesFor(ROOT, "page"));
            }
        }
    }

    /**
     * Real TLS pages preserve long unknown names and native number/encoding behavior with fresh
     * roots.
     *
     * <p>Modest compatibility inputs do not claim to measure heap or fail old factory retention.
     */
    @Test
    void preservesEncodedLongNameValuesAndRejectsMalformedUtf8() throws Exception {
        String key = String.join("", Collections.nCopies(2048, "k"));
        List<String> expected =
                Arrays.asList(
                        index("encoding-one", START)
                                        .substring(0, index("encoding-one", START).length() - 1)
                                + ",\""
                                + key
                                + "a\":{\"values\":[null,true,\"café 雪\"]},\"amount\":12.3400}",
                        index("encoding-two", START)
                                        .substring(0, index("encoding-two", START).length() - 1)
                                + ",\""
                                + key
                                + "b\":\"second\"}");
        for (String mode : Arrays.asList("encoding-utf8", "encoding-utf16")) {
            select(mode);
            success(run(INDICES, defaults()));
            assertRows(expected);
            assertEquals(Collections.singletonList(ROOT), paths());
        }
        select("encoding-invalid");
        int mark = engine.getServerLogs().length();
        failure(run(INDICES, defaults()), mark, "invalid JSON response");
        assertRows(Collections.emptyList());
        assertEquals(Collections.singletonList(ROOT), paths());
    }

    /**
     * Tracks the actual end of an owned blocking command separately from its observable result.
     *
     * <p>Sticky cancellation also applies before a queued command starts; no Future flag is exit
     * proof.
     */
    private static final class Command implements Runnable {
        private final String job;
        private final Callable<Container.ExecResult> action;
        private final CompletableFuture<Container.ExecResult> result = new CompletableFuture<>();
        private final CountDownLatch exited = new CountDownLatch(1);
        private volatile boolean cancelled;
        private volatile Thread executing;

        private Command(String job, Callable<Container.ExecResult> action) {
            this.job = job;
            this.action = action;
        }

        @Override
        public void run() {
            executing = Thread.currentThread();
            try {
                if (cancelled) {
                    throw new InterruptedException("Owned Algolia command cancelled before start");
                }
                result.complete(action.call());
            } catch (Exception | AssertionError error) {
                result.completeExceptionally(error);
            } finally {
                executing = null;
                exited.countDown();
            }
        }

        private void cancel() {
            cancelled = true;
            Thread thread = executing;
            if (thread != null) {
                thread.interrupt();
            }
        }

        private void neverStarted() {
            cancelled = true;
            result.completeExceptionally(new IllegalStateException("Owned command never started"));
            exited.countDown();
        }
    }

    /**
     * Releases provider gates, stops every owned job and verifies actual task exit before reset.
     *
     * <p>Try-with-resources preserves a primary assertion/exception; an unproven close poisons
     * resets.
     */
    private final class JobScope implements AutoCloseable {
        private final List<String> jobs;
        private final boolean releaseGates;

        private JobScope(boolean releaseGates, String... jobs) {
            this.jobs = Arrays.asList(jobs);
            this.releaseGates = releaseGates;
        }

        @Override
        public void close() throws Exception {
            boolean interrupted = Thread.interrupted();
            Throwable failure = cleanup();
            // This is the sole test resource; AfterAll instead consumes cleanup() before its joins.
            if (interrupted || cleanupInterrupted(failure)) {
                Thread.currentThread().interrupt();
            }
            rethrow(failure);
        }

        /**
         * Attempts all owned cleanup without signaling interruption before an outer owner joins.
         *
         * <p>AfterAll consumes this aggregate directly and signals only after its final executor
         * join.
         */
        private Throwable cleanup() {
            Throwable failure = null;
            List<Command> owned =
                    pendingCommands.stream()
                            .filter(command -> jobs.contains(command.job))
                            .collect(Collectors.toList());
            // A normally returned deadline probe must observe the client's close, not a test
            // release.
            // An unfinished command still releases its peer before cleanup waits or cancellation.
            if (fixture != null
                    && !owned.isEmpty()
                    && (releaseGates
                            || owned.stream().anyMatch(command -> !command.result.isDone()))) {
                try {
                    control("/release");
                } catch (Exception | AssertionError error) {
                    failure = error;
                }
            }
            for (String job : jobs) {
                try {
                    engine.ensureStopped(job);
                } catch (Exception | AssertionError error) {
                    failure = append(failure, error);
                }
            }

            for (Command command : owned) {
                if (command.exited.getCount() != 0) {
                    command.cancel();
                }
            }
            for (Command command : owned) {
                try {
                    assertTrue(
                            command.exited.await(30, TimeUnit.SECONDS),
                            "Owned command did not exit");
                } catch (Exception | AssertionError error) {
                    failure = append(failure, error);
                }
                try {
                    // Exit alone is not success: retain exceptional native CLI results as failures.
                    command.result.get(1, TimeUnit.SECONDS);
                } catch (Exception | AssertionError error) {
                    failure = append(failure, error);
                }
            }
            // A command may have registered its job during the first cleanup pass.
            for (String job : jobs) {
                try {
                    engine.ensureStopped(job);
                } catch (Exception | AssertionError error) {
                    failure = append(failure, error);
                }
            }
            if (failure == null) {
                pendingCommands.removeAll(owned);
            } else {
                cleanupUnproven = true;
            }
            return failure;
        }
    }

    /**
     * Uses the real engine CLI/mapped REST contract without modifying shared container utilities.
     *
     * <p>Force-stop acknowledgement is followed by terminal observation, never treated as storage.
     */
    private static class Engine extends SeaTunnelContainer {
        private final AlgoliaSourceIT owner;

        private Engine(AlgoliaSourceIT owner) {
            this.owner = owner;
        }

        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> command)
                throws IOException, InterruptedException {
            // Preserve form separators as literal arguments and avoid logging fixture credentials.
            return container.execInContainer(command.toArray(new String[0]));
        }

        @Override
        public Container.ExecResult savepointJob(String job)
                throws IOException, InterruptedException {
            return bounded(job, () -> super.savepointJob(job), 60);
        }

        @Override
        public Container.ExecResult cancelJob(String job) throws IOException, InterruptedException {
            return bounded(job, () -> super.cancelJob(job), 45);
        }

        @Override
        public Container.ExecResult restoreJob(String config, String job, String... variables)
                throws IOException, InterruptedException {
            return bounded(job, () -> super.restoreJob(config, job, variables), 150);
        }

        @Override
        public Container.ExecResult restoreJobWithCheckpoint(
                String config, String sourceJob, String restoredJob, List<String> variables)
                throws IOException, InterruptedException {
            return bounded(
                    restoredJob,
                    () -> super.restoreJobWithCheckpoint(config, sourceJob, restoredJob, variables),
                    150);
        }

        @Override
        public String getJobStatus(String job) {
            return rest("/job-info/" + job, null).path("jobStatus").asText("");
        }

        @Override
        public long getCompletedCheckpointCount(String job) {
            JsonNode pipelines = rest("/jobs/checkpoints/" + job, null).path("pipelines");
            return pipelines.isEmpty()
                    ? 0
                    : pipelines.get(0).path("counts").path("completed").asLong();
        }

        boolean completedPipeline(String job) throws Exception {
            for (JsonNode item : rest("/jobs/checkpoints/" + job, null).path("pipelines")) {
                if ("completed-point"
                        .equals(item.path("latestCompleted").path("checkpointType").asText())) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Selects an ordinary completed point of this job, excluding final ACK and savepoint
         * records.
         *
         * <p>Native store-before-monitor publication establishes the observed point's storage
         * boundary.
         */
        long ordinaryCheckpoint(String job, long after, long observedAt) {
            JsonNode overview = rest("/jobs/checkpoints/" + job, null);
            if (!job.equals(overview.path("jobId").asText())) {
                return -1;
            }
            for (JsonNode pipeline : overview.path("pipelines")) {
                JsonNode latest = pipeline.path("latestCompleted");
                if ("checkpoint".equals(latest.path("checkpointType").asText())
                        && "COMPLETED".equals(latest.path("status").asText())
                        && latest.path("checkpointId").asLong(-1) > after
                        && latest.path("triggerTimestamp").asLong(-1) > observedAt) {
                    return latest.path("checkpointId").asLong();
                }
            }
            return -1;
        }

        /**
         * Samples the engine server clock after the caller observes a nonempty partial SQL prefix.
         *
         * <p>A later ordinary trigger cannot be the earlier zero-row checkpoint or a final ACK.
         */
        long checkpointClock(String job) {
            JsonNode overview = rest("/jobs/checkpoints/" + job, null);
            assertEquals(job, overview.path("jobId").asText());
            long observedAt = overview.path("generatedAt").asLong(-1);
            assertTrue(observedAt > 0, "Native checkpoint overview must carry its server clock");
            return observedAt;
        }

        /**
         * Bounds the caller's wait for a native CLI result and requests interruption on timeout.
         *
         * <p>The enclosing job scope must still prove actual task exit and terminal job
         * observation.
         */
        private Container.ExecResult bounded(
                String job, Callable<Container.ExecResult> action, int seconds)
                throws IOException, InterruptedException {
            Command command = owner.launch(job, action);
            try {
                return command.result.get(seconds, TimeUnit.SECONDS);
            } catch (TimeoutException error) {
                command.cancel();
                throw new IOException("Owned Algolia CLI command exceeded its wait budget", error);
            } catch (ExecutionException error) {
                Throwable cause = error.getCause();
                if (cause instanceof AssertionError) {
                    throw (AssertionError) cause;
                }
                if (cause instanceof IOException) {
                    throw (IOException) cause;
                }
                if (cause instanceof InterruptedException) {
                    throw new IOException("Owned Algolia CLI command was interrupted", error);
                }
                throw new IOException("Owned Algolia CLI command failed", cause);
            }
        }

        private JsonNode rest(String path, ObjectNode body) {
            try {
                return request(
                        new URL("http", server.getHost(), server.getMappedPort(8080), path), body);
            } catch (IOException error) {
                throw new IllegalStateException("Algolia test master request failed", error);
            }
        }

        private void ensureStopped(String job) {
            String state = getJobStatus(job);
            if (state.isEmpty() || terminal(state)) {
                return;
            }
            JsonNode acknowledgement =
                    rest("/stop-job", JSON.createObjectNode().put("jobId", job).put("force", true));
            assertEquals(job, acknowledgement.path("jobId").asText());
            await().atMost(30, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                String current = getJobStatus(job);
                                return current.isEmpty() || terminal(current);
                            });
        }

        private static boolean terminal(String state) {
            return Arrays.asList("FINISHED", "FAILED", "CANCELED", "SAVEPOINT_DONE", "UNKNOWABLE")
                    .contains(state);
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
                                "SAN=dns:" + HOST + ",dns:redirect.algolia.test",
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                TRUST_PASSWORD)
                        .redirectErrorStream(true)
                        .redirectOutput(temporary.resolve("keytool.log").toFile())
                        .start();
        try {
            if (!process.waitFor(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Fixture certificate command timed out");
            }
        } catch (InterruptedException | RuntimeException | AssertionError failure) {
            // An interrupted initial wait still owns the child and must settle it before returning.
            try {
                process.destroyForcibly();
                if (!process.waitFor(5, TimeUnit.SECONDS)) {
                    failure.addSuppressed(
                            new IllegalStateException("Fixture certificate process did not exit"));
                }
            } catch (InterruptedException | RuntimeException | AssertionError cleanup) {
                // Startup still owns the fixture/executor closers; signal at that final boundary.
                failure.addSuppressed(cleanup);
            }
            throw failure;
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
        return settings(ORIGIN, token, QUERY, 2, 2, 10, 10000, 65536, 100000);
    }

    private List<String> recovery(String form, int size, int rate) {
        return settings(ORIGIN, token, form, size, 2, 10, 60000, 65536, rate);
    }

    private List<String> settings(
            String origin,
            String key,
            String form,
            int size,
            int logSize,
            int maxPages,
            int deadline,
            int maxBytes,
            int rate) {
        return Arrays.asList(
                "fixture_origin=" + origin,
                "fixture_application_id=" + applicationId,
                "fixture_token=" + key,
                "fixture_start=" + START,
                "fixture_end=" + END,
                "fixture_query=" + form,
                "fixture_size=" + size,
                "fixture_log_size=" + logSize,
                "fixture_max_pages=" + maxPages,
                "fixture_deadline=" + deadline,
                "fixture_bytes=" + maxBytes,
                "fixture_rate=" + rate);
    }

    private void rejected(String config, String mode, String message, int expectedCalls)
            throws Exception {
        select(mode);
        int mark = engine.getServerLogs().length();
        failure(run(config, defaults()), mark, message);
        assertEquals(expectedCalls, calls().size());
        assertRows(Collections.emptyList());
    }

    private void failure(Container.ExecResult result, int mark, String message) {
        assertNotEquals(0, result.getExitCode());
        String logs =
                engine.getServerLogs().substring(mark) + result.getStdout() + result.getStderr();
        assertTrue(logs.contains(message), "Expected a sanitized failure containing " + message);
        privateLogs(logs);
    }

    private void privateLogs(String logs) {
        assertFalse(
                logs.contains(token) || logs.contains(PRIVATE),
                "Credentials or provider diagnostics leaked");
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode());
    }

    private Container.ExecResult run(String config, List<String> args) throws Exception {
        String id = nextJob();
        try (JobScope ignored = scope(false, id)) {
            return submit(config, id, args).get(120, TimeUnit.SECONDS);
        }
    }

    private static String nextJob() {
        return Long.toString(IDS.incrementAndGet());
    }

    private CompletableFuture<Container.ExecResult> submit(
            String config, String job, List<String> args) {
        return launch(job, () -> engine.executeJob(config, job, args.toArray(new String[0])))
                .result;
    }

    /**
     * Registers a raw command handle before the owned executor can run its blocking CLI call.
     *
     * <p>Result completion and actual task exit remain distinct observations for scope cleanup.
     */
    private Command launch(String job, Callable<Container.ExecResult> action) {
        if (cleanupUnproven) {
            throw new IllegalStateException("Previous Algolia test command cleanup was not proven");
        }
        Command command = new Command(job, action);
        pendingCommands.add(command);
        try {
            commands.execute(command);
        } catch (RuntimeException error) {
            command.neverStarted();
            throw error;
        }
        return command;
    }

    private JobScope scope(String... jobs) {
        return scope(true, jobs);
    }

    private JobScope scope(boolean releaseGates, String... jobs) {
        ensureQuiescent();
        return new JobScope(releaseGates, jobs);
    }

    /**
     * Refuses another fixture selection or SQL reset after unproven command cleanup.
     *
     * <p>A timed-out or interrupted task cannot be treated as exited merely because its future
     * changed.
     */
    private void ensureQuiescent() {
        if (cleanupUnproven || !pendingCommands.isEmpty()) {
            throw new IllegalStateException(
                    "Refusing fixture reset while Algolia cleanup is unproven");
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

    private void awaitCheckpoint(String job) {
        long previous = engine.getCompletedCheckpointCount(job);
        await().atMost(30, TimeUnit.SECONDS)
                .until(() -> engine.getCompletedCheckpointCount(job) > previous);
    }

    /**
     * Observes a current-job ordinary checkpoint published only after native state storage
     * succeeds.
     *
     * <p>A partial visible SQL prefix is not a transactional periodic-checkpoint receipt.
     */
    private long awaitOrdinary(String job, long after, int upper) {
        long observedAt = engine.checkpointClock(job);
        long[] accepted = {-1};
        await().atMost(20, TimeUnit.SECONDS)
                .until(
                        () -> {
                            int count = rows().size();
                            long checkpoint = engine.ordinaryCheckpoint(job, after, observedAt);
                            if (count > 0 && count < upper && checkpoint > after) {
                                accepted[0] = checkpoint;
                                return true;
                            }
                            return false;
                        });
        return accepted[0];
    }

    private void select(String mode) throws Exception {
        ensureQuiescent();
        control("/select?mode=" + mode);
        try (Connection sql = sql();
                Statement statement = sql.createStatement()) {
            statement.execute("TRUNCATE TABLE algolia_rows");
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
        return observed.path("query").path(parameter).path(0).asText("");
    }

    private JsonNode calls() throws Exception {
        return control("/wire");
    }

    private JsonNode control(String path) throws Exception {
        return get(new URL("http", fixture.getHost(), fixture.getMappedPort(8080), path));
    }

    private static JsonNode get(URL address) throws Exception {
        return request(address, null);
    }

    /**
     * Test-owned native master/control requests have finite connect/read and response admission.
     *
     * <p>This does not turn inherited Docker log or CLI operations into universally bounded I/O.
     */
    private static JsonNode request(URL address, ObjectNode body) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) address.openConnection();
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try {
            if (body != null) {
                byte[] bytes = body.toString().getBytes(StandardCharsets.UTF_8);
                connection.setRequestMethod("POST");
                connection.setDoOutput(true);
                connection.setRequestProperty("Content-Type", "application/json");
                connection.setFixedLengthStreamingMode(bytes.length);
                try (OutputStream output = connection.getOutputStream()) {
                    output.write(bytes);
                }
            }
            assertEquals(200, connection.getResponseCode());
            try (InputStream data = connection.getInputStream();
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[4096];
                int count;
                while ((count = data.read(buffer)) != -1) {
                    if (System.nanoTime() - deadline >= 0 || count > 1024 * 1024 - bytes.size()) {
                        throw new IOException("Algolia test REST response exceeded its budget");
                    }
                    bytes.write(buffer, 0, count);
                }
                return JSON.readTree(bytes.toByteArray());
            }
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
                                "SELECT resource, id, parent_id, record FROM algolia_rows")) {
            while (result.next()) {
                data.add(
                        result.getString(1)
                                + "|"
                                + result.getString(2)
                                + "|"
                                + result.getString(3)
                                + "|"
                                + result.getString(4));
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

    private List<String> sentForms(String path) throws Exception {
        List<String> forms = new ArrayList<>();
        for (JsonNode request : calls()) {
            if (path.equals(request.path("path").asText())) {
                forms.add(request.path("params").asText());
            }
        }
        return forms;
    }

    private static String index(String name, String time) {
        return "indices|"
                + name
                + "|null|{\"name\":\""
                + name
                + "\",\"updatedAt\":\""
                + time
                + "\",\"entries\":70}";
    }

    private static String settingsRow(String name) {
        return "indexes_settings|"
                + name
                + "|"
                + name
                + "|{\"paginationLimitedTo\":1000,"
                + "\"customRanking\":[\"desc(score)\"],\"fixture\":\""
                + name
                + "\"}";
    }

    private static List<String> hits(String index, int first, int end) {
        return IntStream.range(first, end)
                .mapToObj(i -> hit(index, i))
                .collect(Collectors.toList());
    }

    private static String hit(String index, int value) {
        String id = "hit-" + value;
        return "indexes_query|"
                + id
                + "|"
                + index
                + "|{\"objectID\":\""
                + id
                + "\",\"_rankingInfo\":{\"nbTypos\":1},"
                + "\"_highlightResult\":{\"title\":{\"value\":\"<em>café</em>\"}},"
                + "\"record\":{\"label\":\"café 雪\",\"nested\":{\"nullable\":null,"
                + "\"number\":1234567890123456789012345678901234567890,"
                + "\"price\":9876543210987654321.123456789012345678900}}}";
    }

    private static String languages(boolean empty) {
        return "available_languages|languages|null|"
                + (empty
                        ? "{}"
                        : "{\"en\":{\"stopwords\":[\"the\"],\"enabled\":true},\"fr\":{\"stopwords\":[\"été\"],\"enabled\":false}}");
    }

    private static String log(String id, String at) {
        return "logs|"
                + id
                + "|null|{\"sha1\":\""
                + id
                + "\",\"timestamp\":\""
                + at
                + "\",\"query_headers\":\""
                + PRIVATE
                + "\",\"answer\":null}";
    }

    private static List<String> windowLogs() {
        return Arrays.asList(
                log("log-millis", MILLIS), log("log-tie-a", START), log("log-tie-b", START));
    }

    private static Throwable append(Throwable primary, Throwable next) {
        if (primary == null) {
            return next;
        }
        if (next != null && next != primary) {
            primary.addSuppressed(next);
        }
        return primary;
    }

    /**
     * Recognizes only captured cleanup waits, never a background command's ExecutionException
     * cause.
     *
     * <p>Nested suppression is retained when an earlier resource close already aggregated failures.
     */
    private static boolean cleanupInterrupted(Throwable failure) {
        if (failure instanceof InterruptedException) {
            return true;
        }
        if (failure != null) {
            for (Throwable suppressed : failure.getSuppressed()) {
                if (cleanupInterrupted(suppressed)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void restoreSuppressedInterrupt(Throwable failure) {
        if (!(failure instanceof InterruptedException) && cleanupInterrupted(failure)) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Preserves a final primary exception and restores only a cleanup interrupt hidden beneath it.
     *
     * <p>Owners call this after all their remaining waits; a directly thrown InterruptedException
     * is valid.
     */
    private static void rethrow(Throwable failure) throws Exception {
        restoreSuppressedInterrupt(failure);
        if (failure instanceof AssertionError) {
            throw (AssertionError) failure;
        }
        if (failure instanceof Exception) {
            throw (Exception) failure;
        }
    }
}
