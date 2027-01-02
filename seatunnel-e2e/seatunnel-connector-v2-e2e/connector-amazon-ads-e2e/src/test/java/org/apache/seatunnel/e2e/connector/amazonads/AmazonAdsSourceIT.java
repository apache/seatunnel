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
package org.apache.seatunnel.e2e.connector.amazonads;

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
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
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

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises all Ads resources through packaged SeaTunnel Zeta sources and exact JDBC capture.
 * Connection modes, asynchronous provider status and private download behavior are independently
 * observed.
 */
class AmazonAdsSourceIT extends TestSuiteBase {

    private static final String CATALOG = "/amazonads_catalog.conf";
    private static final String ENTITY = "/amazonads_entity.conf";
    private static final String RECOMMENDATIONS = "/amazonads_recommendations.conf";
    private static final String TERMINAL = "/amazonads_terminal.conf";
    private static final String DECODED = "/amazonads_decoded_page.conf";
    private static final String SUMMARY = "sponsored_products_campaigns_report_stream";
    private static final String DAILY = SUMMARY + "_daily";
    private static final String PORTFOLIOS = "portfolios";
    private static final AtomicLong IDS = new AtomicLong(System.currentTimeMillis());
    private static final ObjectMapper JSON = new ObjectMapper();
    @TempDir private static Path temporary;
    private AmazonAdsFixture fixture;
    private PostgreSQLContainer<?> postgres;
    private Engine engine;
    private final List<Command<?>> pendingCommands = new CopyOnWriteArrayList<>();
    private final ExecutorService commands =
            Executors.newFixedThreadPool(
                    3,
                    task -> {
                        Thread thread = new Thread(task, "amazonads-test-command");
                        thread.setDaemon(true);
                        return thread;
                    });
    private volatile boolean cleanupUnproven;
    private Throwable startupFailure;

    @BeforeAll
    void startFixtures() throws Exception {
        try {
            fixture = new AmazonAdsFixture(temporary);
            Path loggers = temporary.resolve("http-debug.properties");
            Files.writeString(
                    loggers,
                    "appender.console.type=Console\nappender.console.name=OUT\n"
                            + "appender.console.layout.type=PatternLayout\nappender.console.layout.pattern=%p %c %m%n\n"
                            + "rootLogger.level=info\nrootLogger.appenderRef.out.ref=OUT\n"
                            + "logger.http.name=org.apache.http\nlogger.http.level=debug\n");
            postgres =
                    new PostgreSQLContainer<>(DockerImageName.parse("postgres:14-alpine"))
                            .withNetwork(NETWORK)
                            .withNetworkAliases("amazonads-db")
                            .withDatabaseName("test")
                            .withUsername("test")
                            .withPassword("test");
            postgres.start();
            try (Connection sql = sql();
                    Statement statement = sql.createStatement()) {
                statement.execute(
                        "CREATE TABLE amazonads_rows (resource TEXT, id TEXT, profile_id TEXT, "
                                + "parent_id TEXT, window_start TEXT, window_end TEXT, record TEXT)");
            }
            Path jdbc = DependencyJar.of(Driver.class).path();
            engine =
                    new Engine(this) {
                        @Override
                        protected void executeExtraCommands(GenericContainer<?> container) {
                            container.withCopyFileToContainer(
                                    MountableFile.forHostPath(fixture.trust),
                                    "/tmp/amazonads-trust.jks");
                            container.withCopyFileToContainer(
                                    MountableFile.forHostPath(loggers),
                                    "/tmp/amazonads-log.properties");
                            container.withCopyFileToContainer(
                                    MountableFile.forHostPath(jdbc),
                                    "/tmp/seatunnel/plugins/Jdbc/lib/postgresql.jar");
                        }

                        @Override
                        protected String getJavaToolOptions() {
                            return "-Djavax.net.ssl.trustStore=/tmp/amazonads-trust.jks -Djavax.net.ssl.trustStorePassword="
                                    + AmazonAdsFixture.STORE_PASSWORD
                                    + " -Dlog4j2.configurationFile=/tmp/amazonads-log.properties";
                        }
                    };
            engine.startUp();
        } catch (Exception | AssertionError primary) {
            startupFailure = primary;
            throw primary;
        }
    }

    @AfterAll
    void stopFixtures() throws Exception {
        Throwable failure = null;
        try {
            if (engine != null) {
                engine.tearDown();
            }
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        try {
            if (fixture != null) {
                fixture.close();
            }
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        try {
            if (postgres != null) {
                postgres.stop();
            }
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        commands.shutdownNow()
                .forEach(
                        task -> {
                            if (task instanceof Command) {
                                ((Command<?>) task).neverStarted();
                            }
                        });
        for (Command<?> command : pendingCommands) {
            command.cancel();
            try {
                if (!command.exited.await(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException(
                            "Amazon Ads command did not exit at suite close");
                }
            } catch (InterruptedException error) {
                failure = append(failure, new AmazonAdsFixture.CleanupInterrupted(error));
            } catch (Exception | AssertionError error) {
                failure = append(failure, error);
            }
        }
        try {
            if (!commands.awaitTermination(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Amazon Ads command executor did not terminate");
            }
        } catch (InterruptedException error) {
            failure = append(failure, new AmazonAdsFixture.CleanupInterrupted(error));
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        // No resource closer follows this boundary. Startup may have preserved a suppressed signal.
        if (!(failure instanceof InterruptedException)
                && suppressedCurrentInterrupt(startupFailure)) {
            Thread.currentThread().interrupt();
        }
        finish(failure);
    }

    @Test
    void exportsAllFiftyNineResourcesAcrossIndependentProfileScopes() throws Exception {
        AmazonAdsFixture.Scenario mode = select("catalog");
        success(run(CATALOG, defaults(PORTFOLIOS, 100000)));
        List<String> expected = profileRows();
        expected.addAll(directRows(null));
        expected.addAll(reportRows(mode, 1));
        assertRows(expected);
        Set<String> resources = new HashSet<>();
        for (String row : rows()) {
            resources.add(row.substring(0, row.indexOf('|')));
        }
        assertEquals(59, resources.size());
        assertEquals(68, mode.creates.get());
        assertEquals(68, mode.downloads.get());
        assertTrue(mode.invalid.isEmpty(), mode.invalid.toString());
        assertTrue(mode.events.stream().allMatch(event -> event.valid));
        assertTrue(
                mode.events.stream()
                        .anyMatch(
                                event ->
                                        event.origin.equals("api") && "222".equals(event.profile)));
        assertTrue(
                mode.events.stream()
                        .filter(e -> e.path.equals(AmazonAdsFixture.PROFILE_PATH))
                        .allMatch(e -> e.profile == null));
        assertTrue(
                mode.events.stream()
                        .filter(e -> e.origin.equals("download"))
                        .allMatch(e -> e.profile == null));
    }

    @Test
    void readsAllAdGroupParentsEvenWhenOnlyRecommendationsAreSelected() throws Exception {
        AmazonAdsFixture.Scenario mode = select("catalog");
        success(run(RECOMMENDATIONS, defaults(PORTFOLIOS, 100000)));
        assertRows(directRows("recommendations"));
        assertTrue(mode.invalid.isEmpty(), mode.invalid.toString());
        assertEquals(
                4, mode.events.stream().filter(e -> e.path.equals("/sp/adGroups/list")).count());
    }

    @Test
    void retainsOpaqueCursorsAndRejectsCyclesOrMissingRows() throws Exception {
        for (String mode : List.of("api-bom", "api-utf16")) {
            select(mode);
            success(run(ENTITY, defaults(PORTFOLIOS, 100000)));
            assertRows(directRows(PORTFOLIOS));
        }
        for (String mode : List.of("api-invalid-utf8", "api-duplicate", "api-trailing")) {
            select(mode);
            int malformed = engine.getServerLogs().length();
            failure(run(ENTITY, defaults(PORTFOLIOS, 100000)), malformed, "invalid JSON response");
            assertRows(Collections.emptyList());
        }
        select("catalog");
        success(run(ENTITY, defaults(PORTFOLIOS, 100000)));
        assertRows(directRows(PORTFOLIOS));
        select("cursor-cycle");
        int mark = engine.getServerLogs().length();
        failure(
                run(ENTITY, defaults(PORTFOLIOS, 100000)),
                mark,
                "continuation repeats or exceeds max_pages");
        assertRows(firstPortfolio());
        select("lost-page");
        mark = engine.getServerLogs().length();
        failure(
                run(ENTITY, defaults(PORTFOLIOS, 100000)),
                mark,
                "pagination total changed or indicates missing rows");
        assertRows(firstPortfolio());
    }

    @Test
    void renewsProactivelyAndAfterARead401AndRejectsInvalidGrants() throws Exception {
        for (String mode : List.of("expiry", "reactive")) {
            AmazonAdsFixture.Scenario state = select(mode);
            success(run(ENTITY, defaults(PORTFOLIOS, 100000)));
            assertRows(directRows(PORTFOLIOS));
            assertEquals(2, state.tokens.get());
        }
        AmazonAdsFixture.Scenario invalid = select("bad-token");
        int mark = engine.getServerLogs().length();
        failure(run(ENTITY, defaults(PORTFOLIOS, 100000)), mark, "token request returned HTTP 400");
        assertEquals(1, invalid.events.size());
        assertRows(Collections.emptyList());
    }

    @Test
    void retriesThrottledReadsAndRejectsScopeAndTlsFaults() throws Exception {
        AmazonAdsFixture.Scenario retry = select("retry");
        success(run(ENTITY, defaults(PORTFOLIOS, 100000)));
        assertRows(directRows(PORTFOLIOS));
        assertTrue(
                retry.events.get(2).nanos - retry.events.get(1).nanos
                        >= TimeUnit.MILLISECONDS.toNanos(950));
        denied("denied", PORTFOLIOS, "HTTP 403");
        denied("redirect", PORTFOLIOS, "HTTP 302");
        denied("busy", PORTFOLIOS, "HTTP 503 after 3 attempts");
        denied("long-retry", PORTFOLIOS, "retry delay exceeds the remaining deadline");
        AmazonAdsFixture.Scenario tls = select("catalog");
        int mark = engine.getServerLogs().length();
        failure(
                run(
                        ENTITY,
                        replace(
                                defaults(PORTFOLIOS, 100000),
                                "fixture_api",
                                fixture.mismatchedTlsOrigin())),
                mark,
                "TLS peer verification");
        assertEquals(1, tls.events.size());
        assertEquals("oauth", tls.events.get(0).origin);
    }

    @Test
    void reusesOnlyAnExactDuplicateAndCapsMismatchesAndUnknownCreation() throws Exception {
        AmazonAdsFixture.Scenario exact = select("duplicate");
        success(run(ENTITY, defaults(SUMMARY, 100000)));
        assertRows(reportRows(exact, 1));
        assertEquals(2, exact.creates.get());
        assertEquals(2, exact.downloads.get());
        for (String mode : List.of("mismatch-425", "forbidden-425")) {
            AmazonAdsFixture.Scenario wrong = select(mode);
            int mark = engine.getServerLogs().length();
            failure(
                    run(ENTITY, defaults(DAILY, 100000)),
                    mark,
                    "HTTP 425 did not identify a reusable report");
            assertEquals(3, wrong.creates.get());
            assertEquals(0, wrong.downloads.get());
            assertRows(Collections.emptyList());
        }
        AmazonAdsFixture.Scenario unknown = select("unknown-create");
        int mark = engine.getServerLogs().length();
        failure(
                run(ENTITY, defaults(SUMMARY, 100000)),
                mark,
                "request outcome is unknown after I/O failure");
        assertEquals(1, unknown.creates.get());
        assertRows(Collections.emptyList());
    }

    @Test
    void advancesOnlyKnownReportStatusesAndBoundsProcessingTime() throws Exception {
        AmazonAdsFixture.Scenario moving = select("poll-transition");
        success(run(ENTITY, defaults(DAILY, 100000)));
        assertRows(reportRows(moving, 1));
        assertTrue(moving.reports.values().stream().allMatch(report -> report.lookups.get() == 3));
        denied("failed", SUMMARY, "report generation failed");
        denied("unknown-status", SUMMARY, "unknown status");
        select("poll-timeout");
        int mark = engine.getServerLogs().length();
        failure(
                run(ENTITY, replace(defaults(SUMMARY, 100000), "fixture_report_timeout", "1800")),
                mark,
                "report processing timeout exceeded");
        assertRows(Collections.emptyList());
    }

    @Test
    void verifiesSignedDownloadIsolationAndReacquiresExpiredUrls() throws Exception {
        for (String mode : List.of("expired-url", "download-403")) {
            AmazonAdsFixture.Scenario state = select(mode);
            success(run(ENTITY, defaults(SUMMARY, 100000)));
            assertRows(reportRows(state, 1));
            assertTrue(
                    state.events.stream()
                            .filter(event -> event.origin.equals("download"))
                            .allMatch(event -> event.valid && event.profile == null));
            assertTrue(
                    state.reports.values().stream().anyMatch(report -> report.lookups.get() > 1));
        }
        AmazonAdsFixture.Scenario denied = select("foreign-download");
        int mark = engine.getServerLogs().length();
        failure(
                run(ENTITY, defaults(SUMMARY, 100000)),
                mark,
                "report download origin is outside the allowed HTTPS hosts");
        assertEquals(0, denied.downloads.get());
        denied("download-redirect", SUMMARY, "HTTP 302");
    }

    @Test
    void acceptsDocumentedGzipEncodingsAndRejectsInvalidOrOversizedFiles() throws Exception {
        for (String mode :
                List.of(
                        "catalog",
                        "transport-gzip",
                        "double-gzip",
                        "empty-report",
                        "report-utf16")) {
            AmazonAdsFixture.Scenario state = select(mode);
            success(run(ENTITY, defaults(DAILY, 100000)));
            assertRows(reportRows(state, mode.equals("empty-report") ? 0 : 1));
        }
        denied("empty-download", DAILY, "report download is not gzip");
        denied("empty-gzip", DAILY, "report payload must be a JSON array");
        denied("malformed-gzip", DAILY, "invalid gzip response");
        denied("truncated-gzip", DAILY, "truncated gzip report download");
        select("wire-limit");
        int wireMark = engine.getServerLogs().length();
        failure(
                run(ENTITY, replace(defaults(DAILY, 100000), "fixture_wire", "1024")),
                wireMark,
                "compressed report exceeds max_download_bytes");
        assertRows(Collections.emptyList());
        select("gzip-limit");
        int mark = engine.getServerLogs().length();
        failure(
                run(ENTITY, replace(defaults(DAILY, 100000), "fixture_report_bytes", "4096")),
                mark,
                "decoded report exceeds max_report_bytes");
        assertRows(Collections.emptyList());
    }

    @Test
    void cancelsBlockedCreationStatusAndDownloadOutsideCheckpointLocks() throws Exception {
        for (String mode : List.of("hold-create", "hold-poll", "hold-download")) {
            AmazonAdsFixture.Scenario state = select(mode);
            String job = nextJob();
            owned(
                    state,
                    () -> {
                        CompletableFuture<Container.ExecResult> running =
                                submit(ENTITY, job, recovery(SUMMARY, 100000));
                        AmazonAdsFixture.Event event = held(state);
                        awaitCheckpoint(job);
                        success(engine.cancelJob(job));
                        await().atMost(30, TimeUnit.SECONDS)
                                .until(() -> "CANCELED".equals(engine.getJobStatus(job)));
                        running.get(45, TimeUnit.SECONDS);
                        await().atMost(20, TimeUnit.SECONDS).until(() -> event.closed);
                        assertRows(Collections.emptyList());
                        return null;
                    },
                    job);
        }
        select("stall");
        int mark = engine.getServerLogs().length();
        failure(
                run(ENTITY, replace(recovery(PORTFOLIOS, 100000), "fixture_request", "2000")),
                mark,
                "deadline exceeded");
        assertRows(Collections.emptyList());
    }

    @Test
    void restoresBeforeFirstOutputAndRejectsIncompatibleResourceScope() throws Exception {
        AmazonAdsFixture.Scenario state = select("hold-oauth");
        String job = nextJob();
        String changed = nextJob();
        List<String> args = recovery(PORTFOLIOS, 100000);
        owned(
                state,
                () -> {
                    CompletableFuture<Container.ExecResult> running = submit(ENTITY, job, args);
                    AmazonAdsFixture.Event event = held(state);
                    awaitCheckpoint(job);
                    assertRows(Collections.emptyList());
                    success(engine.savepointJob(job));
                    success(running.get(60, TimeUnit.SECONDS));
                    await().atMost(20, TimeUnit.SECONDS).until(() -> event.closed);
                    int mark = engine.getServerLogs().length();
                    failure(
                            engine.restoreJobWithCheckpoint(
                                    ENTITY, job, changed, recovery(SUMMARY, 100000)),
                            mark,
                            "checkpoint does not match the configured source scope");
                    assertEquals(1, state.events.size());
                    state.release = true;
                    success(engine.restoreJob(ENTITY, job, args.toArray(new String[0])));
                    assertRows(directRows(PORTFOLIOS));
                    return null;
                },
                job,
                changed);
    }

    @Test
    void restoresDirectCursorAndItsOriginalProfile() throws Exception {
        AmazonAdsFixture.Scenario state = select("hold-direct");
        String job = nextJob();
        List<String> args = recovery(PORTFOLIOS, 100000);
        owned(
                state,
                () -> {
                    CompletableFuture<Container.ExecResult> running = submit(ENTITY, job, args);
                    AmazonAdsFixture.Event event = held(state);
                    assertEquals("111", event.profile);
                    await().atMost(25, TimeUnit.SECONDS)
                            .untilAsserted(() -> assertRows(firstPortfolio()));
                    awaitCheckpoint(job);
                    success(engine.savepointJob(job));
                    success(running.get(60, TimeUnit.SECONDS));
                    await().atMost(20, TimeUnit.SECONDS).until(() -> event.closed);
                    state.release = true;
                    success(engine.restoreJob(ENTITY, job, args.toArray(new String[0])));
                    assertRows(directRows(PORTFOLIOS));
                    return null;
                },
                job);
    }

    @Test
    void restoresCreatePollAndDownloadWithTheCorrectDuplicateAndIdBehavior() throws Exception {
        for (String mode : List.of("hold-create", "hold-poll", "hold-download")) {
            AmazonAdsFixture.Scenario state = select(mode);
            String job = nextJob();
            List<String> args = recovery(SUMMARY, 100000);
            owned(
                    state,
                    () -> {
                        CompletableFuture<Container.ExecResult> running = submit(ENTITY, job, args);
                        AmazonAdsFixture.Event event = held(state);
                        awaitCheckpoint(job);
                        assertRows(Collections.emptyList());
                        success(engine.savepointJob(job));
                        success(running.get(60, TimeUnit.SECONDS));
                        await().atMost(20, TimeUnit.SECONDS).until(() -> event.closed);
                        state.release = true;
                        success(engine.restoreJob(ENTITY, job, args.toArray(new String[0])));
                        assertRows(reportRows(state, 1));
                        assertEquals(mode.equals("hold-create") ? 3 : 2, state.creates.get());
                        assertEquals(2, state.reports.size());
                        return null;
                    },
                    job);
        }
    }

    /**
     * Each fresh family owns one partial savepoint and one same-ID native restore.
     *
     * <p>The changed-refetch rejection cannot borrow a different ordinary checkpoint's position.
     */
    @Test
    void savesExactMidReportSpoolOffsetAndRejectsAChangedRefetch() throws Exception {
        for (boolean changed : List.of(true, false)) {
            AmazonAdsFixture.Scenario state = select("long-report");
            String job = nextJob();
            List<String> fast = defaults(DAILY, 100000);
            owned(
                    state,
                    () -> {
                        CompletableFuture<Container.ExecResult> running =
                                submit(ENTITY, job, defaults(DAILY, 2));
                        await().atMost(40, TimeUnit.SECONDS).until(() -> rows().size() >= 4);
                        long boundary = engine.overview(job).path("generatedAt").asLong();
                        partialPoints(job, boundary, 60);
                        success(engine.savepointJob(job));
                        success(running.get(60, TimeUnit.SECONDS));
                        engine.saved(job);
                        List<String> saved = rows();
                        assertTrue(
                                saved.size() > 0 && saved.size() < 60,
                                "Savepoint must cut through one report");
                        state.changed = changed;
                        if (changed) {
                            int mark = engine.getServerLogs().length();
                            failure(
                                    engine.restoreJob(ENTITY, job, fast.toArray(new String[0])),
                                    mark,
                                    "saved report content changed");
                            assertRows(saved);
                        } else {
                            success(engine.restoreJob(ENTITY, job, fast.toArray(new String[0])));
                            assertRows(reportRows(state, 60));
                            assertEquals(2, state.creates.get());
                        }
                        return null;
                    },
                    job);
        }
    }

    @Test
    void observesInclusiveReportWindowsAndKeepsTerminalRestoresQuiet() throws Exception {
        AmazonAdsFixture.Scenario windows = select("catalog");
        success(run(ENTITY, replace(defaults(SUMMARY, 100000), "fixture_window", "2")));
        assertRows(reportRows(windows, 1));
        assertEquals(4, windows.reports.size());

        AmazonAdsFixture.Scenario terminal = select("catalog");
        String job = nextJob();
        owned(
                terminal,
                () -> {
                    CompletableFuture<Container.ExecResult> running =
                            submit(TERMINAL, job, defaults(PORTFOLIOS, 24));
                    await().atMost(40, TimeUnit.SECONDS)
                            .untilAsserted(
                                    () -> {
                                        assertRows(profileRows());
                                        assertEquals("RUNNING", engine.getJobStatus(job));
                                        assertTrue(engine.completedPipeline(job));
                                    });
                    success(engine.savepointJob(job));
                    success(running.get(60, TimeUnit.SECONDS));
                    success(
                            engine.restoreJob(
                                    TERMINAL,
                                    job,
                                    defaults(PORTFOLIOS, 100000).toArray(new String[0])));
                    assertRows(profileRows());
                    assertEquals(2, terminal.events.size());
                    return null;
                },
                job);
    }

    /**
     * Stored ordinary points triggered after a visible SQL prefix must cut a decoded page.
     *
     * <p>One same-ID savepoint restore proves exact append receipts for this controlled case,
     * without claiming generic periodic JDBC transactional delivery.
     */
    @Test
    void checkpointsDecodedRowsAndRestoresTheExactRemainingIdentities() throws Exception {
        AmazonAdsFixture.Scenario state = select("decoded-page");
        String job = nextJob();
        owned(
                state,
                () -> {
                    CompletableFuture<Container.ExecResult> running =
                            submit(DECODED, job, defaults(PORTFOLIOS, 1));
                    await().atMost(30, TimeUnit.SECONDS).until(() -> !rows().isEmpty());
                    long boundary = engine.overview(job).path("generatedAt").asLong();
                    assertTrue(
                            boundary > 0, "Use the server's clock after the SQL prefix is visible");
                    partialPoints(job, boundary, 64);
                    success(engine.savepointJob(job));
                    success(running.get(60, TimeUnit.SECONDS));
                    engine.saved(job);
                    List<String> prefix = rows();
                    assertTrue(prefix.size() > 0 && prefix.size() < 64);
                    success(
                            engine.restoreJob(
                                    DECODED,
                                    job,
                                    defaults(PORTFOLIOS, 100000).toArray(new String[0])));
                    List<String> expected = new ArrayList<>();
                    AmazonAdsFixtureCatalog.Operation route =
                            AmazonAdsFixtureCatalog.DIRECT.stream()
                                    .filter(operation -> operation.name.equals(PORTFOLIOS))
                                    .findFirst()
                                    .orElseThrow();
                    for (int index = 1; index <= 64; index++) {
                        ObjectNode value = AmazonAdsFixture.directRow(route, "111", index);
                        expected.add(
                                row(
                                        PORTFOLIOS,
                                        value.path("portfolioId").asText(),
                                        "111",
                                        null,
                                        null,
                                        null,
                                        value));
                    }
                    assertRows(expected);
                    assertEquals(64, rows().size());
                    assertTrue(rows().containsAll(prefix));
                    assertTrue(state.invalid.isEmpty(), state.invalid.toString());
                    assertEquals(
                            2,
                            state.events.stream()
                                    .filter(event -> event.path.equals("/portfolios/list"))
                                    .count());
                    return null;
                },
                job);
    }

    private List<String> defaults(String resource, int rate) {
        return Arrays.asList(
                "fixture_api=" + fixture.apiOrigin(),
                "fixture_oauth=" + fixture.oauthOrigin(),
                "fixture_client=" + fixture.clientId,
                "fixture_secret=" + fixture.clientSecret,
                "fixture_refresh_token=" + fixture.refresh,
                "fixture_region=NA",
                "fixture_from=" + fixture.lower,
                "fixture_to=" + fixture.upper,
                "fixture_resource=" + resource,
                "fixture_request=6000",
                "fixture_report_timeout=10000",
                "fixture_download_timeout=6000",
                "fixture_window=30",
                "fixture_wire=1048576",
                "fixture_report_bytes=1048576",
                "fixture_rate=" + rate);
    }

    private List<String> recovery(String resource, int rate) {
        List<String> args = replace(defaults(resource, rate), "fixture_request", "180000");
        args = replace(args, "fixture_download_timeout", "180000");
        return replace(args, "fixture_report_timeout", "240000");
    }

    private static List<String> replace(List<String> values, String key, String value) {
        return values.stream()
                .map(entry -> entry.startsWith(key + "=") ? key + "=" + value : entry)
                .collect(Collectors.toList());
    }

    private void denied(String mode, String resource, String reason) throws Exception {
        select(mode);
        int mark = engine.getServerLogs().length();
        failure(run(ENTITY, defaults(resource, 100000)), mark, reason);
        assertRows(Collections.emptyList());
    }

    private void failure(Container.ExecResult result, int mark, String context) {
        assertNotEquals(0, result.getExitCode());
        String logs =
                engine.getServerLogs().substring(mark) + result.getStdout() + result.getStderr();
        assertTrue(logs.contains(context), "Expected sanitized failure containing " + context);
        assertFalse(
                logs.contains(fixture.clientSecret)
                        || logs.contains(fixture.refresh)
                        || logs.contains(fixture.basic)
                        || logs.contains("Atza|private-fixture-access")
                        || logs.contains(AmazonAdsFixture.PRIVATE)
                        || logs.contains(AmazonAdsFixture.SIGNATURE),
                "Provider diagnostic payload, token or signed download capability leaked");
    }

    private static void success(Container.ExecResult result) {
        assertEquals(0, result.getExitCode());
    }

    private Container.ExecResult run(String conf, List<String> args) throws Exception {
        String job = nextJob();
        return owned(
                fixture.scenario(),
                () ->
                        awaitCommand(
                                launch(
                                        job,
                                        () ->
                                                engine.executeJob(
                                                        conf, job, args.toArray(new String[0]))),
                                180),
                job);
    }

    private static String nextJob() {
        return Long.toString(IDS.incrementAndGet());
    }

    private CompletableFuture<Container.ExecResult> submit(
            String conf, String job, List<String> args) {
        return launch(job, () -> engine.executeJob(conf, job, args.toArray(new String[0]))).result;
    }

    private static AmazonAdsFixture.Event held(AmazonAdsFixture.Scenario mode) {
        await().atMost(45, TimeUnit.SECONDS)
                .until(() -> mode.events.stream().anyMatch(event -> event.held));
        return mode.events.stream().filter(event -> event.held).findFirst().orElseThrow();
    }

    private void awaitCheckpoint(String job) {
        long prior = engine.getCompletedCheckpointCount(job);
        await().atMost(30, TimeUnit.SECONDS)
                .until(() -> engine.getCompletedCheckpointCount(job) > prior);
    }

    /**
     * Native monitor publication follows successful checkpoint storage at this exact engine head.
     *
     * <p>Filter actual ordinary COMPLETED points after the same-server-clock observation; final
     * completed-point acknowledgements are deliberately excluded from this storage oracle.
     */
    private void partialPoints(String job, long boundary, int total) {
        Set<Long> completed = new HashSet<>();
        await().atMost(25, TimeUnit.SECONDS)
                .until(
                        () -> {
                            String status = engine.getJobStatus(job);
                            assertFalse(
                                    Engine.terminal(status),
                                    "Job terminated before partial checkpoints");
                            if (!"RUNNING".equals(status)) {
                                return false;
                            }
                            JsonNode overview = engine.overview(job);
                            if (overview.path("pipelines").isEmpty()) {
                                return false;
                            }
                            assertEquals(1, overview.path("pipelines").size());
                            JsonNode pipeline = overview.path("pipelines").get(0);
                            List<JsonNode> points = new ArrayList<>();
                            points.add(pipeline.path("latestCompleted"));
                            pipeline.path("history")
                                    .forEach(entry -> points.add(entry.path("checkpoint")));
                            for (JsonNode point : points) {
                                if ("checkpoint".equals(point.path("checkpointType").asText())
                                        && "COMPLETED".equals(point.path("status").asText())
                                        && point.path("triggerTimestamp").asLong() > boundary
                                        && point.path("completedTimestamp").asLong()
                                                >= point.path("triggerTimestamp").asLong()
                                        && point.path("stateSize").asLong() > 0) {
                                    completed.add(point.path("checkpointId").asLong());
                                }
                            }
                            int count = rows().size();
                            assertTrue(
                                    count > 0 && count < total,
                                    "Checkpoints must finish within this decoded page");
                            return completed.size() >= 2;
                        });
    }

    private AmazonAdsFixture.Scenario select(String name) throws Exception {
        assertTrue(
                !cleanupUnproven && pendingCommands.isEmpty(),
                "Unsettled commands prohibit fixture reset and SQL truncation");
        try {
            fixture.awaitQuiescent();
        } catch (Exception | AssertionError error) {
            cleanupUnproven = true;
            throw error;
        }
        try (Connection sql = sql();
                Statement s = sql.createStatement()) {
            s.execute("TRUNCATE TABLE amazonads_rows");
        }
        return fixture.select(name);
    }

    private Connection sql() throws Exception {
        return DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    private List<String> rows() throws Exception {
        List<String> data = new ArrayList<>();
        try (Connection sql = sql();
                Statement query = sql.createStatement();
                ResultSet result =
                        query.executeQuery(
                                "SELECT resource, id, profile_id, parent_id, window_start, window_end, record FROM amazonads_rows")) {
            while (result.next()) {
                List<String> fields = new ArrayList<>();
                for (int i = 1; i <= 7; i++) {
                    fields.add(String.valueOf(result.getString(i)));
                }
                data.add(String.join("|", fields));
            }
        }
        Collections.sort(data);
        return data;
    }

    private void assertRows(List<String> expected) throws Exception {
        List<String> sorted = new ArrayList<>(expected);
        Collections.sort(sorted);
        assertEquals(sorted, rows());
    }

    private static List<String> profileRows() {
        return AmazonAdsFixture.profiles().stream()
                .map(
                        value -> {
                            String id = value.path("profileId").asText();
                            return row("profiles", id, id, null, null, null, value);
                        })
                .collect(Collectors.toList());
    }

    private List<String> firstPortfolio() throws Exception {
        AmazonAdsFixtureCatalog.Operation route = AmazonAdsFixtureCatalog.DIRECT.get(0);
        assertEquals(PORTFOLIOS, route.name);
        ObjectNode input = AmazonAdsFixture.directRow(route, "111", 1);
        return Collections.singletonList(
                row(route.name, input.path(route.key).asText(), "111", null, null, null, input));
    }

    private List<String> directRows(String selected) throws Exception {
        List<String> out = new ArrayList<>();
        for (String profile : List.of("111", "222")) {
            for (AmazonAdsFixtureCatalog.Operation route : AmazonAdsFixtureCatalog.DIRECT) {
                boolean nested = route.mode.equals("BID") || route.mode.equals("SUGGEST");
                if (selected != null
                        && !selected.equals(route.name)
                        && !(selected.equals("recommendations") && nested)) {
                    continue;
                }
                if (nested) {
                    for (int number = 1; number <= 2; number++) {
                        String group = AmazonAdsFixture.groupId(profile, number);
                        ObjectNode record =
                                route.mode.equals("BID")
                                        ? AmazonAdsFixture.bid(group)
                                        : AmazonAdsFixture.suggestion(group);
                        record.put("adGroupId", group)
                                .put("campaignId", AmazonAdsFixture.campaignId(group));
                        String id =
                                route.mode.equals("BID") ? group : directDigest(record.toString());
                        out.add(row(route.name, id, profile, group, null, null, record));
                    }
                } else {
                    int count = route.mode.equals("OFFSET") ? 3 : 2;
                    for (int index = 1; index <= count; index++) {
                        ObjectNode record = AmazonAdsFixture.directRow(route, profile, index);
                        String id =
                                route.key.isEmpty()
                                        ? directDigest(record.toString())
                                        : record.path(route.key).asText();
                        boolean attribution = route.mode.startsWith("AT:");
                        out.add(
                                row(
                                        route.name,
                                        id,
                                        profile,
                                        null,
                                        attribution ? fixture.lower.toString() : null,
                                        attribution ? fixture.upper.toString() : null,
                                        record));
                    }
                }
            }
        }
        return out;
    }

    private static List<String> reportRows(AmazonAdsFixture.Scenario state, int count)
            throws Exception {
        List<String> result = new ArrayList<>();
        for (AmazonAdsFixture.Report report : state.reports.values()) {
            String from = report.request.path("startDate").asText();
            String to = report.request.path("endDate").asText();
            String identity =
                    digest(
                            report.template.name,
                            report.profile,
                            from,
                            to,
                            report.request.path("configuration").toString());
            for (int index = 0; index < count; index++) {
                ObjectNode record =
                        AmazonAdsFixture.reportRow(
                                report.template, report.profile, from, index, false);
                record.put("profileId", report.profile).put("reportDate", to);
                result.add(
                        row(
                                report.template.name,
                                identity + ":" + index,
                                report.profile,
                                null,
                                from,
                                to,
                                record));
            }
        }
        return result;
    }

    private static String row(
            String resource,
            String id,
            String profile,
            String parent,
            String from,
            String to,
            JsonNode value) {
        return String.join(
                "|",
                resource,
                id,
                profile,
                String.valueOf(parent),
                String.valueOf(from),
                String.valueOf(to),
                value.toString());
    }

    private static String digest(String... fields) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        for (String value : fields) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
            digest.update(bytes);
        }
        return Base64.getUrlEncoder().withoutPadding().encodeToString(digest.digest());
    }

    /**
     * Independent expected-ID encoding for the new unreleased direct-content contract only.
     *
     * <p>The separate original digest helper continues to describe report request identities.
     */
    private static String directDigest(String field) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        digest.update(ByteBuffer.allocate(4).putInt(1).array());
        digest.update(ByteBuffer.allocate(4).putInt(field.length()).array());
        for (char unit : field.toCharArray()) {
            digest.update((byte) (unit >>> 8));
            digest.update((byte) unit);
        }
        return Base64.getUrlEncoder().withoutPadding().encodeToString(digest.digest());
    }

    /**
     * Keeps fixture credentials and signed handles out of command diagnostics and reads checkpoint
     * events.
     *
     * <p>Docker receives literal argument arrays, including form delimiters and fixture OAuth
     * values.
     */
    /**
     * Registers a native command before execution and tracks its actual callable exit separately.
     */
    private <T> Command<T> launch(String job, Callable<T> action) {
        Command<T> command = new Command<>(job, action);
        pendingCommands.add(command);
        try {
            commands.execute(command);
        } catch (RuntimeException error) {
            command.neverStarted();
            throw error;
        }
        return command;
    }

    private static <T> T awaitCommand(Command<T> command, int seconds) throws Exception {
        try {
            return command.result.get(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException error) {
            command.cancel();
            throw error;
        } catch (TimeoutException error) {
            command.cancel();
            throw new IOException("Owned Amazon Ads command exceeded its result budget", error);
        } catch (ExecutionException error) {
            Throwable cause = error.getCause();
            if (cause instanceof AssertionError) {
                throw (AssertionError) cause;
            }
            if (cause instanceof InterruptedException) {
                // A worker's signal is not an interrupt of the waiting test thread.
                throw new IOException("Amazon Ads background command interrupted", cause);
            }
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw new IOException("Owned Amazon Ads command failed", error);
        }
    }

    /**
     * Closes the complete scenario after its body/resources, preserving the original failure.
     *
     * <p>No reset may follow unproven job settlement or command exit. Result cancellation alone
     * never establishes either condition.
     */
    private <T> T owned(AmazonAdsFixture.Scenario mode, Callable<T> body, String... jobs)
            throws Exception {
        assertFalse(cleanupUnproven, "Earlier cleanup was not proven");
        T result = null;
        Throwable failure = null;
        try {
            result = body.call();
            if (!mode.release) {
                await().atMost(20, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        mode.events.stream()
                                                .filter(event -> event.held)
                                                .allMatch(event -> event.closed));
            }
        } catch (Exception | AssertionError error) {
            failure = error;
        }
        mode.release = true;
        boolean clean = true;
        for (String job : jobs) {
            try {
                if (pendingCommands.stream().anyMatch(command -> job.equals(command.job))) {
                    engine.ensureStopped(job);
                }
            } catch (Exception | AssertionError error) {
                clean = false;
                failure = append(failure, error);
            }
        }
        List<Command<?>> owned =
                pendingCommands.stream()
                        .filter(command -> Arrays.asList(jobs).contains(command.job))
                        .collect(Collectors.toList());
        for (Command<?> command : owned) {
            if (command.exited.getCount() != 0) {
                command.cancel();
            }
            try {
                if (!command.exited.await(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Amazon Ads callable exit was not proven");
                }
            } catch (InterruptedException error) {
                clean = false;
                failure = append(failure, new AmazonAdsFixture.CleanupInterrupted(error));
            } catch (Exception | AssertionError error) {
                clean = false;
                failure = append(failure, error);
            }
            try {
                // Observe the result even after an exit wait failed; it can retain a native error.
                awaitCommand(command, 1);
            } catch (InterruptedException error) {
                clean = false;
                failure = append(failure, new AmazonAdsFixture.CleanupInterrupted(error));
            } catch (Exception | AssertionError error) {
                clean = false;
                failure = append(failure, error);
            }
        }
        // A native submission may have registered its identity after the first observation.
        for (String job : jobs) {
            try {
                if (owned.stream().anyMatch(command -> job.equals(command.job))) {
                    engine.ensureStopped(job);
                }
            } catch (Exception | AssertionError error) {
                clean = false;
                failure = append(failure, error);
            }
        }
        try {
            fixture.awaitQuiescent();
        } catch (InterruptedException error) {
            clean = false;
            failure = append(failure, new AmazonAdsFixture.CleanupInterrupted(error));
        } catch (Exception | AssertionError error) {
            clean = false;
            failure = append(failure, error);
        }
        if (clean) {
            pendingCommands.removeAll(owned);
        } else {
            cleanupUnproven = true;
        }
        finish(failure);
        return result;
    }

    private static Throwable append(Throwable primary, Throwable next) {
        if (primary == null) {
            return next;
        }
        if (primary != next) {
            primary.addSuppressed(next);
        }
        return primary;
    }

    private static boolean suppressedCurrentInterrupt(Throwable failure) {
        if (failure == null) {
            return false;
        }
        for (Throwable suppressed : failure.getSuppressed()) {
            if (suppressed instanceof AmazonAdsFixture.CleanupInterrupted
                            && ((AmazonAdsFixture.CleanupInterrupted) suppressed).owner
                                    == Thread.currentThread()
                    || suppressedCurrentInterrupt(suppressed)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Transfers failure only after every owned cleanup/closer has finished.
     *
     * <p>Only an explicitly marked, suppressed current-thread cleanup signal restores the flag;
     * background ExecutionException causes never do. A primary interrupt propagates directly.
     */
    private static void finish(Throwable failure) throws Exception {
        if (!(failure instanceof InterruptedException) && suppressedCurrentInterrupt(failure)) {
            Thread.currentThread().interrupt();
        }
        if (failure instanceof AssertionError) {
            throw (AssertionError) failure;
        }
        if (failure instanceof Exception) {
            throw (Exception) failure;
        }
    }

    /**
     * Result completion and actual callable exit are different observations.
     *
     * <p>Cleanup waits for the exit latch rather than trusting a cancelled or completed Future.
     */
    private static final class Command<T> implements Runnable {
        private final String job;
        private final Callable<T> action;
        private final CompletableFuture<T> result = new CompletableFuture<>();
        private final CountDownLatch exited = new CountDownLatch(1);
        private volatile boolean cancelled;
        private volatile Thread executing;

        private Command(String job, Callable<T> action) {
            this.job = job;
            this.action = action;
        }

        @Override
        public void run() {
            executing = Thread.currentThread();
            try {
                if (cancelled) {
                    throw new InterruptedException("Amazon Ads command cancelled before start");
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
            result.completeExceptionally(new IllegalStateException("Command was never started"));
            exited.countDown();
        }
    }

    /**
     * Uses the real native CLI and finite, identity-checked mapped-master observations.
     *
     * <p>Command timeouts request interruption; enclosing ownership still requires exit and job
     * settlement. Force-stop ACK is neither terminal observation nor checkpoint storage proof.
     */
    private static class Engine extends SeaTunnelContainer {
        private final AmazonAdsSourceIT owner;

        private Engine(AmazonAdsSourceIT owner) {
            this.owner = owner;
        }

        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> command)
                throws IOException, InterruptedException {
            if (owner.pendingCommands.stream()
                    .anyMatch(task -> task.executing == Thread.currentThread())) {
                return container.execInContainer(command.toArray(new String[0]));
            }
            return bounded(
                    null, () -> container.execInContainer(command.toArray(new String[0])), 120);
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
        public Container.ExecResult restoreJob(String config, String job, String... arguments)
                throws IOException, InterruptedException {
            return bounded(job, () -> super.restoreJob(config, job, arguments), 180);
        }

        @Override
        public Container.ExecResult restoreJobWithCheckpoint(
                String config, String source, String job, List<String> arguments)
                throws IOException, InterruptedException {
            return bounded(
                    job, () -> super.restoreJobWithCheckpoint(config, source, job, arguments), 180);
        }

        @Override
        public String getJobStatus(String job) {
            return rest("/job-info/" + job, null, job).path("jobStatus").asText("");
        }

        @Override
        public long getCompletedCheckpointCount(String job) {
            JsonNode pipelines = overview(job).path("pipelines");
            return pipelines.isEmpty()
                    ? 0
                    : pipelines.get(0).path("counts").path("completed").asLong();
        }

        JsonNode overview(String job) {
            return rest("/jobs/checkpoints/" + job, null, job);
        }

        void saved(String job) {
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> "SAVEPOINT_DONE".equals(getJobStatus(job)));
            JsonNode pipelines = overview(job).path("pipelines");
            assertEquals(1, pipelines.size());
            for (JsonNode pipeline : pipelines) {
                JsonNode point = pipeline.path("latestSavepoint");
                assertEquals("savepoint", point.path("checkpointType").asText());
                assertEquals("COMPLETED", point.path("status").asText());
                assertTrue(point.path("stateSize").asLong() > 0);
            }
        }

        boolean completedPipeline(String job) {
            for (JsonNode pipeline : overview(job).path("pipelines")) {
                if ("completed-point"
                        .equals(pipeline.path("latestCompleted").path("checkpointType").asText())) {
                    return true;
                }
            }
            return false;
        }

        private Container.ExecResult bounded(
                String job, Callable<Container.ExecResult> action, int seconds)
                throws IOException, InterruptedException {
            Command<Container.ExecResult> command = owner.launch(job, action);
            try {
                Container.ExecResult result = awaitCommand(command, seconds);
                if (job == null) {
                    if (!command.exited.await(5, TimeUnit.SECONDS)) {
                        owner.cleanupUnproven = true;
                        throw new IOException("Lifecycle CLI callable did not exit");
                    }
                    owner.pendingCommands.remove(command);
                }
                return result;
            } catch (InterruptedException error) {
                command.cancel();
                throw error;
            } catch (IOException error) {
                throw error;
            } catch (Exception error) {
                throw new IOException("Owned Amazon Ads CLI invocation failed", error);
            }
        }

        private JsonNode rest(String path, ObjectNode body, String job) {
            HttpURLConnection connection = null;
            try {
                connection =
                        (HttpURLConnection)
                                new URL("http", server.getHost(), server.getMappedPort(8080), path)
                                        .openConnection();
                connection.setConnectTimeout(5000);
                connection.setReadTimeout(5000);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                if (body != null) {
                    byte[] encoded = JSON.writeValueAsBytes(body);
                    connection.setRequestMethod("POST");
                    connection.setDoOutput(true);
                    connection.setRequestProperty("Content-Type", "application/json");
                    connection.setFixedLengthStreamingMode(encoded.length);
                    try (OutputStream out = connection.getOutputStream()) {
                        out.write(encoded);
                    }
                }
                assertEquals(200, connection.getResponseCode());
                try (InputStream input = connection.getInputStream();
                        ByteArrayOutputStream bytes = new ByteArrayOutputStream()) {
                    byte[] buffer = new byte[4096];
                    for (int count; (count = input.read(buffer)) != -1; ) {
                        if (System.nanoTime() - deadline >= 0 || count > 1048576 - bytes.size()) {
                            throw new IOException("Amazon Ads master response exceeded its budget");
                        }
                        bytes.write(buffer, 0, count);
                    }
                    JsonNode result = JSON.readTree(bytes.toByteArray());
                    assertEquals(job, result.path("jobId").asText());
                    return result;
                }
            } catch (IOException error) {
                throw new IllegalStateException("Amazon Ads master request failed", error);
            } finally {
                if (connection != null) {
                    connection.disconnect();
                }
            }
        }

        private void ensureStopped(String job) {
            // Initial jobId-only visibility is not a terminal state or proof of non-submission.
            await().atMost(30, TimeUnit.SECONDS).until(() -> !getJobStatus(job).isEmpty());
            if (terminal(getJobStatus(job))) {
                return;
            }
            rest("/stop-job", JSON.createObjectNode().put("jobId", job).put("force", true), job);
            await().atMost(30, TimeUnit.SECONDS).until(() -> terminal(getJobStatus(job)));
        }

        private static boolean terminal(String status) {
            return Arrays.asList("FINISHED", "FAILED", "CANCELED", "SAVEPOINT_DONE", "UNKNOWABLE")
                    .contains(status);
        }
    }
}
