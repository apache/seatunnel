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
package org.apache.seatunnel.e2e.connector.appleads;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.seatunnel.SeaTunnelContainer;
import org.apache.seatunnel.e2e.common.util.DependencyJar;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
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
import java.math.BigInteger;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.apache.seatunnel.e2e.connector.appleads.AppleAdsFixture.V1;
import static org.apache.seatunnel.e2e.connector.appleads.AppleAdsFixture.V5;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies Apple Ads v1 and v5 through their production Factory and packaged Zeta.
 *
 * <p>Wire scope is asserted by an independent HTTPS peer, and source rows are compared from an
 * actual JDBC sink across normal, retry, fail and restore paths.
 */
class AppleAdsSourceIT extends TestSuiteBase {
    private static final String CAMPAIGNS = "campaigns";
    private static final String CAMPAIGN_REPORT = "campaigns_report_daily";
    private static final String SINGLE = "/appleads_platform_single.conf";
    private static final String LEGACY = "/appleads_legacy_single.conf";
    private static final String ZONED = "/appleads_platform_ortz.conf";
    private static final String CHECKPOINT = "/appleads_platform_checkpoint.conf";
    private static final String TERMINAL = "/appleads_platform_terminal.conf";
    private static final ObjectMapper JSON = AppleAdsFixture.JSON;
    private static final AtomicLong JOBS = new AtomicLong(System.currentTimeMillis());

    @TempDir private static Path temporary;
    private AppleAdsFixture fixture;
    private PostgreSQLContainer<?> postgres;
    private Engine engine;
    private AppleAdsFixture.Scenario fixtureScenario;
    // Every native command has an actual-exit latch. Controls cannot replace the latest same-ID
    // execution generation, and a failed settlement remains visible before SQL/fixture reset.
    private final Map<String, OwnedExecution> invocations = new LinkedHashMap<>();
    private final List<OwnedExecution> commands = new ArrayList<>();
    private final ExecutorService submissions = Executors.newFixedThreadPool(3);
    private final ScheduledExecutorService restDeadlines =
            Executors.newSingleThreadScheduledExecutor();
    private Throwable unresolvedCleanup;
    // Only direct current-thread cleanup wait/closer catches set this marker. Final outer TWR
    // catches consume it after every remaining owned closer/join has formed the aggregate.
    private Thread cleanupInterruptedThread;

    @BeforeAll
    void startFixtures() throws Exception {
        fixture = new AppleAdsFixture(temporary);
        Path debug = temporary.resolve("apple-ads-debug.properties");
        Files.writeString(
                debug,
                "appender.console.type=Console\nappender.console.name=OUT\n"
                        + "appender.console.layout.type=PatternLayout\n"
                        + "appender.console.layout.pattern=%p %c %m%n\n"
                        + "rootLogger.level=info\nrootLogger.appenderRef.out.ref=OUT\n"
                        + "logger.http.name=org.apache.http\nlogger.http.level=debug\n");
        postgres =
                new PostgreSQLContainer<>(DockerImageName.parse("postgres:14-alpine"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("apple-ads-db")
                        .withDatabaseName("test")
                        .withUsername("test")
                        .withPassword("test");
        postgres.start();
        try (Connection connection = db();
                Statement sql = connection.createStatement()) {
            sql.execute(
                    "CREATE TABLE apple_ads_rows (resource TEXT, api_mode TEXT, account_id TEXT, "
                            + "entity_id TEXT, campaign_id TEXT, ad_group_id TEXT, report_date TEXT, "
                            + "country_or_region TEXT, record TEXT)");
        }
        Path driver = DependencyJar.of(Driver.class).path();
        engine =
                new Engine() {
                    @Override
                    protected void executeExtraCommands(GenericContainer<?> container) {
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(fixture.trust),
                                "/tmp/apple-ads-trust.jks");
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(debug),
                                "/tmp/apple-ads-debug.properties");
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(driver),
                                "/tmp/seatunnel/plugins/Jdbc/lib/postgresql.jar");
                    }

                    @Override
                    protected String getJavaToolOptions() {
                        return "-Djavax.net.ssl.trustStore=/tmp/apple-ads-trust.jks -Djavax.net.ssl.trustStorePassword="
                                + AppleAdsFixture.PASSWORD
                                + " -Dlog4j2.configurationFile=/tmp/apple-ads-debug.properties";
                    }
                };
        engine.startUp();
    }

    @BeforeEach
    void requireSettledPreviousCase() throws IOException {
        requireSettled();
    }

    /**
     * Attempts every class-owned resource close after command settlement. Interruption is restored
     * only outside the full TWR so a suppressed signal cannot prevent later executor joins.
     */
    @AfterAll
    void stopFixtures() throws Exception {
        try (AutoCloseable closeFixture =
                        () -> {
                            if (fixture != null) {
                                try {
                                    fixture.close();
                                } catch (InterruptedException ex) {
                                    recordCleanupInterrupt();
                                    throw ex;
                                }
                            }
                        };
                AutoCloseable closePostgres =
                        () -> {
                            if (postgres != null) postgres.stop();
                        };
                AutoCloseable closeDeadlines = () -> closeExecutor(restDeadlines);
                AutoCloseable closeCommands = () -> closeExecutor(submissions);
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
            if (!invocations.isEmpty()) {
                cleanup(fixtureScenario, true, invocations.keySet().toArray(new String[0]));
            }
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    @Test
    void readsAllEightResourcesWithTheCorrectVersionAndBothDailyResponseShapes() throws Exception {
        for (String version : List.of(V1, V5)) {
            AppleAdsFixture.Scenario state = select(version, "matrix");
            String file =
                    V1.equals(version)
                            ? "/appleads_platform_catalog.conf"
                            : "/appleads_legacy_catalog.conf";
            success(run(file, args(CAMPAIGNS, 100000)), state);
            List<String> expected = entities(version, null);
            expected.addAll(reports(state, null, fixture.first, fixture.last, 2));
            assertRows(expected);
            assertEquals(
                    8,
                    rows().stream()
                            .map(row -> row.substring(0, row.indexOf('|')))
                            .distinct()
                            .count());
            assertEquals(1, state.tokens.get());
            assertTrue(state.events.stream().filter(e -> !e.oauth).allMatch(e -> e.parsed != null));
            assertTrue(queries(state).stream().anyMatch(q -> q.report && q.campaign == 102));
            assertTrue(queries(state).stream().anyMatch(q -> q.report && q.first.equals(q.last)));
            assertTrue(
                    queries(state).stream()
                            .anyMatch(q -> !q.report && q.group == 301 && q.offset == 2));
        }
        AppleAdsFixture.Scenario siblings = select(V1, "field-siblings");
        success(run(SINGLE, args("keywords_report_daily", 100000)), siblings);
        assertRows(reports(siblings, "keywords", fixture.first, fixture.last, 2));
    }

    @Test
    void discoversFullParentsEvenForAnExplicitChildAndWhenLegacyAdsReturnsAll() throws Exception {
        for (String version : List.of(V1, V5)) {
            String mode = V1.equals(version) ? "matrix" : "legacy-ad-list";
            AppleAdsFixture.Scenario state = select(version, mode);
            success(run(config(version), args("ads", 100000)), state);
            assertRows(entities(version, "ads"));
            assertTrue(
                    queries(state).stream()
                            .anyMatch(q -> "campaigns".equals(q.dataset) && q.offset == 2));
            assertTrue(
                    queries(state).stream()
                            .anyMatch(q -> "adgroups".equals(q.dataset) && q.offset == 2));
            assertTrue(
                    queries(state).stream()
                            .anyMatch(q -> "adgroups".equals(q.dataset) && q.campaign == 103));
        }
    }

    @Test
    void usesTheDefaultPlatformCalendarSingleDayAndExplicitOrtZLookback() throws Exception {
        AppleAdsFixture.Scenario single = select(V1, "matrix");
        List<String> one =
                replace(args("ads_report_daily", 100000), "fixture_end", fixture.first.toString());
        success(run(SINGLE, one), single);
        assertRows(reports(single, "ads", fixture.first, fixture.first, 2));
        assertTrue(
                queries(single).stream()
                        .filter(q -> q.report)
                        .allMatch(q -> q.first.equals(q.last) && "UTC".equals(q.timezone)));
        assertTrue(
                rows().stream()
                        .anyMatch(
                                row -> row.contains("|2301|101|301|" + fixture.first + "|null|")));

        AppleAdsFixture.Scenario recalculated = select(V1, "matrix");
        success(run(ZONED, args(CAMPAIGN_REPORT, 100000)), recalculated);
        LocalDate inclusive = fixture.first.plusDays(1);
        assertRows(reports(recalculated, "campaigns", inclusive, fixture.last, 2));
        assertTrue(
                queries(recalculated).stream()
                        .allMatch(
                                q ->
                                        "ORTZ".equals(q.timezone)
                                                && inclusive.equals(q.first)
                                                && fixture.last.equals(q.last)));
    }

    @Test
    void handlesEmptyPartitionsAndTraversesTheThousandEntityPageBoundary() throws Exception {
        for (String version : List.of(V1, V5)) {
            AppleAdsFixture.Scenario empty = select(version, "empty");
            success(run(config(version), args(CAMPAIGN_REPORT, 100000)), empty);
            assertRows(List.of());

            AppleAdsFixture.Scenario big = select(version, "big-page");
            success(
                    run(
                            config(version),
                            replace(args(CAMPAIGNS, 100000), "fixture_page_size", "1000")),
                    big);
            assertEquals(
                    List.of(0, 1000),
                    queries(big).stream().map(q -> q.offset).collect(Collectors.toList()));
            List<String> expected = new ArrayList<>();
            for (long id = 1; id <= 1001; id++) {
                expected.add(entityRow(version, CAMPAIGNS, id, 0, 0));
            }
            assertRows(expected);
        }
        for (String days : List.of("1", "2")) {
            AppleAdsFixture.Scenario empty = select(V1, "empty-object");
            success(
                    run(SINGLE, replace(args(CAMPAIGN_REPORT, 100000), "fixture_window", days)),
                    empty);
            assertRows(List.of());
            assertTrue(queries(empty).stream().anyMatch(q -> q.platform && q.report));
        }
        reject(
                V1,
                "empty-object-positive",
                CAMPAIGN_REPORT,
                "empty, short or oversized page contradicts pagination totals");
    }

    @Test
    void rejectsWrongPageCountersChangedTotalsAndIncompleteReportPages() throws Exception {
        for (String version : List.of(V1, V5)) {
            reject(
                    version,
                    "short",
                    CAMPAIGNS,
                    "empty, short or oversized page contradicts pagination totals");
            reject(
                    version,
                    "report-short",
                    CAMPAIGN_REPORT,
                    "empty, short or oversized page contradicts pagination totals");
            reject(
                    version,
                    "scope",
                    CAMPAIGNS,
                    "response row does not belong to the requested account or parent");
            reject(
                    version,
                    "bad-date",
                    CAMPAIGN_REPORT,
                    "daily report metric is outside the requested window");

            AppleAdsFixture.Scenario repeated = select(version, "repeat-offset");
            int mark = logs().length();
            fail(
                    run(config(version), args(CAMPAIGNS, 100000)),
                    mark,
                    "pagination counters disagree with the requested offset or size",
                    repeated);
            assertEquals(2, queries(repeated).size());
            AppleAdsFixture.Scenario changed = select(version, "changed-total");
            mark = logs().length();
            fail(
                    run(config(version), args(CAMPAIGNS, 100000)),
                    mark,
                    "pagination total changed within the parent or report window",
                    changed);
            assertEquals(2, queries(changed).size());

            AppleAdsFixture.Scenario limited = select(version, "matrix");
            mark = logs().length();
            fail(
                    run(
                            config(version),
                            replace(args(CAMPAIGNS, 100000), "fixture_max_pages", "1")),
                    mark,
                    "pagination did not advance or exceeded max_pages_per_partition",
                    limited);
            assertEquals(1, queries(limited).size());
        }
    }

    @Test
    void renewsExpiredAndUnauthorizedTokensWithoutCrossingOriginOrVersion() throws Exception {
        for (String version : List.of(V1, V5)) {
            for (String mode : List.of("ttl", "resign")) {
                AppleAdsFixture.Scenario renewed = select(version, mode);
                success(run(config(version), args(CAMPAIGNS, 100000)), renewed);
                assertRows(entities(version, CAMPAIGNS));
                assertEquals(2, renewed.tokens.get());
                assertTrue(
                        renewed.events.stream()
                                .filter(e -> e.oauth)
                                .allMatch(e -> e.authorization == null && e.context == null));
            }
            AppleAdsFixture.Scenario denied = select(version, "unauthorized");
            int mark = logs().length();
            fail(
                    run(config(version), args(CAMPAIGNS, 100000)),
                    mark,
                    "HTTP 401 after renewing the Apple access token",
                    denied);
            assertEquals(2, denied.calls.get());
            assertEquals(2, denied.tokens.get());
            assertRows(List.of());
        }
        reject(V1, "oauth-denied", CAMPAIGNS, "Apple OAuth exchange returned HTTP 400");
        reject(V1, "oauth-drop", CAMPAIGNS, "Apple OAuth exchange outcome is unknown");
        assertEquals(1, fixtureScenario.tokens.get());
        reject(V1, "bad-token", CAMPAIGNS, "invalid Apple OAuth token response");
        assertEquals(0, fixtureScenario.calls.get());
    }

    @Test
    void retriesReadOnlyPostsAndHonorsBoundedRetryAfter() throws Exception {
        for (String version : List.of(V1, V5)) {
            AppleAdsFixture.Scenario recoverable = select(version, "retry");
            success(run(config(version), args(CAMPAIGN_REPORT, 100000)), recoverable);
            assertRows(reports(recoverable, CAMPAIGNS, fixture.first, fixture.last, 2));
            assertEquals(5, recoverable.calls.get());
            reject(
                    version,
                    "retry-budget",
                    CAMPAIGN_REPORT,
                    "retry or pacing delay exceeds the operation deadline");
            assertEquals(1, fixtureScenario.calls.get());
        }
    }

    @Test
    void failsInvalidRetentionPermissionRedirectAndTlsWithoutCredentialLeakage() throws Exception {
        for (String version : List.of(V1, V5)) {
            reject(version, "retention", CAMPAIGN_REPORT, "Apple Ads API returned HTTP 400");
            reject(version, "forbidden", CAMPAIGNS, "Apple Ads API returned HTTP 403");
            reject(version, "api-redirect", CAMPAIGNS, "Apple Ads API returned HTTP 307");
            assertEquals(2, fixtureScenario.events.size());
        }
        reject(V1, "oauth-redirect", CAMPAIGNS, "Apple OAuth exchange returned HTTP 302");
        assertEquals(1, fixtureScenario.events.size());

        AppleAdsFixture.Scenario invalid = select(V1, "matrix");
        int mark = logs().length();
        fail(
                run(SINGLE, replace(args(CAMPAIGNS, 100000), "fixture_api", fixture.wrong())),
                mark,
                "HTTPS certificate verification or negotiation failed",
                invalid);
        assertEquals(0, invalid.calls.get());

        AppleAdsFixture.Scenario old = select(V1, "matrix");
        mark = logs().length();
        fail(
                run(
                        SINGLE,
                        replace(
                                args(CAMPAIGN_REPORT, 100000),
                                "fixture_start",
                                fixture.first.minusDays(100).toString())),
                mark,
                "Invalid AppleAds option start_date",
                old);
        assertTrue(old.events.isEmpty());
    }

    @Test
    void validatesGzipAndRejectsOversizedOrMalformedResponseData() throws Exception {
        AppleAdsFixture.Scenario compressed = select(V1, "gzip");
        success(run(SINGLE, args(CAMPAIGNS, 100000)), compressed);
        assertRows(entities(V1, CAMPAIGNS));
        reject(V1, "duplicate-json", CAMPAIGNS, "invalid JSON response");
        reject(V5, "api-errors", CAMPAIGNS, "response contained provider errors");
        for (String mode : List.of("expanded-body", "wire-body")) {
            AppleAdsFixture.Scenario large = select(V1, mode);
            int mark = logs().length();
            fail(
                    run(SINGLE, replace(args(CAMPAIGNS, 100000), "fixture_limit", "1024")),
                    mark,
                    ("wire-body".equals(mode) ? "wire" : "decoded")
                            + " response exceeds max_response_bytes",
                    large);
            assertRows(List.of());
        }
        AppleAdsFixture.Scenario nativeBytes = select(V1, "native-bom");
        success(run(SINGLE, args(CAMPAIGNS, 100000)), nativeBytes);
        List<String> exact = new ArrayList<>();
        for (long id : AppleAdsFixture.CAMPAIGN_IDS) {
            ObjectNode record = AppleAdsFixture.entity(true, CAMPAIGNS, id, 0, 0);
            record.put("unknown-" + id + "-" + "k".repeat(4096), "Café 兼容 " + id);
            record.put("exact_integer", new BigInteger("123456789012345678901234567890123456789"));
            exact.add(row(V1, CAMPAIGNS, id, id, 0, null, null, record));
        }
        assertRows(exact);
        assertEquals(
                List.of(0, 2),
                queries(nativeBytes).stream().map(q -> q.offset).collect(Collectors.toList()));
        reject(V1, "bad-utf8", CAMPAIGNS, "invalid JSON response");
    }

    @Test
    void boundsStalledAndTrickleReadsAndCancelsAnActiveParentQuery() throws Exception {
        for (String mode : List.of("stall", "trickle")) {
            AppleAdsFixture.Scenario stalled = select(V1, mode);
            try {
                List<String> timeout = replace(args(CAMPAIGNS, 100000), "fixture_timeout", "2200");
                timeout = replace(timeout, "fixture_operation", "2200");
                int mark = logs().length();
                fail(run(SINGLE, timeout), mark, "HTTPS operation deadline exceeded", stalled);
                assertRows(List.of());
            } finally {
                stalled.release = true;
            }
        }
        AppleAdsFixture.Scenario held = select(V1, "hold-parent");
        String job = jobId();
        OwnedExecution running = submit(SINGLE, job, recovery("ads"));
        try (Cleanup owned = new Cleanup(held, true, job)) {
            AppleAdsFixture.Event connection = held(held);
            awaitCheckpoint(job);
            assertEquals(0, control(job, () -> engine.cancelJob(job)).getExitCode());
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> "CANCELED".equals(engine.getJobStatus(job)));
            running.get(45, TimeUnit.SECONDS);
            await().atMost(15, TimeUnit.SECONDS).until(() -> connection.closed);
            assertRows(List.of());
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    @Test
    void restoresBeforeTokenAndRejectsAStaleModeOrAccountCheckpoint() throws Exception {
        AppleAdsFixture.Scenario state = select(V1, "hold-token");
        String job = jobId();
        String legacy = jobId();
        String account = jobId();
        List<String> options = recovery(CAMPAIGNS);
        OwnedExecution running = submit(SINGLE, job, options);
        try (Cleanup owned = new Cleanup(state, true, job, legacy, account)) {
            AppleAdsFixture.Event connection = held(state);
            awaitCheckpoint(job);
            assertRows(List.of());
            assertEquals(0, control(job, () -> engine.savepointJob(job)).getExitCode());
            success(running.get(60, TimeUnit.SECONDS), state);
            await().atMost(15, TimeUnit.SECONDS).until(() -> connection.closed);
            int mark = logs().length();
            fail(
                    invoke(
                            legacy,
                            true,
                            () -> engine.restoreJobWithCheckpoint(LEGACY, job, legacy, options),
                            120),
                    mark,
                    "checkpoint has incompatible scan options or state",
                    state);
            mark = logs().length();
            List<String> changed = replace(options, "fixture_account", "77881");
            fail(
                    invoke(
                            account,
                            true,
                            () -> engine.restoreJobWithCheckpoint(SINGLE, job, account, changed),
                            120),
                    mark,
                    "checkpoint has incompatible scan options or state",
                    state);
            assertEquals(1, state.events.size());
            state.release = true;
            success(
                    invoke(
                            job,
                            true,
                            () -> engine.restoreJob(SINGLE, job, options.toArray(new String[0])),
                            120),
                    state);
            assertRows(entities(V1, CAMPAIGNS));
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    @Test
    void restoresLegacyPageOffsetWithoutReplayingEarlierEntities() throws Exception {
        AppleAdsFixture.Scenario state = select(V5, "hold-page");
        String job = jobId();
        List<String> options = recovery(CAMPAIGNS);
        OwnedExecution running = submit(LEGACY, job, options);
        try (Cleanup owned = new Cleanup(state, true, job)) {
            AppleAdsFixture.Event connection = held(state);
            assertEquals(2, connection.parsed.offset);
            await().atMost(25, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    assertRows(
                                            List.of(
                                                    entityRow(V5, CAMPAIGNS, 101, 0, 0),
                                                    entityRow(V5, CAMPAIGNS, 102, 0, 0))));
            awaitCheckpoint(job);
            assertEquals(0, control(job, () -> engine.savepointJob(job)).getExitCode());
            success(running.get(60, TimeUnit.SECONDS), state);
            await().atMost(15, TimeUnit.SECONDS).until(() -> connection.closed);
            state.release = true;
            success(
                    invoke(
                            job,
                            true,
                            () -> engine.restoreJob(LEGACY, job, options.toArray(new String[0])),
                            120),
                    state);
            assertRows(entities(V5, CAMPAIGNS));
            assertEquals(1, queries(state).stream().filter(q -> q.offset == 0).count());
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    @Test
    void resumesIndependentReportParentDateWindowAndPagination() throws Exception {
        for (String mode : List.of("hold-report-page", "hold-window", "hold-report-parent")) {
            AppleAdsFixture.Scenario state = select(V1, mode);
            String dataset = mode.equals("hold-report-parent") ? "keywords" : CAMPAIGNS;
            String job = jobId();
            List<String> options = recovery(dataset + "_report_daily");
            OwnedExecution running = submit(SINGLE, job, options);
            try (Cleanup owned = new Cleanup(state, true, job)) {
                AppleAdsFixture.Event connection = held(state);
                await().atMost(30, TimeUnit.SECONDS).until(() -> !rows().isEmpty());
                awaitCheckpoint(job);
                assertEquals(0, control(job, () -> engine.savepointJob(job)).getExitCode());
                success(running.get(60, TimeUnit.SECONDS), state);
                await().atMost(15, TimeUnit.SECONDS).until(() -> connection.closed);
                state.release = true;
                success(
                        invoke(
                                job,
                                true,
                                () ->
                                        engine.restoreJob(
                                                SINGLE, job, options.toArray(new String[0])),
                                120),
                        state);
                assertRows(reports(state, dataset, fixture.first, fixture.last, 2));
            } catch (Exception | AssertionError failure) {
                restoreCleanupInterrupt(failure);
                throw failure;
            }
        }
    }

    @Test
    void restoresWithinOneReportPageAndRejectsChangedReportContent() throws Exception {
        // Every family owns one real SAVEPOINT and restores it once under the same native ID.
        // The original ASCII metric corruption remains; the third family isolates UTF16 hashing.
        for (String family : List.of("ascii-change", "stable", "surrogate-change")) {
            AppleAdsFixture.Scenario state =
                    select(
                            V1,
                            "surrogate-change".equals(family) ? "surrogate-report" : "long-report");
            String job = jobId();
            List<String> slow = replace(args(CAMPAIGN_REPORT, 2), "fixture_page_size", "1000");
            List<String> fast = replace(slow, "fixture_rate", "100000");
            OwnedExecution running = submit(CHECKPOINT, job, slow);
            try (Cleanup owned = new Cleanup(state, true, job)) {
                await().atMost(45, TimeUnit.SECONDS).until(() -> rows().size() >= 4);
                awaitTwoPrefixCheckpoints(job);
                long previousSavepoint = engine.completedCheckpoint(job, true);
                assertEquals(0, control(job, () -> engine.savepointJob(job)).getExitCode());
                success(running.get(60, TimeUnit.SECONDS), state);
                assertTrue(engine.completedCheckpoint(job, true) > previousSavepoint);
                List<String> saved = rows();
                assertTrue(
                        saved.size() > 0 && saved.size() < 128,
                        "Savepoint must cut one provider report page");
                if ("stable".equals(family)) {
                    state.changed = false;
                    success(
                            invoke(
                                    job,
                                    true,
                                    () ->
                                            engine.restoreJob(
                                                    CHECKPOINT, job, fast.toArray(new String[0])),
                                    120),
                            state);
                    assertRows(reports(state, CAMPAIGNS, fixture.first, fixture.last, 2));
                    assertEquals(192, new HashSet<>(rows()).size());
                } else {
                    state.changed = "ascii-change".equals(family);
                    state.surrogateChanged = "surrogate-change".equals(family);
                    int mark = logs().length();
                    fail(
                            invoke(
                                    job,
                                    true,
                                    () ->
                                            engine.restoreJob(
                                                    CHECKPOINT, job, fast.toArray(new String[0])),
                                    120),
                            mark,
                            "saved page changed since checkpoint",
                            state);
                    assertRows(saved);
                }
            } catch (Exception | AssertionError failure) {
                restoreCleanupInterrupt(failure);
                throw failure;
            }
        }
    }

    @Test
    void resumesACompletedSplitWithoutIssuingAnotherTokenOrQuery() throws Exception {
        AppleAdsFixture.Scenario state = select(V1, "matrix");
        String job = jobId();
        OwnedExecution running = submit(TERMINAL, job, args(CAMPAIGNS, 24));
        try (Cleanup owned = new Cleanup(state, true, job)) {
            await().atMost(45, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertRows(entities(V1, CAMPAIGNS));
                                assertEquals("RUNNING", engine.getJobStatus(job));
                                assertTrue(engine.completedPipeline(job));
                            });
            assertEquals(0, control(job, () -> engine.savepointJob(job)).getExitCode());
            success(running.get(60, TimeUnit.SECONDS), state);
            int calls = state.events.size();
            success(
                    invoke(
                            job,
                            true,
                            () ->
                                    engine.restoreJob(
                                            TERMINAL,
                                            job,
                                            args(CAMPAIGNS, 100000).toArray(new String[0])),
                            120),
                    state);
            assertRows(entities(V1, CAMPAIGNS));
            assertEquals(calls, state.events.size());
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    private static List<String> entities(String version, String selection) {
        List<String> expected = new ArrayList<>();
        for (String dataset : AppleAdsFixture.DATASETS) {
            if (selection != null && !selection.equals(dataset)) {
                continue;
            }
            for (long campaign : AppleAdsFixture.CAMPAIGN_IDS) {
                if (dataset.equals(CAMPAIGNS)) {
                    expected.add(entityRow(version, dataset, campaign, 0, 0));
                    continue;
                }
                for (long group : AppleAdsFixture.groups(campaign)) {
                    if (dataset.equals("adgroups")) {
                        expected.add(entityRow(version, dataset, group, campaign, 0));
                    } else if (dataset.equals("ads")) {
                        expected.add(entityRow(version, dataset, group + 2000, campaign, group));
                    } else {
                        expected.add(entityRow(version, dataset, group + 1000, campaign, group));
                        if (group == 301) {
                            expected.add(entityRow(version, dataset, 3301, campaign, group));
                            expected.add(entityRow(version, dataset, 4301, campaign, group));
                        }
                    }
                }
            }
        }
        return expected;
    }

    private static List<String> reports(
            AppleAdsFixture.Scenario state,
            String selection,
            LocalDate first,
            LocalDate last,
            int window) {
        List<String> expected = new ArrayList<>();
        boolean platform = V1.equals(state.version);
        for (String dataset : AppleAdsFixture.DATASETS) {
            if (selection != null && !selection.equals(dataset)) {
                continue;
            }
            List<Long> parents =
                    dataset.equals(CAMPAIGNS) ? List.of(0L) : AppleAdsFixture.CAMPAIGN_IDS;
            for (long parent : parents) {
                AppleAdsFixture.Query query =
                        new AppleAdsFixture.Query(
                                platform, true, dataset, parent, 0, 0, 1000, first, last, "UTC");
                for (long id : AppleAdsFixture.ids(state, query)) {
                    for (LocalDate day = first; !day.isAfter(last); day = day.plusDays(1)) {
                        long remainder = ChronoUnit.DAYS.between(day, last) + 1;
                        boolean one =
                                platform && window == 1
                                        || platform
                                                && remainder == 1
                                                && (ChronoUnit.DAYS.between(first, day) % window
                                                        == 0);
                        String country = one && dataset.equals("ads") && id == 2301 ? null : "US";
                        expected.add(reportRow(state, query, id, day, one, country));
                        if (platform && !one && id == 101 && !"long-report".equals(state.mode)) {
                            expected.add(reportRow(state, query, id, day, false, "GB"));
                        }
                    }
                }
            }
        }
        return expected;
    }

    private static String entityRow(
            String version, String dataset, long id, long campaign, long group) {
        boolean platform = V1.equals(version);
        return row(
                version,
                dataset,
                id,
                dataset.equals(CAMPAIGNS) ? id : campaign,
                dataset.equals("adgroups") ? id : group,
                null,
                null,
                AppleAdsFixture.entity(platform, dataset, id, campaign, group));
    }

    private static String reportRow(
            AppleAdsFixture.Scenario state,
            AppleAdsFixture.Query query,
            long id,
            LocalDate day,
            boolean single,
            String country) {
        long group = AppleAdsFixture.reportGroup(query.dataset, id);
        ObjectNode out = JSON.createObjectNode();
        out.set(
                "metadata",
                AppleAdsFixture.metadata(query.platform, query.dataset, query.campaign, group, id));
        out.set(
                "metrics",
                AppleAdsFixture.metrics(
                        state, id, single ? null : day, query.platform ? country : null));
        if ("field-siblings".equals(state.mode)) {
            // Independent expected wire values; no production projection or fixture sibling helper.
            ObjectNode fields = JSON.createObjectNode();
            fields.putObject("insights")
                    .putObject("bidRecommendation")
                    .putObject("suggestedBidAmount")
                    .put("amount", "1.2300")
                    .put("currency", "USD");
            fields.putObject("other").put("enabled", true).putNull("optional");
            out.set("report_fields", fields);
        }
        return row(
                state.version,
                query.dataset + "_report_daily",
                id,
                query.dataset.equals(CAMPAIGNS) ? id : query.campaign,
                group,
                day,
                country,
                out);
    }

    private static String row(
            String version,
            String dataset,
            long id,
            long campaign,
            long group,
            LocalDate day,
            String country,
            JsonNode record) {
        return String.join(
                "|",
                dataset,
                version,
                V1.equals(version) ? AppleAdsFixture.ACCOUNT : AppleAdsFixture.ORG,
                Long.toString(id),
                campaign == 0 ? null : Long.toString(campaign),
                group == 0 ? null : Long.toString(group),
                day == null ? null : day.toString(),
                country,
                record.toString());
    }

    private List<String> args(String resource, int rate) {
        return Arrays.asList(
                "fixture_api=" + fixture.api(),
                "fixture_oauth=" + fixture.oauth(),
                "fixture_client=" + AppleAdsFixture.CLIENT,
                "fixture_secret=" + AppleAdsFixture.SECRET,
                "fixture_account=" + AppleAdsFixture.ACCOUNT,
                "fixture_org=" + AppleAdsFixture.ORG,
                "fixture_resource=" + resource,
                "fixture_start=" + fixture.first,
                "fixture_end=" + fixture.last,
                "fixture_cursor=" + fixture.last,
                "fixture_rate=" + rate,
                "fixture_page_size=2",
                "fixture_window=2",
                "fixture_max_pages=10",
                "fixture_timeout=6000",
                "fixture_operation=9000",
                "fixture_limit=1048576");
    }

    private List<String> recovery(String resource) {
        return replace(
                replace(args(resource, 100000), "fixture_timeout", "65000"),
                "fixture_operation",
                "70000");
    }

    private static List<String> replace(List<String> values, String key, String replacement) {
        return values.stream()
                .map(value -> value.startsWith(key + "=") ? key + "=" + replacement : value)
                .collect(Collectors.toList());
    }

    private static String config(String version) {
        return V1.equals(version) ? SINGLE : LEGACY;
    }

    private void reject(String version, String mode, String resource, String diagnostic)
            throws Exception {
        AppleAdsFixture.Scenario scenario = select(version, mode);
        int mark = logs().length();
        fail(run(config(version), args(resource, 100000)), mark, diagnostic, scenario);
        assertRows(List.of());
    }

    private void success(Container.ExecResult result, AppleAdsFixture.Scenario scenario) {
        assertEquals(0, result.getExitCode());
        noSecrets(logs() + result.getStdout() + result.getStderr());
        assertTrue(scenario.errors.isEmpty(), scenario.errors.toString());
    }

    private void fail(
            Container.ExecResult result,
            int mark,
            String diagnostic,
            AppleAdsFixture.Scenario scenario) {
        assertNotEquals(0, result.getExitCode());
        String text = logs().substring(mark) + result.getStdout() + result.getStderr();
        assertTrue(
                text.contains(diagnostic),
                "Expected a sanitized diagnostic containing " + diagnostic);
        noSecrets(text);
        assertTrue(scenario.errors.isEmpty(), scenario.errors.toString());
    }

    private static void noSecrets(String text) {
        assertFalse(
                text.contains(AppleAdsFixture.SECRET)
                        || text.contains(AppleAdsFixture.ACCESS_PREFIX)
                        || text.contains(AppleAdsFixture.PRIVATE_DETAIL),
                "Apple credential or error payload leaked");
    }

    private String logs() {
        return engine.getServerLogs();
    }

    /**
     * Owns normal synchronous CLI work too. A completed deadline probe keeps its peer unreleased
     * until the caller's EOF assertions; failures or unfinished work still release before cleanup.
     */
    private Container.ExecResult run(String config, List<String> options) throws Exception {
        String job = jobId();
        try (Cleanup owned = new Cleanup(fixtureScenario, false, job)) {
            return invoke(
                    job,
                    true,
                    () -> engine.executeJob(config, job, options.toArray(new String[0])),
                    120);
        } catch (Exception | AssertionError failure) {
            restoreCleanupInterrupt(failure);
            throw failure;
        }
    }

    private static String jobId() {
        return Long.toString(JOBS.incrementAndGet());
    }

    private OwnedExecution submit(String config, String job, List<String> args) throws Exception {
        return schedule(
                job, true, () -> engine.executeJob(config, job, args.toArray(new String[0])));
    }

    /**
     * Owns a native cancel/savepoint CLI result without replacing the execution generation. The
     * finite wait is new only for formerly synchronous unbounded control calls.
     */
    private Container.ExecResult control(String job, Callable<Container.ExecResult> call)
            throws Exception {
        return invoke(job, false, call, 30);
    }

    /**
     * Registers before dispatch. Only an actually exited execution may be replaced by a same-ID
     * restore; controls live in the all-command ledger without changing that generation.
     */
    private OwnedExecution schedule(
            String job, boolean execution, Callable<Container.ExecResult> call) throws Exception {
        OwnedExecution previous = invocations.get(job);
        if (execution && previous != null && previous.exited.getCount() != 0) {
            try {
                if (!previous.exited.await(5, TimeUnit.SECONDS)) {
                    throw new IOException("Apple Ads preceding invocation has not exited");
                }
            } catch (Exception failure) {
                if (unresolvedCleanup == null) unresolvedCleanup = failure;
                throw failure;
            }
        }
        OwnedExecution owned = new OwnedExecution(job, call);
        commands.add(owned);
        if (execution) invocations.put(job, owned);
        try {
            submissions.execute(owned);
        } catch (RuntimeException failure) {
            if (unresolvedCleanup == null) unresolvedCleanup = failure;
            owned.cancel(false);
            owned.run();
            throw failure;
        }
        return owned;
    }

    /**
     * Retains a failed result wait before the owning cleanup runs. A timeout/cancel flag is not
     * actual callable exit or proof that a native remote admission did not happen.
     */
    private Container.ExecResult invoke(
            String job, boolean execution, Callable<Container.ExecResult> call, int seconds)
            throws Exception {
        OwnedExecution owned = schedule(job, execution, call);
        try {
            return owned.get(seconds, TimeUnit.SECONDS);
        } catch (Exception | AssertionError failure) {
            if (unresolvedCleanup == null) unresolvedCleanup = failure;
            throw failure;
        }
    }

    private void awaitCheckpoint(String job) {
        long previous = engine.getCompletedCheckpointCount(job);
        await().atMost(30, TimeUnit.SECONDS)
                .until(() -> engine.getCompletedCheckpointCount(job) > previous);
    }

    /**
     * Requires two later regular completed checkpoints while the first decoded page remains
     * partial. SQL is a visibility observation; successful native SAVEPOINT/restore proves state.
     */
    private void awaitTwoPrefixCheckpoints(String job) throws Exception {
        for (int count = 0; count < 2; count++) {
            long previous = engine.completedCheckpoint(job, false);
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertTrue(engine.completedCheckpoint(job, false) > previous);
                                assertTrue(rows().size() > 0 && rows().size() < 128);
                            });
        }
    }

    private static List<AppleAdsFixture.Query> queries(AppleAdsFixture.Scenario scenario) {
        return scenario.events.stream()
                .filter(event -> event.parsed != null)
                .map(event -> event.parsed)
                .collect(Collectors.toList());
    }

    private static AppleAdsFixture.Event held(AppleAdsFixture.Scenario state) {
        await().atMost(45, TimeUnit.SECONDS)
                .until(() -> state.events.stream().anyMatch(call -> call.held));
        return state.events.stream().filter(call -> call.held).findFirst().orElseThrow();
    }

    /**
     * Keeps observing the real job through the latest owned execution's exit, including a restored
     * generation admitted after an old terminal status. Every result/exit join is attempted.
     */
    private void cleanup(AppleAdsFixture.Scenario state, boolean release, String... jobs)
            throws Exception {
        Throwable failure = null;
        boolean pending =
                Arrays.stream(jobs)
                        .map(invocations::get)
                        .anyMatch(command -> command != null && !command.isDone());
        if (state != null && (release || unresolvedCleanup != null || pending))
            state.release = true;
        for (String job : jobs) {
            try (AutoCloseable join = () -> settleCommands(job)) {
                awaitTerminal(job, invocations.get(job));
            } catch (Exception | AssertionError ex) {
                if (ex instanceof InterruptedException) recordCleanupInterrupt();
                failure = append(failure, ex);
            }
        }
        if (failure != null) {
            // The owning TWR will attach this aggregate to its body primary exactly once.
            unresolvedCleanup = failure;
            if (failure instanceof Exception) throw (Exception) failure;
            throw (AssertionError) failure;
        }
    }

    /**
     * Requires remote terminal observation together with the latest actual execution exit. An old
     * SAVEPOINT_DONE or initial absent response cannot stand in for the restored generation.
     */
    private void awaitTerminal(String job, OwnedExecution execution) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        boolean stopped = false;
        int absentAfterExit = 0;
        Set<String> terminal = Set.of("FAILED", "SAVEPOINT_DONE", "CANCELED", "FINISHED");
        while (System.nanoTime() < until) {
            JsonNode info = rest("/job-info/" + job, null);
            requireJob(info, job);
            String status = info.path("jobStatus").asText();
            boolean exited = execution == null || execution.exited.getCount() == 0;
            if (terminal.contains(status)) {
                if (exited) return;
                stopped = false;
                absentAfterExit = 0;
            } else if (status.isEmpty() || "UNKNOWABLE".equals(status)) {
                stopped = false;
                if (exited && ++absentAfterExit >= 2) return;
                if (!exited) absentAfterExit = 0;
            } else {
                absentAfterExit = 0;
                if (!stopped) {
                    JsonNode ack =
                            rest(
                                    "/stop-job",
                                    JSON.createObjectNode().put("jobId", job).put("force", true));
                    requireJob(ack, job);
                    stopped = true;
                }
            }
            Thread.sleep(100);
        }
        throw new IOException("Apple Ads job and invocation did not settle");
    }

    /**
     * Joins every retained control and execution for this job even after an earlier failure. The
     * caller aggregates that failure with remote status and still attempts other owned jobs.
     */
    private void settleCommands(String job) throws Exception {
        Throwable failure = null;
        for (OwnedExecution command : commands) {
            if (!job.equals(command.job)) continue;
            try {
                settle(command);
            } catch (Exception | AssertionError ex) {
                failure = append(failure, ex);
            }
        }
        if (failure instanceof Exception) throw (Exception) failure;
        if (failure != null) throw (AssertionError) failure;
    }

    /**
     * Keeps result and actual-exit joins independent. Only directly caught caller interruption is
     * recorded; the enclosing outer TWR boundary restores a suppressed signal after all closers.
     */
    private void settle(OwnedExecution command) throws Exception {
        try (AutoCloseable exit =
                () -> {
                    try {
                        if (!command.exited.await(5, TimeUnit.SECONDS)) {
                            throw new IOException("Apple Ads command did not exit");
                        }
                    } catch (InterruptedException ex) {
                        recordCleanupInterrupt();
                        throw ex;
                    }
                }) {
            try {
                command.get(10, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                recordCleanupInterrupt();
                throw ex;
            } finally {
                if (!command.isDone()) command.cancel(true);
            }
        }
    }

    /**
     * Cancels never-started queued work and joins the owned worker pool. Running native commands
     * retain their own exit proof; shutdownNow alone is never treated as settlement.
     */
    private void closeExecutor(ExecutorService executor) throws Exception {
        for (Runnable queued : executor.shutdownNow()) {
            if (queued instanceof Future<?>) ((Future<?>) queued).cancel(false);
            if (queued instanceof OwnedExecution) ((OwnedExecution) queued).run();
        }
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                throw new IOException("Apple Ads owned executor did not terminate");
            }
        } catch (InterruptedException ex) {
            recordCleanupInterrupt();
            throw ex;
        }
    }

    /**
     * Prevents SQL truncation or fixture replacement from erasing unresolved command evidence. A
     * later test cannot hide the previous case merely because its Future result is available.
     */
    private void requireSettled() throws IOException {
        if (unresolvedCleanup != null) {
            throw new IOException("Apple Ads prior cleanup is unresolved", unresolvedCleanup);
        }
    }

    private static Throwable append(Throwable primary, Throwable next) {
        if (primary == null) return next;
        if (primary != next) primary.addSuppressed(next);
        return primary;
    }

    /**
     * Records the current caller only at a direct cleanup wait/closer catch. It does not inspect
     * background causes or suppressed exception graphs to guess an interruption origin.
     */
    private void recordCleanupInterrupt() {
        cleanupInterruptedThread = Thread.currentThread();
    }

    /**
     * Called only after the enclosing body and all TWR closers have formed their final aggregate. A
     * background command's exception cause is never evidence of current-thread interruption.
     */
    private void restoreCleanupInterrupt(Throwable primary) {
        if (cleanupInterruptedThread == Thread.currentThread()) {
            cleanupInterruptedThread = null;
            if (!(primary instanceof InterruptedException)) Thread.currentThread().interrupt();
        }
    }

    /**
     * Reads only the owned engine origin with captured disconnect, finite per-I/O waits and a 64
     * KiB envelope. Native job identity and force ACK validation remain separate from terminal
     * proof.
     */
    private JsonNode rest(String path, JsonNode body) throws IOException {
        HttpURLConnection connection =
                (HttpURLConnection) engine.address(path).openConnection(Proxy.NO_PROXY);
        connection.setConnectTimeout(2000);
        connection.setReadTimeout(2000);
        connection.setInstanceFollowRedirects(false);
        ScheduledFuture<?> abort =
                restDeadlines.schedule(connection::disconnect, 2, TimeUnit.SECONDS);
        try {
            if (body != null) {
                connection.setRequestMethod("POST");
                connection.setDoOutput(true);
                connection.setRequestProperty("Content-Type", "application/json");
                byte[] request = body.toString().getBytes(StandardCharsets.UTF_8);
                connection.setFixedLengthStreamingMode(request.length);
                try (OutputStream out = connection.getOutputStream()) {
                    out.write(request);
                }
            }
            if (connection.getResponseCode() != 200) {
                throw new IOException("Apple Ads owned engine observation failed");
            }
            try (InputStream input = connection.getInputStream();
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream()) {
                byte[] block = new byte[2048];
                for (int read; (read = input.read(block)) != -1; ) {
                    if (read > 65536 - bytes.size()) {
                        throw new IOException("Apple Ads owned engine response exceeded limit");
                    }
                    bytes.write(block, 0, read);
                }
                JsonNode result = JSON.readTree(bytes.toByteArray());
                if (result == null || !result.isObject()) {
                    throw new IOException("Apple Ads owned engine returned invalid JSON");
                }
                return result;
            }
        } finally {
            connection.disconnect();
            abort.cancel(false);
        }
    }

    private static void requireJob(JsonNode response, String job) throws IOException {
        if (!job.equals(response.path("jobId").asText())) {
            throw new IOException("Apple Ads owned engine job identity changed");
        }
    }

    /**
     * Owns a test scenario's remote and host command lifetimes. A failed close poisons later reset;
     * the caller's outer TWR catch handles any directly recorded interrupt after this finalizer.
     */
    private final class Cleanup implements AutoCloseable {
        private final AppleAdsFixture.Scenario state;
        private final boolean release;
        private final String[] jobs;

        Cleanup(AppleAdsFixture.Scenario state, boolean release, String... jobs) {
            this.state = state;
            this.release = release;
            this.jobs = jobs;
        }

        @Override
        public void close() throws Exception {
            cleanup(state, release, jobs);
        }
    }

    /**
     * Tracks actual callable unwind separately from FutureTask result/cancel flags. Registration
     * happens before dispatch, and controls are retained even after another generation starts.
     */
    private final class OwnedExecution extends FutureTask<Container.ExecResult> {
        private final String job;
        private final CountDownLatch exited = new CountDownLatch(1);

        OwnedExecution(String job, Callable<Container.ExecResult> call) {
            super(call);
            this.job = job;
        }

        @Override
        public Container.ExecResult get(long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
            try {
                return super.get(timeout, unit);
            } catch (InterruptedException | ExecutionException | TimeoutException failure) {
                if (unresolvedCleanup == null) unresolvedCleanup = failure;
                throw failure;
            }
        }

        @Override
        public void run() {
            try {
                super.run();
            } finally {
                exited.countDown();
            }
        }
    }

    private AppleAdsFixture.Scenario select(String version, String mode) throws Exception {
        requireSettled();
        try (Connection connection = db();
                Statement sql = connection.createStatement()) {
            sql.execute("TRUNCATE apple_ads_rows");
        }
        fixtureScenario = fixture.select(version, mode);
        return fixtureScenario;
    }

    private Connection db() throws Exception {
        return DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    private List<String> rows() throws Exception {
        List<String> result = new ArrayList<>();
        try (Connection connection = db();
                Statement sql = connection.createStatement();
                ResultSet rows =
                        sql.executeQuery(
                                "SELECT resource, api_mode, account_id, entity_id, campaign_id, "
                                        + "ad_group_id, report_date, country_or_region, record FROM apple_ads_rows")) {
            while (rows.next()) {
                List<String> fields = new ArrayList<>();
                for (int i = 1; i <= 9; i++) {
                    fields.add(rows.getString(i));
                }
                result.add(String.join("|", fields));
            }
        }
        Collections.sort(result);
        return result;
    }

    private void assertRows(List<String> expected) throws Exception {
        List<String> sorted = new ArrayList<>(expected);
        Collections.sort(sorted);
        assertEquals(sorted, rows());
    }

    /**
     * Runs real Zeta commands with explicit argv boundaries for the synthetic secrets.
     *
     * <p>The outer test-container shell logger would otherwise format request variable values.
     */
    private class Engine extends SeaTunnelContainer {
        @Override
        protected Container.ExecResult executeCommand(
                GenericContainer<?> container, List<String> command)
                throws IOException, InterruptedException {
            return container.execInContainer(command.toArray(new String[0]));
        }

        /**
         * Exposes only this class-owned master's observed endpoint. Tests do not replace the engine
         * or access another job's endpoint through global configuration.
         */
        URL address(String path) throws IOException {
            return new URL("http", server.getHost(), server.getMappedPort(8080), path);
        }

        /**
         * Keeps the original business status call while giving its HTTP observation finite
         * ownership and exact job identity admission.
         */
        @Override
        public String getJobStatus(String job) {
            try {
                JsonNode info = rest("/job-info/" + job, null);
                requireJob(info, job);
                return info.has("jobStatus") ? info.get("jobStatus").asText() : null;
            } catch (IOException failure) {
                throw new IllegalStateException(failure);
            }
        }

        /**
         * Preserves the original first-pipeline completed counter semantics through the bounded
         * native endpoint; a counter is an observation, not a persisted savepoint receipt.
         */
        @Override
        public long getCompletedCheckpointCount(String job) {
            try {
                JsonNode overview = overview(job);
                JsonNode pipelines = overview.path("pipelines");
                return pipelines.isArray() && !pipelines.isEmpty()
                        ? pipelines.get(0).path("counts").path("completed").asLong()
                        : 0;
            } catch (IOException failure) {
                throw new IllegalStateException(failure);
            }
        }

        /**
         * Observes the existing terminal completed-point oracle. This ACK does not select or
         * persist SAVEPOINT state, and the later successful-savepoint assertion remains
         * independent.
         */
        boolean completedPipeline(String job) throws IOException {
            for (JsonNode pipeline : overview(job).path("pipelines")) {
                if ("completed-point"
                        .equals(pipeline.path("latestCompleted").path("checkpointType").asText()))
                    return true;
            }
            return false;
        }

        /**
         * Returns an exact type/status-matched native checkpoint ID. Ordinary CHECKPOINT and
         * SAVEPOINT remain separate so a recovery test cannot substitute one storage selection.
         */
        long completedCheckpoint(String job, boolean savepoint) throws IOException {
            for (JsonNode pipeline : overview(job).path("pipelines")) {
                JsonNode checkpoint =
                        pipeline.path(savepoint ? "latestSavepoint" : "latestCompleted");
                if ("COMPLETED".equals(checkpoint.path("status").asText())
                        && (savepoint ? "savepoint" : "checkpoint")
                                .equals(checkpoint.path("checkpointType").asText())) {
                    return checkpoint.path("checkpointId").asLong();
                }
            }
            return 0;
        }

        private JsonNode overview(String job) throws IOException {
            JsonNode overview = rest("/jobs/checkpoints/" + job, null);
            requireJob(overview, job);
            return overview;
        }
    }
}
