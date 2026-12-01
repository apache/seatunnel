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
package org.apache.seatunnel.e2e.connector.akeneo;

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
 * Exercises real TLS requests, persisted four-column output and native engine recovery.
 *
 * <p>Owned commands and job scopes must settle before a later fixture or SQL reset.
 */
class AkeneoSourceIT extends TestSuiteBase {
    private static final String HOST = "tenant.akeneo.test";
    private static final String ORIGIN = "https://" + HOST + ":8443";
    private static final String TRUST_PASSWORD = "fixture-trust";
    private static final String PRIVATE = "private-akeneo-provider-payload";
    private static final String TOKEN = "/api/oauth/v1/token";
    private static final String PREFIX = "/api/rest/v1/";
    private static final String PRODUCT_ROUTE = PREFIX + "products-uuid";
    private static final String CATEGORY_ROUTE = PREFIX + "categories";
    private static final String FAMILY = "tailor-é+";
    private static final String FAMILY_ROUTE = PREFIX + "families/tailor-%C3%A9%2B/variants";
    private static final String CURSOR = "opaque+/=akeneo";
    private static final String CATALOG = "/akeneo_catalog.conf";
    private static final String PRODUCTS = "/akeneo_products.conf";
    private static final String CATEGORIES = "/akeneo_categories.conf";
    private static final String VARIANTS = "/akeneo_variants.conf";
    private static final String MEASURE = "/akeneo_measure.conf";
    private static final String TERMINAL = "/akeneo_terminal.conf";
    private static final String THROTTLED = "/akeneo_throttled.conf";
    private static final AtomicLong IDS = new AtomicLong(System.currentTimeMillis());
    private static final ObjectMapper JSON = new ObjectMapper();

    @TempDir private static Path temporary;

    private final String client = UUID.randomUUID().toString();
    private final String secret = UUID.randomUUID().toString();
    private final String username = UUID.randomUUID().toString();
    private final String password = UUID.randomUUID().toString();
    private GenericContainer<?> fixture;
    private PostgreSQLContainer<?> postgres;
    private Engine engine;
    // Actual task-exit latches, not cancelled Future flags, protect the next fixture/SQL reset.
    private final List<Command> pendingCommands = new CopyOnWriteArrayList<>();
    private final ExecutorService commands =
            Executors.newFixedThreadPool(
                    3,
                    task -> {
                        Thread thread = new Thread(task, "akeneo-test-command");
                        thread.setDaemon(true);
                        return thread;
                    });
    private volatile boolean cleanupUnproven;

    /**
     * Starts isolated provider/database fixtures and the existing packaged-engine dependency
     * closure.
     *
     * <p>Suite teardown attempts every allocated owner even when startup or a later case fails.
     */
    @BeforeAll
    void startFixtures() throws Exception {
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
                        .withNetworkAliases(HOST, "wrong.akeneo.test", "redirect.akeneo.test")
                        .withExposedPorts(8080)
                        .withEnv("FIXTURE_CLIENT", client)
                        .withEnv("FIXTURE_SECRET", secret)
                        .withEnv("FIXTURE_USER", username)
                        .withEnv("FIXTURE_PASSWORD", password)
                        .withCopyFileToContainer(
                                MountableFile.forClasspathResource("akeneo_fixture.py"),
                                "/provider.py")
                        .withCopyFileToContainer(
                                MountableFile.forHostPath(temporary.resolve("provider.crt")),
                                "/akeneo-cert.pem")
                        .withCopyFileToContainer(
                                MountableFile.forHostPath(temporary.resolve("provider.key")),
                                "/akeneo-key.pem")
                        .withCommand("python", "/provider.py")
                        .waitingFor(Wait.forHttp("/ready").forPort(8080));
        fixture.start();

        postgres =
                new PostgreSQLContainer<>(DockerImageName.parse("postgres:14-alpine"))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("akeneo-db")
                        .withDatabaseName("test")
                        .withUsername("test")
                        .withPassword("test");
        postgres.start();
        try (Connection sql = sql();
                Statement query = sql.createStatement()) {
            query.execute(
                    "CREATE TABLE akeneo_rows (resource TEXT, id TEXT, parent_id TEXT, record TEXT)");
        }
        Path jdbc = DependencyJar.of(Driver.class).path();
        engine =
                new Engine(this) {
                    @Override
                    protected void executeExtraCommands(GenericContainer<?> container) {
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(temporary.resolve("trust.jks")),
                                "/tmp/akeneo.jks");
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(loggers), "/tmp/akeneo-log.properties");
                        container.withCopyFileToContainer(
                                MountableFile.forHostPath(jdbc),
                                "/tmp/seatunnel/plugins/Jdbc/lib/postgresql.jar");
                    }

                    @Override
                    protected String getJavaToolOptions() {
                        return "-Djavax.net.ssl.trustStore=/tmp/akeneo.jks -Djavax.net.ssl.trustStorePassword="
                                + TRUST_PASSWORD
                                + " -Dlog4j2.configurationFile=/tmp/akeneo-log.properties";
                    }
                };
        engine.startUp();
    }

    /**
     * Attempts all fixture shutdowns and verifies owned command threads have actually exited.
     *
     * <p>Later cleanup failures are suppressed onto the first failure instead of replacing it.
     */
    @AfterAll
    void shutdownFixtures() throws Exception {
        Throwable failure = null;
        for (Command command : pendingCommands) {
            command.cancel();
        }
        try {
            if (engine != null) {
                engine.tearDown();
            }
        } catch (Exception | AssertionError error) {
            failure = error;
        }
        try {
            if (fixture != null) {
                fixture.stop();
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
        for (Runnable queued : commands.shutdownNow()) {
            ((Command) queued).neverStarted();
        }
        try {
            assertTrue(
                    commands.awaitTermination(30, TimeUnit.SECONDS), "Owned commands did not exit");
            for (Command command : pendingCommands) {
                assertEquals(0L, command.exited.getCount());
            }
        } catch (Exception | AssertionError error) {
            failure = append(failure, error);
        }
        rethrow(failure);
    }

    @Test
    void readsExactRowsFromAllElevenResources() throws Exception {
        select("catalog");
        success(run(CATALOG, defaults()));
        List<String> expected = new ArrayList<>(products(1, 3));
        expected.add(row("categories", "furniture"));
        expected.add(row("families", FAMILY));
        expected.add(row("families", "shirts"));
        expected.add(variant("variant-left-1", FAMILY));
        expected.add(variant("variant-left-2", FAMILY));
        expected.add(variant("variant-right-1", "shirts"));
        expected.add(row("attributes", "description"));
        expected.add(row("attribute_groups", "marketing"));
        expected.add(row("association_types", "replacements"));
        expected.add(row("channels", "ecommerce"));
        expected.add(row("locales", "en_US"));
        expected.add(row("currencies", "EUR"));
        expected.add(
                row("measure_families", "Area", null, ",\"standard_unit_code\":\"SQUARE_METER\""));
        assertRows(expected);
        assertEquals(Arrays.asList("", CURSOR), valuesFor(PRODUCT_ROUTE, "search_after"));
        assertEquals(
                Arrays.asList("search_after", "search_after"),
                valuesFor(PRODUCT_ROUTE, "pagination_type"));
        assertEquals(Arrays.asList("", "2"), valuesFor(FAMILY_ROUTE, "page"));
        assertEquals(
                Collections.singletonList(""), valuesFor(PREFIX + "measurement-families", "limit"));
        for (JsonNode request : calls()) {
            assertTrue(request.path("auth").asBoolean());
        }
    }

    @Test
    void supportsTheOriginalMeasureFamilyRouteWithOffsetPagination() throws Exception {
        select("catalog");
        success(run(MEASURE, settings(ORIGIN, secret, "legacy", 2, 5, 10000, 65536, 100000)));
        assertRows(
                Arrays.asList(
                        row("measure_families", "legacy-1", null, ",\"standard\":\"PIECE\""),
                        row("measure_families", "legacy-2", null, ",\"standard\":\"PIECE\"")));
        assertEquals(
                Arrays.asList(TOKEN, PREFIX + "measure-families", PREFIX + "measure-families"),
                paths());
        assertEquals(Arrays.asList("", "2"), valuesFor(PREFIX + "measure-families", "page"));
    }

    @Test
    void refreshesAtExpirationAndReplaysARejectedPageOnce() throws Exception {
        select("expires");
        success(run(PRODUCTS, defaults()));
        assertRows(products(1, 3));
        assertEquals(Arrays.asList("password", "get", "refresh_token", "get"), kinds());

        select("refresh-on-401");
        success(run(PRODUCTS, defaults()));
        assertRows(products(1, 3));
        assertEquals(Arrays.asList("password", "get", "get", "refresh_token", "get"), kinds());
        assertEquals(Arrays.asList("", CURSOR, CURSOR), valuesFor(PRODUCT_ROUTE, "search_after"));
    }

    @Test
    void boundsTokenRetriesAndKeepsAuthFailuresDistinct() throws Exception {
        select("auth-rate");
        success(run(CATEGORIES, defaults()));
        assertRows(Collections.singletonList(row("categories", "furniture")));
        assertEquals(Arrays.asList("password", "password", "get"), kinds());
        assertTrue(
                calls().get(1).path("start_ms").asLong() - calls().get(0).path("start_ms").asLong()
                        >= 950);

        rejected(CATEGORIES, "auth-invalid", "invalid token response", 1);
        rejected(CATEGORIES, "auth-oversize", "response exceeds max_response_bytes", 1);
        rejected(CATEGORIES, "auth-drop", "token request I/O failure", 1);
        rejected(CATEGORIES, "auth-bad-refresh", "authorization: HTTP 400", 3);
        assertEquals(Arrays.asList("password", "get", "refresh_token"), kinds());
        rejected(CATEGORIES, "auth-repeated-401", "HTTP 401 after one token renewal", 4);
        rejected(CATEGORIES, "forbidden", "categories: HTTP 403", 2);
        rejected(CATEGORIES, "missing", "categories: HTTP 404", 2);
    }

    @Test
    void validatesContinuationsWithoutUsingTheirUrlAsARequestTarget() throws Exception {
        select("empty-next");
        success(run(PRODUCTS, defaults()));
        assertRows(products(2, 3));
        assertEquals(Arrays.asList("", CURSOR), valuesFor(PRODUCT_ROUTE, "search_after"));

        rejected(PRODUCTS, "foreign", "invalid continuation origin, route or pagination scope", 2);
        rejected(
                PRODUCTS,
                "with-userinfo",
                "invalid continuation origin, route or pagination scope",
                2);
        rejected(
                PRODUCTS,
                "query-change",
                "invalid continuation origin, route or pagination scope",
                2);
        rejected(
                CATEGORIES,
                "page-skip",
                "invalid continuation origin, route or pagination scope",
                2);
        rejected(
                CATEGORIES,
                "limit-change",
                "invalid continuation origin, route or pagination scope",
                2);
        rejected(
                VARIANTS,
                "wrong-parent",
                "invalid continuation origin, route or pagination scope",
                3);

        select("cursor-loop");
        int mark = engine.getServerLogs().length();
        failure(run(PRODUCTS, defaults()), mark, "repeated search-after cursor");
        assertEquals(Arrays.asList(TOKEN, PRODUCT_ROUTE, PRODUCT_ROUTE), paths());
        select("catalog");
        mark = engine.getServerLogs().length();
        failure(
                run(PRODUCTS, settings(ORIGIN, secret, "current", 2, 1, 10000, 65536, 100000)),
                mark,
                "max_pages reached with a continuation");
        assertRows(Collections.emptyList());
        assertEquals(Arrays.asList(TOKEN, PRODUCT_ROUTE), paths());
    }

    @Test
    void verifiesTransportTrustAndDiscardsSensitiveErrorPayloads() throws Exception {
        rejected(CATEGORIES, "auth-redirect", "authorization: HTTP 302", 1);
        rejected(CATEGORIES, "redirect", "categories: HTTP 302", 2);
        rejected(CATEGORIES, "oversize", "response exceeds max_response_bytes", 2);
        rejected(CATEGORIES, "bad-json", "invalid JSON response", 2);
        rejected(CATEGORIES, "invalid-envelope", "invalid collection response", 2);

        select("catalog");
        int mark = engine.getServerLogs().length();
        String wrong = UUID.randomUUID().toString();
        Container.ExecResult badAuth =
                run(CATEGORIES, settings(ORIGIN, wrong, "current", 2, 5, 10000, 65536, 100000));
        failure(badAuth, mark, "authorization: HTTP 401");
        assertFalse(
                (engine.getServerLogs().substring(mark) + badAuth.getStdout() + badAuth.getStderr())
                        .contains(wrong));
        assertFalse(calls().get(0).path("auth").asBoolean());
        assertRows(Collections.emptyList());

        select("catalog");
        mark = engine.getServerLogs().length();
        failure(
                run(
                        CATEGORIES,
                        settings(
                                "https://wrong.akeneo.test:8443",
                                secret,
                                "current",
                                2,
                                5,
                                10000,
                                65536,
                                100000)),
                mark,
                "TLS peer verification");
        assertTrue(calls().isEmpty());
        assertRows(Collections.emptyList());
    }

    @Test
    void retriesReadOnlyFailuresAndBoundsRetryTime() throws Exception {
        select("retry");
        success(run(CATEGORIES, defaults()));
        assertRows(Collections.singletonList(row("categories", "furniture")));
        JsonNode wire = calls();
        assertEquals(4, wire.size());
        assertTrue(
                wire.get(2).path("start_ms").asLong() - wire.get(1).path("start_ms").asLong()
                        >= 950);
        rejected(CATEGORIES, "busy", "HTTP 503 after 3 attempts", 4);
        rejected(CATEGORIES, "long-retry", "retry delay exceeds the remaining deadline", 2);
    }

    @Test
    void closesStalledTricklingAndCanceledRequests() throws Exception {
        for (String mode : Arrays.asList("stall", "trickle")) {
            select(mode);
            int mark = engine.getServerLogs().length();
            failure(
                    run(CATEGORIES, settings(ORIGIN, secret, "current", 2, 5, 2700, 65536, 100000)),
                    mark,
                    "page deadline exceeded");
            awaitClose(1, 10000);
            assertRows(Collections.emptyList());
        }
        select("cancel");
        String job = nextJob();
        try (JobScope ignored = scope(job)) {
            CompletableFuture<Container.ExecResult> running =
                    submit(CATEGORIES, job, recovery(2, 100000));
            awaitHold(1);
            awaitCheckpoint(job);
            success(engine.cancelJob(job));
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> "CANCELED".equals(engine.getJobStatus(job)));
            running.get(45, TimeUnit.SECONDS);
            awaitClose(1, 45000);
            assertRows(Collections.emptyList());
        }
    }

    @Test
    void restoresTheFirstPendingRequestFromANewCheckpoint() throws Exception {
        select("hold-auth");
        String job = nextJob();
        List<String> options = recovery(2, 100000);
        try (JobScope ignored = scope(job)) {
            CompletableFuture<Container.ExecResult> running = submit(CATEGORIES, job, options);
            awaitHold(0);
            awaitCheckpoint(job);
            assertRows(Collections.emptyList());
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            awaitClose(0, 45000);
            control("/release");
            success(engine.restoreJob(CATEGORIES, job, options.toArray(new String[0])));
            assertRows(Collections.singletonList(row("categories", "furniture")));
            assertEquals(Arrays.asList("password", "password", "get"), kinds());
        }
    }

    @Test
    void restoresAnOffsetAndRejectsAChangedSourceScope() throws Exception {
        select("hold-offset");
        String job = nextJob();
        String changed = nextJob();
        List<String> options = recovery(2, 100000);
        try (JobScope ignored = scope(job, changed)) {
            CompletableFuture<Container.ExecResult> running = submit(CATEGORIES, job, options);
            awaitHold(2);
            await().atMost(25, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    assertRows(
                                            Collections.singletonList(
                                                    row("categories", "category-1"))));
            awaitCheckpoint(job);
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            awaitClose(2, 45000);
            int mark = engine.getServerLogs().length();
            failure(
                    engine.restoreJobWithCheckpoint(CATEGORIES, job, changed, recovery(3, 100000)),
                    mark,
                    "checkpoint does not match the configured source scope");
            assertEquals(3, calls().size());
            control("/release");
            success(engine.restoreJob(CATEGORIES, job, options.toArray(new String[0])));
            assertRows(
                    Arrays.asList(
                            row("categories", "category-1"), row("categories", "category-2")));
            assertEquals(Arrays.asList("", "2", "2"), valuesFor(CATEGORY_ROUTE, "page"));
            assertEquals(Arrays.asList("password", "get", "get", "password", "get"), kinds());
        }
    }

    @Test
    void resumesFromTheSavedOpaqueProductCursor() throws Exception {
        select("hold-cursor");
        String job = nextJob();
        List<String> options = recovery(2, 100000);
        try (JobScope ignored = scope(job)) {
            CompletableFuture<Container.ExecResult> running = submit(PRODUCTS, job, options);
            awaitHold(2);
            await().atMost(25, TimeUnit.SECONDS).untilAsserted(() -> assertRows(products(1, 2)));
            awaitCheckpoint(job);
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            awaitClose(2, 45000);
            control("/release");
            success(engine.restoreJob(PRODUCTS, job, options.toArray(new String[0])));
            assertRows(products(1, 3));
            assertEquals(
                    Arrays.asList("", CURSOR, CURSOR), valuesFor(PRODUCT_ROUTE, "search_after"));
            assertEquals(Arrays.asList("password", "get", "get", "password", "get"), kinds());
        }
    }

    @Test
    void restoresAChildPageWithoutExportingFamilyRecords() throws Exception {
        select("hold-child");
        String job = nextJob();
        List<String> options = recovery(2, 100000);
        try (JobScope ignored = scope(job)) {
            CompletableFuture<Container.ExecResult> running = submit(VARIANTS, job, options);
            awaitHold(3);
            await().atMost(25, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    assertRows(
                                            Collections.singletonList(
                                                    variant("variant-left-1", FAMILY))));
            awaitCheckpoint(job);
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            awaitClose(3, 45000);
            control("/release");
            success(engine.restoreJob(VARIANTS, job, options.toArray(new String[0])));
            assertRows(
                    Arrays.asList(
                            variant("variant-left-1", FAMILY),
                            variant("variant-left-2", FAMILY),
                            variant("variant-right-1", "shirts")));
            assertEquals(Arrays.asList("", "2", "2"), valuesFor(FAMILY_ROUTE, "page"));
            assertEquals(Arrays.asList("", "", "2"), valuesFor(PREFIX + "families", "page"));
        }
    }

    @Test
    void rejectsAChangedSavedPageAndResumesTheUnchangedPageExactly() throws Exception {
        select("long-page");
        String job = nextJob();
        String mismatch = nextJob();
        List<String> fast = recovery(50, 100000);
        try (JobScope ignored = scope(job, mismatch)) {
            CompletableFuture<Container.ExecResult> running =
                    submit(PRODUCTS, job, recovery(50, 2));
            await().atMost(40, TimeUnit.SECONDS).until(() -> rows().size() >= 4);
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            List<String> committed = rows();
            assertTrue(
                    committed.size() > 0 && committed.size() < 50,
                    "Savepoint must stop within a page");
            control("/change?value=1");
            int mark = engine.getServerLogs().length();
            failure(
                    engine.restoreJobWithCheckpoint(PRODUCTS, job, mismatch, fast),
                    mark,
                    "saved page has changed");
            assertRows(committed);
            control("/change?value=0");
            success(engine.restoreJob(PRODUCTS, job, fast.toArray(new String[0])));
            assertRows(products(1, 51));
            assertEquals(Arrays.asList("", "", ""), valuesFor(PRODUCT_ROUTE, "search_after"));
        }
    }

    @Test
    void restoresTheCompletedSourceWithoutReauthenticating() throws Exception {
        select("catalog");
        String job = nextJob();
        String restored = nextJob();
        try (JobScope ignored = scope(job, restored)) {
            CompletableFuture<Container.ExecResult> running = submit(TERMINAL, job, recovery(2, 4));
            await().atMost(40, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertRows(
                                        Collections.singletonList(row("categories", "furniture")));
                                assertEquals("RUNNING", engine.getJobStatus(job));
                                assertTrue(engine.hasTerminalAndPeriodicCheckpoints(job));
                            });
            // The bounded pipeline has already closed its coordinator. A new job-wide
            // savepoint cannot include it; restore its completed-point and the live
            // pipeline's periodic checkpoint retained by the fixture on cancellation.
            success(engine.cancelJob(job));
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> "CANCELED".equals(engine.getJobStatus(job)));
            running.get(60, TimeUnit.SECONDS);
            success(engine.restoreJobWithCheckpoint(TERMINAL, job, restored, recovery(2, 100000)));
            assertEquals(Arrays.asList(TOKEN, CATEGORY_ROUTE), paths());
            assertRows(Collections.singletonList(row("categories", "furniture")));
        }
    }

    /**
     * Two checkpoint completions must occur during a decoded page before a real partial savepoint.
     *
     * <p>One same-ID SAVEPOINT restore then reconciles append-only SQL rows; batch size one is not
     * a transactional periodic-checkpoint receipt or a second savepoint clone.
     */
    @Test
    void checkpointsWithinADecodedPageAndRestoresItsAcceptedOffset() throws Exception {
        select("checkpoint-page");
        String job = nextJob();
        try (JobScope ignored = scope(job)) {
            CompletableFuture<Container.ExecResult> running =
                    submit(THROTTLED, job, recovery(64, 1));
            await().atMost(40, TimeUnit.SECONDS).until(() -> !rows().isEmpty());
            long completed = engine.getCompletedCheckpointCount(job);
            await().atMost(20, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                int count = rows().size();
                                return count > 0
                                        && count < 64
                                        && engine.getCompletedCheckpointCount(job) >= completed + 2;
                            });
            success(engine.savepointJob(job));
            success(running.get(60, TimeUnit.SECONDS));
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> "SAVEPOINT_DONE".equals(engine.getJobStatus(job)));
            List<String> stopped = rows();
            assertTrue(stopped.size() > 0 && stopped.size() < 64);
            assertRows(products(1, stopped.size() + 1));
            assertEquals(Arrays.asList(TOKEN, PRODUCT_ROUTE), paths());

            // SAVEPOINT mode restores the original ID; FINISHED may delete that checkpoint later.
            success(engine.restoreJob(THROTTLED, job, recovery(64, 100000).toArray(new String[0])));
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> "FINISHED".equals(engine.getJobStatus(job)));
            assertRows(products(1, 65));
            assertEquals(64, rows().size());
            assertEquals(Arrays.asList("", ""), valuesFor(PRODUCT_ROUTE, "search_after"));
            assertEquals(Arrays.asList("password", "get", "password", "get"), kinds());
        }
    }

    /**
     * Real TLS responses retain long field names, native numeric scale and byte encoding behavior.
     *
     * <p>These modest compatibility cases do not measure heap or independently fail old cache
     * reuse.
     */
    @Test
    void preservesEncodedLongNameValuesAndRejectsMalformedUtf8() throws Exception {
        String key = String.join("", Collections.nCopies(2048, "k"));
        List<String> expected =
                Arrays.asList(
                        row(
                                "categories",
                                "encoding-one",
                                null,
                                ",\""
                                        + key
                                        + "a\":{\"values\":[null,true,\"café 雪\"]},\"amount\":12.3400"),
                        row("categories", "encoding-two", null, ",\"" + key + "b\":\"second\""));
        for (String mode : Arrays.asList("encoding-utf8", "encoding-utf16")) {
            select(mode);
            success(run(CATEGORIES, defaults()));
            assertRows(expected);
            assertEquals(Arrays.asList(TOKEN, CATEGORY_ROUTE), paths());
        }
        select("encoding-invalid");
        int mark = engine.getServerLogs().length();
        failure(run(CATEGORIES, defaults()), mark, "invalid JSON response");
        assertRows(Collections.emptyList());
        assertEquals(Arrays.asList(TOKEN, CATEGORY_ROUTE), paths());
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
                                "SAN=dns:" + HOST + ",dns:redirect.akeneo.test",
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
                failure.addSuppressed(cleanup);
                if (cleanup instanceof InterruptedException
                        && !(failure instanceof InterruptedException)) {
                    Thread.currentThread().interrupt();
                }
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
        return settings(ORIGIN, secret, "current", 2, 5, 10000, 65536, 100000);
    }

    private List<String> recovery(int size, int rate) {
        return settings(ORIGIN, secret, "current", size, 5, 60000, 65536, rate);
    }

    private List<String> settings(
            String origin,
            String clientSecret,
            String measurement,
            int size,
            int maxPages,
            int deadline,
            int bytes,
            int rate) {
        return Arrays.asList(
                "fixture_origin=" + origin,
                "fixture_client=" + client,
                "fixture_secret=" + clientSecret,
                "fixture_user=" + username,
                "fixture_password=" + password,
                "fixture_measurement=" + measurement,
                "fixture_size=" + size,
                "fixture_max_pages=" + maxPages,
                "fixture_deadline=" + deadline,
                "fixture_bytes=" + bytes,
                "fixture_rate=" + rate);
    }

    private void rejected(String config, String mode, String message, int observed)
            throws Exception {
        select(mode);
        int mark = engine.getServerLogs().length();
        failure(run(config, defaults()), mark, message);
        assertEquals(observed, calls().size());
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
        String encoded =
                Base64.getEncoder()
                        .encodeToString(
                                (client + ":" + secret).getBytes(StandardCharsets.US_ASCII));
        assertFalse(
                logs.contains(username)
                        || logs.contains(password)
                        || logs.contains(secret)
                        || logs.contains("akeneo-private-access-")
                        || logs.contains("akeneo-private-refresh-")
                        || logs.contains(encoded)
                        || logs.contains(PRIVATE)
                        || logs.contains(CURSOR),
                "Provider data or credentials leaked");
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
            throw new IllegalStateException("Previous Akeneo test command cleanup was not proven");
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
                    "Refusing fixture reset while Akeneo cleanup is unproven");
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

    private void select(String mode) throws Exception {
        ensureQuiescent();
        control("/select?mode=" + mode);
        try (Connection sql = sql();
                Statement statement = sql.createStatement()) {
            statement.execute("TRUNCATE TABLE akeneo_rows");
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
                        throw new IOException("Akeneo test REST response exceeded its budget");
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
                                "SELECT resource, id, parent_id, record FROM akeneo_rows")) {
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

    private List<String> kinds() throws Exception {
        List<String> result = new ArrayList<>();
        for (JsonNode entry : calls()) {
            result.add(entry.path("kind").asText());
        }
        return result;
    }

    private static List<String> products(int first, int end) {
        return IntStream.range(first, end)
                .mapToObj(AkeneoSourceIT::product)
                .collect(Collectors.toList());
    }

    private static String product(int number) {
        String uuid = String.format(Locale.ROOT, "7dc8455f-c25d-4114-a018-%012d", number);
        return "products|"
                + uuid
                + "|null|{\"uuid\":\""
                + uuid
                + "\",\"identifier\":"
                + (number == 1 ? "null" : "\"sku-" + number + "\"")
                + ",\"values\":{\"title\":[{\"locale\":\"fr_FR\",\"scope\":\"ecommerce\",\"data\":\"café 雪\"},"
                + "{\"locale\":\"en_US\",\"scope\":null,\"data\":null}]},"
                + "\"version\":1234567890123456789012345678901234567890,"
                + "\"amount\":9876543210987654321.123456789012345678900}";
    }

    private static String row(String resource, String id) {
        return row(resource, id, null, "");
    }

    private static String variant(String id, String family) {
        return row("family_variants", id, family, "");
    }

    private static String row(String resource, String id, String family, String extra) {
        return resource
                + "|"
                + id
                + "|"
                + family
                + "|{\"code\":\""
                + id
                + "\",\"labels\":{\"fr_FR\":\"café 雪\",\"en_US\":null}"
                + extra
                + "}";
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
                    throw new InterruptedException("Owned Akeneo command cancelled before start");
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
            Throwable failure = null;
            List<Command> owned =
                    pendingCommands.stream()
                            .filter(command -> jobs.contains(command.job))
                            .collect(Collectors.toList());
            // A normally returned deadline probe must observe the client's close, not a test
            // release.
            // An unfinished command still releases its peer before cleanup waits or cancellation.
            if (releaseGates || owned.stream().anyMatch(command -> !command.result.isDone())) {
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
            rethrow(failure);
        }
    }

    private static Throwable append(Throwable primary, Throwable next) {
        if (primary == null) {
            return next;
        }
        primary.addSuppressed(next);
        return primary;
    }

    private static void rethrow(Throwable failure) throws Exception {
        if (failure != null && !(failure instanceof InterruptedException)) {
            // Restore only an interrupt hidden beneath another primary, after all cleanup attempts.
            for (Throwable suppressed : failure.getSuppressed()) {
                if (suppressed instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        if (failure instanceof AssertionError) {
            throw (AssertionError) failure;
        }
        if (failure instanceof Exception) {
            throw (Exception) failure;
        }
    }

    /**
     * Uses the real engine CLI/mapped REST contract without modifying shared container utilities.
     *
     * <p>Force-stop acknowledgement is followed by terminal observation, never treated as storage.
     */
    private static class Engine extends SeaTunnelContainer {
        private final AkeneoSourceIT owner;

        private Engine(AkeneoSourceIT owner) {
            this.owner = owner;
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

        boolean hasTerminalAndPeriodicCheckpoints(String job) {
            boolean terminal = false;
            boolean periodic = false;
            JsonNode pipelines = rest("/jobs/checkpoints/" + job, null).path("pipelines");
            for (JsonNode pipeline : pipelines) {
                String type = pipeline.path("latestCompleted").path("checkpointType").asText();
                terminal |= "completed-point".equals(type);
                periodic |= "checkpoint".equals(type);
            }
            return pipelines.size() == 2 && terminal && periodic;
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
                throw new IOException("Owned Akeneo CLI command exceeded its wait budget", error);
            } catch (ExecutionException error) {
                Throwable cause = error.getCause();
                if (cause instanceof AssertionError) {
                    throw (AssertionError) cause;
                }
                if (cause instanceof IOException) {
                    throw (IOException) cause;
                }
                if (cause instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                    throw (InterruptedException) cause;
                }
                throw new IOException("Owned Akeneo CLI command failed", cause);
            }
        }

        private JsonNode rest(String path, ObjectNode body) {
            try {
                return request(
                        new URL("http", server.getHost(), server.getMappedPort(8080), path), body);
            } catch (IOException error) {
                throw new IllegalStateException("Akeneo test master request failed", error);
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
}
