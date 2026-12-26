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

package org.apache.seatunnel.e2e.connector.adjust;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.AbstractTestContainer;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.util.ContainerUtil;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Exercises installed daily-report jobs against an owned HTTP/TLS fixture, with exact rows and
 * native checkpoint/savepoint evidence kept separate from nontransactional Console visibility.
 */
@Execution(ExecutionMode.SAME_THREAD)
class AdjustSourceIT extends TestSuiteBase implements TestResource {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String HOST = "adjust-report-fixture";
    private static final String ORIGIN = "http://" + HOST + ":8080";
    private static final String TEST_TOKEN = "adjust-fixture-report-access-597";
    private static final String PRIVATE_DIAGNOSTIC = "adjust-fixture-private-error-258";

    private GenericContainer<?> server;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        Path tls = Files.createTempDirectory("adjust-report-tls-");
        try {
            generateCertificate(tls);
            server =
                    new GenericContainer<>(DockerImageName.parse("python:3.11-alpine"))
                            .withNetwork(NETWORK)
                            .withNetworkAliases(HOST)
                            .withExposedPorts(8080)
                            .withCopyFileToContainer(
                                    MountableFile.forHostPath(
                                            ContainerUtil.getResourcesFile(
                                                            "/adjust_reports_fixture.py")
                                                    .toPath()),
                                    "/adjust_reports_fixture.py")
                            .withCopyFileToContainer(
                                    MountableFile.forHostPath(tls.resolve("certificate.pem")),
                                    "/fixture.pem")
                            .withCopyFileToContainer(
                                    MountableFile.forHostPath(tls.resolve("certificate.key")),
                                    "/fixture.key")
                            .withCommand("python", "/adjust_reports_fixture.py")
                            .waitingFor(Wait.forHttp("/health").forStatusCode(200));
            server.start();
        } finally {
            Files.deleteIfExists(tls.resolve("report.p12"));
            Files.deleteIfExists(tls.resolve("certificate.pem"));
            Files.deleteIfExists(tls.resolve("certificate.key"));
            Files.deleteIfExists(tls);
        }
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (server != null) {
            server.close();
        }
    }

    @TestTemplate
    void exportsTypedDynamicColumnsAndSkipsEmptyDays(TestContainer engine) throws Exception {
        calendarStable(
                ZoneOffset.UTC, () -> exportsTypedDynamicColumnsAndSkipsEmptyDaysAttempt(engine));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void anchorsInclusionOfTodayInTheRequestedOffset(TestContainer engine) throws Exception {
        calendarStable(
                ZoneOffset.of("+05:30"),
                () -> anchorsInclusionOfTodayInTheRequestedOffsetAttempt(engine));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void rejectsInvalidSelectionBeforeHttp(TestContainer engine) throws Exception {
        reset(modes(null));
        LocalDate day = previousDay();
        ObjectNode overlap = options(day);
        overlap.putArray("additional_metrics").add("installs");
        fail(engine, overlap, "names must be unique");
        fail(
                engine,
                options(day).put("utc_offset", "America/New_York"),
                "utc_offset must be a fixed");
        fail(engine, options(day).put("start_date", "2026-02-29"), "start_date must be a valid");
        fail(engine, options(day.minusYears(12)), "at most 3660 report days");
        fail(
                engine,
                options(day).put("allow_insecure_http", false),
                "base_url must be an HTTPS origin");
        ObjectNode unknownScale = options(day);
        unknownScale.putObject("metric_scales").put("missing_metric", "8");
        fail(engine, unknownScale, "metric_scales must reference selected metrics");
        Assertions.assertEquals(0, calls().size());
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void rejectsPartialAndNonadvancingDailyReportsAtomically(TestContainer engine)
            throws Exception {
        String[][] scenarios = {
            {"pagination", "unsupported pagination"},
            {"warning", "report contains warnings"},
            {"shape", "rows must be an array"},
            {"malformed", "invalid JSON report"},
            {"stale", "row day does not match"},
            {"repeated", "repeats a dimension group"},
            {"precision", "does not fit the configured decimal"},
            {"exponent", "does not fit the configured decimal"},
            {"huge", "report body exceeds 8 MiB"}
        };
        for (String[] scenario : scenarios) {
            reset(modes(scenario[0]));
            String output = fail(engine, options(previousDay()), scenario[1]);
            Assertions.assertTrue(records(output).isEmpty(), scenario[0]);
            Assertions.assertEquals(1, calls().size(), scenario[0]);
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void retriesOnlyBoundedStatusesAndHonorsBothRetryAfterForms(TestContainer engine)
            throws Exception {
        calendarStable(
                ZoneOffset.UTC,
                () -> retriesOnlyBoundedStatusesAndHonorsBothRetryAfterFormsAttempt(engine));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void rejectsBadAuthRedirectsAndAnUntrustedPeer(TestContainer engine) throws Exception {
        LocalDate day = previousDay();
        reset(modes(null));
        fail(engine, options(day).put("token", TEST_TOKEN + "-invalid"), "unexpected HTTP 401");
        Assertions.assertEquals(1, calls().size());
        Assertions.assertFalse(calls().path(0).path("bearer").asBoolean());

        for (String mode : Arrays.asList("403", "redirect")) {
            reset(modes(mode));
            fail(engine, options(day), "unexpected HTTP " + ("403".equals(mode) ? "403" : "307"));
            Assertions.assertEquals(1, calls().size());
        }

        reset(modes(null));
        fail(
                engine,
                options(day)
                        .put("base_url", "https://" + HOST + ":8443")
                        .put("allow_insecure_http", false),
                "TLS transport failed");
        Assertions.assertEquals(0, calls().size());
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void disconnectsAtTheTotalDeadlineEvenWhenBytesContinue(TestContainer engine) throws Exception {
        for (String mode : Arrays.asList("hold", "drip")) {
            reset(modes(mode));
            String output =
                    fail(
                            engine,
                            options(previousDay()).put("request_timeout_ms", 1500),
                            "report day deadline exceeded");
            Assertions.assertTrue(records(output).isEmpty());
            Awaitility.await()
                    .atMost(8, TimeUnit.SECONDS)
                    .until(() -> calls().path(0).path("closed_after").isNumber());
            Assertions.assertEquals(1, calls().size());
            Assertions.assertTrue(calls().path(0).path("closed_after").asLong() < 5000);
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void cancelsTheActiveReportBeforeItsDeadline(TestContainer engine) throws Exception {
        reset(modes("hold"));
        Path file = jobFile(options(previousDay()).put("request_timeout_ms", 120000), false, false);
        String id = newId();
        ExecutorService submit = Executors.newSingleThreadExecutor();
        Future<Container.ExecResult> work = null;
        Throwable primary = null;
        try {
            work = submit.submit(() -> engine.executeJob(conf(file), id));
            Awaitility.await()
                    .atMost(90, TimeUnit.SECONDS)
                    .until(() -> calls().path(0).path("held").asBoolean());
            good(engine.cancelJob(id));
            awaitStatus(engine, id, "CANCELED");
            work.get(60, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(12, TimeUnit.SECONDS)
                    .until(() -> calls().path(0).path("closed_after").isNumber());
            Assertions.assertEquals(1, calls().size());
            Assertions.assertTrue(calls().path(0).path("closed_after").asLong() < 120000);
        } catch (Exception | Error failure) {
            primary = failure;
            throw failure;
        } finally {
            cleanup(engine, submit, primary, Arrays.asList(file), new ActiveJob(id, work));
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void restoresAnInFlightDayAndRejectsChangedReportParameters(TestContainer engine)
            throws Exception {
        calendarStable(
                ZoneOffset.UTC,
                () -> restoresAnInFlightDayAndRejectsChangedReportParametersAttempt(engine));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void terminalRestoreDoesNotRequeryCompletedDays(TestContainer engine) throws Exception {
        calendarStable(
                ZoneOffset.UTC, () -> terminalRestoreDoesNotRequeryCompletedDaysAttempt(engine));
    }

    /**
     * Verifies decoded-row handoff and the exact prefix selected by a completed native savepoint.
     * Console rows are accepted-output observations, not transactional checkpoint commit receipts.
     */
    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK})
    void checkpointsDecodedRowsAndVerifiesTheWholeRefetchedDay(TestContainer engine)
            throws Exception {
        calendarStable(ZoneOffset.UTC, () -> decodedDayAttempt(engine));
    }

    private void decodedDayAttempt(TestContainer engine) throws Exception {
        LocalDate day = previousDay();
        // SAVEPOINT restore reuses its source job id. A finished restore deletes that job's stored
        // points, so positive and changed-tail controls each own a fresh scan and one savepoint.
        for (boolean changeTail : new boolean[] {false, true}) {
            reset(modes("decoded"));
            Path file = jobFile(options(day), true, false);
            String config =
                    new String(Files.readAllBytes(file), StandardCharsets.UTF_8)
                            .replace(
                                    "checkpoint.interval = 1000",
                                    "checkpoint.interval = 1000\n"
                                            + "  checkpoint.timeout = 5000\n  read_limit.rows_per_second = 1");
            Files.write(file, config.getBytes(StandardCharsets.UTF_8));
            String id = newId();
            ExecutorService submit = Executors.newSingleThreadExecutor();
            Future<Container.ExecResult> initial = null;
            Future<Container.ExecResult> resumed = null;
            Throwable primary = null;
            try {
                String before = engine.getServerLogs();
                initial = submit.submit(() -> engine.executeJob(conf(file), id));
                Awaitility.await()
                        .atMost(90, TimeUnit.SECONDS)
                        .until(() -> records(fresh(engine, before)).size() >= 2);
                nextCheckpoint(engine, id);
                nextCheckpoint(engine, id);
                Assertions.assertEquals(1, calls().size());
                Assertions.assertTrue(records(fresh(engine, before)).size() < 40);
                good(engine.savepointJob(id));
                awaitStatus(engine, id, "SAVEPOINT_DONE");
                good(initial.get(60, TimeUnit.SECONDS));
                List<String[]> prefix = records(fresh(engine, before));
                Assertions.assertTrue(prefix.size() >= 2 && prefix.size() < 40);
                Assertions.assertEquals(1, calls().size());
                if (changeTail) {
                    request("/control/change", "");
                }

                String resume = engine.getServerLogs();
                resumed = submit.submit(() -> engine.restoreJob(conf(file), id));
                Container.ExecResult result = resumed.get(90, TimeUnit.SECONDS);
                if (changeTail) {
                    Assertions.assertNotEquals(0, result.getExitCode());
                    String diagnostics = join(result, fresh(engine, resume));
                    Assertions.assertTrue(diagnostics.contains("checkpointed report day changed"));
                    Assertions.assertTrue(records(diagnostics).isEmpty());
                } else {
                    good(result);
                    List<String[]> suffix = records(result, fresh(engine, resume));
                    Assertions.assertEquals(40 - prefix.size(), suffix.size());
                    List<String[]> all = new ArrayList<>(prefix);
                    all.addAll(suffix);
                    Assertions.assertEquals(40, all.size());
                    for (int i = 0; i < 40; i++) {
                        Assertions.assertArrayEquals(
                                new String[] {
                                    day.toString(),
                                    String.format(Locale.ROOT, "group-%02d Café 東京", i),
                                    Integer.toString(i + 1)
                                },
                                all.get(i));
                    }
                }
                Assertions.assertEquals(2, calls().size());
                Assertions.assertEquals("utf16", calls().path(0).path("encoding").asText());
                Assertions.assertEquals("utf8", calls().path(1).path("encoding").asText());
            } catch (Exception | Error failure) {
                primary = failure;
                throw failure;
            } finally {
                cleanup(
                        engine,
                        submit,
                        primary,
                        Arrays.asList(file),
                        new ActiveJob(id, resumed == null ? initial : resumed));
            }
        }
        reset(modes("bad_utf8"));
        String malformed = fail(engine, options(day), "invalid JSON report");
        Assertions.assertTrue(records(malformed).isEmpty());
        Assertions.assertEquals(1, calls().size());
    }

    private void exportsTypedDynamicColumnsAndSkipsEmptyDaysAttempt(TestContainer engine)
            throws Exception {
        LocalDate today = LocalDate.now(ZoneOffset.UTC);
        LocalDate start = today.minusDays(4);
        ObjectNode script = modes("gzip");
        script.putObject("days")
                .put(start.plusDays(1).toString(), "204")
                .put(start.plusDays(2).toString(), "empty")
                .put(start.plusDays(3).toString(), "deflate");
        reset(script);
        ObjectNode selection = options(start);
        selection
                .putArray("dimensions")
                .add("app")
                .add("country")
                .add("campaign_id_network")
                .add("day");
        selection.putArray("metrics").add("installs").add("network_cost");
        selection.putArray("additional_metrics").add("purchase_renewals");
        List<String[]> records = exportedRecords(engine, selection);
        Assertions.assertEquals(4, records.size());
        for (int i = 0; i < 4; i += 2) {
            LocalDate expected = start.plusDays(i == 0 ? 0 : 3);
            String[] fields = records.get(i);
            Assertions.assertEquals(7, fields.length, Arrays.toString(fields));
            Assertions.assertArrayEquals(
                    new String[] {
                        expected.toString(),
                        "Café 東京",
                        "DE",
                        "9007199254740993",
                        "9223372036854775808"
                    },
                    Arrays.copyOf(fields, 5));
            decimalEquals("21.000000000000000137", fields[5]);
            decimalEquals("-3.141592653589793238", fields[6]);
            String[] sparse = records.get(i + 1);
            Assertions.assertArrayEquals(
                    new String[] {expected.toString(), "", "JP", "", "", ""},
                    Arrays.copyOf(sparse, 6));
            decimalEquals("0", sparse[6]);
        }
        JsonNode calls = calls();
        Assertions.assertEquals(4, calls.size());
        for (int i = 0; i < 4; i++) {
            assertRequest(
                    calls.path(i),
                    start.plusDays(i),
                    "+00:00",
                    "app,country,campaign_id_network,day",
                    "installs,network_cost,purchase_renewals");
        }
    }

    private void anchorsInclusionOfTodayInTheRequestedOffsetAttempt(TestContainer engine)
            throws Exception {
        ZoneOffset offset = ZoneOffset.of("+05:30");
        LocalDate day = LocalDate.now(offset);

        reset(modes(null));
        ObjectNode report = options(day).put("utc_offset", offset.getId());
        Assertions.assertTrue(succeed(engine, report).isEmpty());
        Assertions.assertEquals(0, calls().size());

        reset(modes(null));
        List<String[]> rows = succeed(engine, report.put("until_today", true));
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(day.toString(), rows.get(0)[0]);
        Assertions.assertEquals(1, calls().size());
        assertRequest(calls().path(0), day, "+05:30", "app,day", "installs");
    }

    private void retriesOnlyBoundedStatusesAndHonorsBothRetryAfterFormsAttempt(TestContainer engine)
            throws Exception {
        ObjectNode script = modes(null);
        script.putArray("sequence").add("429").add("date_retry").add("gzip");
        reset(script);
        LocalDate day = previousDay();
        Assertions.assertEquals(1, succeed(engine, options(day)).size());
        JsonNode calls = calls();
        Assertions.assertEquals(3, calls.size());
        for (JsonNode call : calls) {
            assertRequest(call, day, "+00:00", "app,day", "installs");
        }
        Assertions.assertTrue(
                calls.path(1).path("started").asLong()
                        >= calls.path(0).path("started").asLong() + 1000);
        Assertions.assertTrue(
                calls.path(2).path("started").asLong() + 10 >= calls.path(1).path("due").asLong());

        reset(modes("503"));
        fail(
                engine,
                options(day).put("max_attempts", 2),
                "HTTP 503 exhausted the configured attempts");
        Assertions.assertEquals(2, calls().size());

        reset(modes("excessive_retry"));
        fail(
                engine,
                options(day).put("request_timeout_ms", 2500),
                "retry delay exceeds the report day deadline");
        Assertions.assertEquals(1, calls().size());
    }

    private void restoresAnInFlightDayAndRejectsChangedReportParametersAttempt(TestContainer engine)
            throws Exception {
        LocalDate start = previousDay().minusDays(2);
        ObjectNode controls = modes(null);
        controls.putObject("days").put(start.plusDays(1).toString(), "hold");
        reset(controls);
        ObjectNode report = options(start).put("request_timeout_ms", 120000);
        Path file = jobFile(report, true, false);
        Path changed = jobFile(report.deepCopy().put("utc_offset", "+02:00"), true, false);
        String old = newId();
        String restored = newId();
        String rejected = newId();
        ExecutorService submit = Executors.newSingleThreadExecutor();
        Future<Container.ExecResult> work = null;
        Throwable primary = null;
        try {
            String before = engine.getServerLogs();
            work = submit.submit(() -> engine.executeJob(conf(file), old));
            Awaitility.await()
                    .atMost(90, TimeUnit.SECONDS)
                    .until(() -> calls().path(1).path("held").asBoolean());
            Awaitility.await()
                    .atMost(20, TimeUnit.SECONDS)
                    .until(() -> fresh(engine, before).contains(" : " + start + ", "));
            nextCheckpoint(engine, old);
            good(engine.savepointJob(old));
            awaitStatus(engine, old, "SAVEPOINT_DONE");
            good(work.get(60, TimeUnit.SECONDS));
            Assertions.assertEquals(2, calls().size());
            release();

            String mismatch = engine.getServerLogs();
            Container.ExecResult invalid =
                    engine.restoreJobWithCheckpoint(conf(changed), old, rejected);
            Assertions.assertNotEquals(0, invalid.getExitCode());
            Assertions.assertTrue(
                    join(invalid, fresh(engine, mismatch))
                            .contains("checkpoint report parameters do not match"));
            Assertions.assertEquals(2, calls().size());

            String resume = engine.getServerLogs();
            Container.ExecResult result =
                    engine.restoreJobWithCheckpoint(conf(file), old, restored);
            good(result);
            List<String[]> rows = records(result, fresh(engine, resume));
            Assertions.assertEquals(2, rows.size());
            Assertions.assertEquals(start.plusDays(1).toString(), rows.get(0)[0]);
            Assertions.assertEquals(start.plusDays(2).toString(), rows.get(1)[0]);
            Assertions.assertEquals(4, calls().size());
            assertRequest(calls().path(2), start.plusDays(1), "+00:00", "app,day", "installs");
            assertRequest(calls().path(3), start.plusDays(2), "+00:00", "app,day", "installs");
        } catch (Exception | Error failure) {
            primary = failure;
            throw failure;
        } finally {
            cleanup(
                    engine,
                    submit,
                    primary,
                    Arrays.asList(file, changed),
                    new ActiveJob(old, work),
                    new ActiveJob(restored, null),
                    new ActiveJob(rejected, null));
        }
    }

    private void terminalRestoreDoesNotRequeryCompletedDaysAttempt(TestContainer engine)
            throws Exception {
        reset(modes(null));
        LocalDate day = previousDay();
        Path file = jobFile(options(day), true, true);
        String old = newId();
        String restored = newId();
        ExecutorService submit = Executors.newSingleThreadExecutor();
        Future<Container.ExecResult> initial = null;
        Future<Container.ExecResult> resumed = null;
        Throwable primary = null;
        try {
            String before = engine.getServerLogs();
            initial = submit.submit(() -> engine.executeJob(conf(file), old));
            Awaitility.await()
                    .atMost(90, TimeUnit.SECONDS)
                    .until(() -> fresh(engine, before).contains(" : " + day + ", "));
            nextCheckpoint(engine, old);
            good(engine.savepointJob(old));
            awaitStatus(engine, old, "SAVEPOINT_DONE");
            good(initial.get(60, TimeUnit.SECONDS));
            Assertions.assertEquals(1, calls().size());

            resumed =
                    submit.submit(() -> engine.restoreJobWithCheckpoint(conf(file), old, restored));
            awaitStatus(engine, restored, "RUNNING");
            nextCheckpoint(engine, restored);
            Assertions.assertEquals(1, calls().size());
            good(engine.cancelJob(restored));
            awaitStatus(engine, restored, "CANCELED");
            resumed.get(60, TimeUnit.SECONDS);
            Assertions.assertEquals(1, calls().size());
        } catch (Exception | Error failure) {
            primary = failure;
            throw failure;
        } finally {
            cleanup(
                    engine,
                    submit,
                    primary,
                    Arrays.asList(file),
                    new ActiveJob(old, initial),
                    new ActiveJob(restored, resumed));
        }
    }

    /**
     * Retains exact scenario assertions across at most two attempts, retrying only an observed
     * offset-date transition after the previous attempt has completed its owned cleanup.
     */
    private static void calendarStable(ZoneOffset offset, CalendarScenario scenario)
            throws Exception {
        Throwable previous = null;
        for (int attempt = 0; attempt < 2; attempt++) {
            LocalDate anchor = LocalDate.now(offset);
            try {
                scenario.run();
                if (anchor.equals(LocalDate.now(offset))) {
                    return;
                }
            } catch (Exception | Error failure) {
                if (anchor.equals(LocalDate.now(offset))
                        || failure instanceof CleanupFailure
                        || failure.getSuppressed().length != 0) {
                    if (previous != null) {
                        failure.addSuppressed(previous);
                    }
                    throw failure;
                }
                previous = failure;
            }
        }
        AssertionError failure =
                new AssertionError("Calendar changed during both exact report scenarios");
        if (previous != null) {
            failure.addSuppressed(previous);
        }
        throw failure;
    }

    /**
     * A complete original calendar-sensitive scenario, including its original assertions and
     * cleanup; only a proven midnight crossing permits one fresh execution of this same contract.
     */
    @FunctionalInterface
    private interface CalendarScenario {
        void run() throws Exception;
    }

    private static void assertRequest(
            JsonNode call, LocalDate day, String offset, String dimensions, String metrics) {
        Assertions.assertEquals("/reports-service/report", call.path("route").asText());
        Assertions.assertTrue(call.path("bearer").asBoolean());
        Assertions.assertEquals(day + ":" + day, call.at("/query/date_period/0").asText());
        Assertions.assertEquals(offset, call.at("/query/utc_offset/0").asText());
        Assertions.assertEquals(dimensions, call.at("/query/dimensions/0").asText());
        Assertions.assertEquals(metrics, call.at("/query/metrics/0").asText());
        Assertions.assertEquals("false", call.at("/query/format_dates/0").asText());
        Assertions.assertEquals(5, call.path("query").size());
    }

    private static void decimalEquals(String expected, String actual) {
        Assertions.assertEquals(
                0,
                new BigDecimal(expected).compareTo(new BigDecimal(actual)),
                () -> "Expected exact decimal " + expected + " but got " + actual);
    }

    private static LocalDate previousDay() {
        return LocalDate.now(ZoneOffset.UTC).minusDays(1);
    }

    private static ObjectNode options(LocalDate day) {
        ObjectNode opts =
                JSON.createObjectNode()
                        .put("start_date", day.toString())
                        .put("base_url", ORIGIN)
                        .put("allow_insecure_http", true)
                        .put("token", TEST_TOKEN);
        opts.putArray("dimensions").add("app");
        opts.putArray("metrics").add("installs");
        opts.putObject("metric_scales").put("installs", "0");
        return opts;
    }

    private static ObjectNode modes(String mode) {
        return JSON.createObjectNode().put("mode", mode);
    }

    /**
     * Read actual UTF-8 output: task-manager log visibility and console encodings vary by engine.
     */
    private static List<String[]> exportedRecords(TestContainer engine, ObjectNode options)
            throws Exception {
        String relative = "adjust-rows-" + newId();
        String sink =
                "LocalFile { plugin_input = [\"reports\"], path = \"/tmp/seatunnel_mnt/"
                        + relative
                        + "\", file_format_type = \"json\", encoding = \"UTF-8\", "
                        + "custom_filename = true, file_name_expression = \"rows_${transactionId}\" }";
        Path job = jobFile(options, false, false, sink);
        try {
            good(engine.executeJob(conf(job)));
        } finally {
            Files.deleteIfExists(job);
        }
        Path destination = Paths.get(AbstractTestContainer.HOST_VOLUME_MOUNT_PATH, relative);
        List<Path> files;
        try (Stream<Path> paths = Files.walk(destination)) {
            files =
                    paths.filter(Files::isRegularFile)
                            .filter(path -> path.getFileName().toString().startsWith("rows_"))
                            .sorted()
                            .collect(Collectors.toList());
        }
        Assertions.assertFalse(files.isEmpty(), "No committed Adjust export file: " + destination);
        ObjectMapper mapper =
                new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        List<String> columns =
                Arrays.asList(
                        "day",
                        "app",
                        "country",
                        "campaign_id_network",
                        "installs",
                        "network_cost",
                        "purchase_renewals");
        List<String[]> result = new ArrayList<>();
        for (Path file : files) {
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                JsonNode row = mapper.readTree(line);
                List<String> actualColumns = new ArrayList<>();
                row.fieldNames().forEachRemaining(actualColumns::add);
                Assertions.assertEquals(columns, actualColumns);
                result.add(
                        columns.stream()
                                .map(key -> row.get(key).asText(""))
                                .toArray(String[]::new));
            }
        }
        return result;
    }

    private static List<String[]> succeed(TestContainer engine, ObjectNode options)
            throws Exception {
        String before = engine.getServerLogs();
        Container.ExecResult result = run(engine, options);
        good(result);
        return records(result, fresh(engine, before));
    }

    private static String fail(TestContainer engine, ObjectNode options, String expected)
            throws Exception {
        String before = engine.getServerLogs();
        Container.ExecResult result = run(engine, options);
        String after = fresh(engine, before);
        String logs = join(result, after);
        Assertions.assertNotEquals(0, result.getExitCode(), logs);
        Assertions.assertTrue(
                logs.contains(expected),
                () -> "Missing " + expected + " in job diagnostics\n" + logs);
        Assertions.assertFalse(logs.contains(TEST_TOKEN));
        Assertions.assertFalse(logs.contains(PRIVATE_DIAGNOSTIC));
        return logs;
    }

    private static List<String[]> records(Container.ExecResult result, String server) {
        List<String[]> fromServer = records(server);
        return fromServer.isEmpty() ? records(result.getStdout()) : fromServer;
    }

    private static List<String[]> records(String logs) {
        List<String[]> rows = new ArrayList<>();
        for (String line : logs.split("\\R")) {
            int kind = line.indexOf("SeaTunnelRow#kind=");
            int start = kind < 0 ? -1 : line.indexOf(" : ", kind);
            if (start >= 0) {
                String[] fields = line.substring(start + 3).split(", ", -1);
                if (fields[0].matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) {
                    rows.add(fields);
                }
            }
        }
        return rows;
    }

    private static String join(Container.ExecResult result, String server) {
        return result.getStdout() + "\n" + result.getStderr() + "\n" + server;
    }

    private static String fresh(TestContainer engine, String baseline) {
        String actual = engine.getServerLogs();
        return actual.startsWith(baseline) ? actual.substring(baseline.length()) : "";
    }

    private static void good(Container.ExecResult result) {
        Assertions.assertEquals(0, result.getExitCode(), () -> join(result, ""));
    }

    private static Container.ExecResult run(TestContainer engine, ObjectNode options)
            throws Exception {
        Path file = jobFile(options, false, false);
        try {
            return engine.executeJob(conf(file));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    private static Path jobFile(ObjectNode options, boolean streaming, boolean keepAlive)
            throws IOException {
        return jobFile(options, streaming, keepAlive, "Console { plugin_input = [\"reports\"] }");
    }

    private static Path jobFile(
            ObjectNode options, boolean streaming, boolean keepAlive, String reportSink)
            throws IOException {
        String env = streaming ? "STREAMING\n  checkpoint.interval = 1000" : "BATCH";
        String extra =
                keepAlive
                        ? "\n  FakeSource {\n"
                                + "    plugin_output = \"keepalive\"\n"
                                + "    schema = { fields { marker = string } }\n"
                                + "    row.num = 1\n"
                                + "    split.read-interval = 150\n"
                                + "    rows = [{kind = INSERT, fields = [\"keep-alive\"]}]\n"
                                + "  }"
                        : "";
        ObjectNode source = options.deepCopy();
        source.put("plugin_output", "reports");
        String sinks =
                reportSink + (keepAlive ? "\n Console { plugin_input = [\"keepalive\"] }" : "");
        String config =
                "env {\n  parallelism = 1\n  job.retry.times = 0\n  job.mode = "
                        + env
                        + "\n}\nsource {\n  Adjust "
                        + source
                        + extra
                        + "\n}\nsink {\n  "
                        + sinks
                        + "\n}\n";
        Path file =
                Files.createTempFile(
                        ContainerUtil.getCurrentModulePath().resolve("src/test/resources"),
                        "adjust-e2e-",
                        ".conf");
        Files.write(file, config.getBytes(StandardCharsets.UTF_8));
        return file;
    }

    private void reset(ObjectNode script) throws IOException {
        request("/control/reset", script.toString());
    }

    private void release() throws IOException {
        request("/control/release", "");
    }

    private JsonNode calls() throws IOException {
        return request("/control/state", null);
    }

    private JsonNode request(String path, String body) throws IOException {
        HttpURLConnection connection =
                (HttpURLConnection)
                        new URL("http", server.getHost(), server.getMappedPort(8080), path)
                                .openConnection();
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        try {
            if (body != null) {
                connection.setRequestMethod("POST");
                connection.setRequestProperty("Content-Type", "application/json");
                connection.setDoOutput(true);
                try (OutputStream data = connection.getOutputStream()) {
                    data.write(body.getBytes(StandardCharsets.UTF_8));
                }
                Assertions.assertEquals(204, connection.getResponseCode());
                return null;
            }
            Assertions.assertEquals(200, connection.getResponseCode());
            try (InputStream data = connection.getInputStream()) {
                return JSON.readTree(data);
            }
        } finally {
            connection.disconnect();
        }
    }

    private static String conf(Path file) {
        return "/" + file.getFileName();
    }

    private static String newId() {
        return Long.toString(JobIdGenerator.newJobId());
    }

    /**
     * Waits for a newer completion, or the current job's already acknowledged terminal point. A
     * completed pipeline cannot trigger another ordinary checkpoint; this observation alone does
     * not prove terminal-state persistence or successful stop-with-savepoint/restore.
     */
    private static void nextCheckpoint(TestContainer engine, String jobId) throws Exception {
        long baseline = checkpointCount(engine, jobId);
        Awaitility.await()
                .atMost(45, TimeUnit.SECONDS)
                .until(
                        () -> {
                            JsonNode overview =
                                    engineRequest(engine, "/jobs/checkpoints/" + jobId, null);
                            if (!jobId.equals(overview.path("jobId").asText())) {
                                throw new IOException(
                                        "Checkpoint overview belongs to a different job");
                            }
                            JsonNode pipeline = overview.path("pipelines").path(0);
                            JsonNode completed = pipeline.path("latestCompleted");
                            return pipeline.path("counts").path("completed").asLong() > baseline
                                    || ("completed-point"
                                                    .equals(
                                                            completed
                                                                    .path("checkpointType")
                                                                    .asText())
                                            && "COMPLETED"
                                                    .equals(completed.path("status").asText()));
                        });
    }

    private static void awaitStatus(TestContainer engine, String id, String expected) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .until(
                        () ->
                                expected.equals(
                                        engineRequest(engine, "/job-info/" + id, null)
                                                .path("jobStatus")
                                                .asText()));
    }

    /**
     * Releases the peer, stops every native nonterminal generation and joins owned submissions.
     * Cleanup failures are suppressed onto the original assertion rather than replacing it.
     */
    private void cleanup(
            TestContainer engine,
            ExecutorService submit,
            Throwable primary,
            List<Path> files,
            ActiveJob... jobs)
            throws Exception {
        Throwable cleanup = null;
        try {
            release();
        } catch (Exception | AssertionError error) {
            cleanup = error;
        }
        for (ActiveJob job : jobs) {
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
                boolean stopped = false;
                while (true) {
                    String status =
                            engineRequest(engine, "/job-info/" + job.id, null)
                                    .path("jobStatus")
                                    .asText();
                    boolean terminal =
                            Arrays.asList(
                                            "FAILED",
                                            "SAVEPOINT_DONE",
                                            "CANCELED",
                                            "FINISHED",
                                            "UNKNOWABLE")
                                    .contains(status);
                    if ((terminal || status.isEmpty()) && (job.work == null || job.work.isDone())) {
                        break;
                    }
                    if (terminal || status.isEmpty()) {
                        stopped = false;
                    } else if (!stopped) {
                        JsonNode acknowledgment =
                                engineRequest(
                                        engine,
                                        "/stop-job",
                                        "{\"jobId\":\"" + job.id + "\",\"force\":true}");
                        if (!job.id.equals(acknowledgment.path("jobId").asText())) {
                            throw new IOException("Cleanup stop acknowledged a different job");
                        }
                        stopped = true;
                    }
                    if (deadline - System.nanoTime() <= 0) {
                        throw new IOException("Cleanup could not settle the owned job and CLI");
                    }
                    TimeUnit.MILLISECONDS.sleep(200);
                }
                if (job.work != null) {
                    job.work.get(1, TimeUnit.SECONDS);
                }
            } catch (Exception | AssertionError error) {
                if (cleanup == null) {
                    cleanup = error;
                } else {
                    cleanup.addSuppressed(error);
                }
            }
        }
        try {
            submit.shutdownNow();
            if (!submit.awaitTermination(5, TimeUnit.SECONDS)) {
                throw new IOException("Cleanup submission executor did not terminate");
            }
        } catch (Exception | AssertionError error) {
            if (cleanup == null) {
                cleanup = error;
            } else {
                cleanup.addSuppressed(error);
            }
        }
        for (Path file : files) {
            try {
                Files.deleteIfExists(file);
            } catch (Exception | AssertionError error) {
                if (cleanup == null) {
                    cleanup = error;
                } else {
                    cleanup.addSuppressed(error);
                }
            }
        }
        if (cleanup != null) {
            CleanupFailure failure = new CleanupFailure(cleanup);
            if (primary != null) {
                primary.addSuppressed(failure);
            } else {
                throw failure;
            }
        }
    }

    private static long checkpointCount(TestContainer engine, String id) throws Exception {
        return engineRequest(engine, "/jobs/checkpoints/" + id, null)
                .path("pipelines")
                .path(0)
                .path("counts")
                .path("completed")
                .asLong();
    }

    /**
     * Uses the actual server supplied by the harness, bounding each connect/read and response body.
     * These per-read limits do not claim a universal wall-clock bound for a progressing response.
     */
    private static JsonNode engineRequest(TestContainer engine, String path, String body)
            throws Exception {
        JsonNode[] result = new JsonNode[1];
        engine.executeExtraCommands(
                server -> {
                    HttpURLConnection connection =
                            (HttpURLConnection)
                                    new URL(
                                                    "http",
                                                    server.getHost(),
                                                    server.getMappedPort(8080),
                                                    path)
                                            .openConnection(Proxy.NO_PROXY);
                    connection.setConnectTimeout(2000);
                    connection.setReadTimeout(2000);
                    connection.setInstanceFollowRedirects(false);
                    connection.setUseCaches(false);
                    connection.setRequestProperty("Connection", "close");
                    try {
                        if (body != null) {
                            byte[] request = body.getBytes(StandardCharsets.UTF_8);
                            connection.setRequestMethod("POST");
                            connection.setRequestProperty("Content-Type", "application/json");
                            connection.setFixedLengthStreamingMode(request.length);
                            connection.setDoOutput(true);
                            try (OutputStream output = connection.getOutputStream()) {
                                output.write(request);
                            }
                        }
                        if (connection.getResponseCode() != 200) {
                            throw new IOException("Engine control request did not return HTTP 200");
                        }
                        try (InputStream input = connection.getInputStream()) {
                            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                            byte[] buffer = new byte[1024];
                            int read;
                            while ((read = input.read(buffer)) != -1) {
                                if (read > 65536 - bytes.size()) {
                                    throw new IOException("Engine control response exceeds 64 KiB");
                                }
                                bytes.write(buffer, 0, read);
                            }
                            result[0] = JSON.readTree(bytes.toByteArray());
                        }
                    } finally {
                        connection.disconnect();
                    }
                });
        return result[0];
    }

    /**
     * Marks failed cleanup explicitly, including a successful scenario whose finally could not
     * settle its resources; calendar rollover must never turn this failure into another attempt.
     */
    private static final class CleanupFailure extends IOException {
        private static final long serialVersionUID = 1L;

        private CleanupFailure(Throwable cause) {
            super("Owned report cleanup did not complete", cause);
        }
    }

    /**
     * Couples the concrete submission future with its own job id so cleanup cannot miss a job
     * admitted after an initially absent status response or a completed earlier generation.
     */
    private static final class ActiveJob {
        private final String id;
        private final Future<Container.ExecResult> work;

        private ActiveJob(String id, Future<Container.ExecResult> work) {
            this.id = id;
            this.work = work;
        }
    }

    /** A short-lived test-only key exercises the engine's default certificate validation. */
    private static void generateCertificate(Path directory) throws Exception {
        Path store = directory.resolve("report.p12");
        Path keytool = Paths.get(System.getProperty("java.home"), "bin", "keytool");
        Process command =
                new ProcessBuilder(
                                keytool.toString(),
                                "-genkeypair",
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                "fixture-pass",
                                "-alias",
                                "adjust-fixture",
                                "-keyalg",
                                "RSA",
                                "-keysize",
                                "2048",
                                "-dname",
                                "CN=" + HOST,
                                "-ext",
                                "SAN=dns:" + HOST,
                                "-validity",
                                "2",
                                "-noprompt")
                        .inheritIO()
                        .start();
        if (!command.waitFor(30, TimeUnit.SECONDS)) {
            command.destroyForcibly();
            throw new IOException("Timed out creating HTTPS fixture certificate");
        }
        Assertions.assertEquals(0, command.exitValue());
        KeyStore material = KeyStore.getInstance("PKCS12");
        char[] password = "fixture-pass".toCharArray();
        try (InputStream in = Files.newInputStream(store)) {
            material.load(in, password);
        }
        writePem(
                directory.resolve("certificate.pem"),
                "CERTIFICATE",
                material.getCertificate("adjust-fixture").getEncoded());
        writePem(
                directory.resolve("certificate.key"),
                "PRIVATE KEY",
                material.getKey("adjust-fixture", password).getEncoded());
    }

    private static void writePem(Path file, String type, byte[] encoded) throws IOException {
        String base64 = Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(encoded);
        Files.write(
                file,
                ("-----BEGIN " + type + "-----\n" + base64 + "\n-----END " + type + "-----\n")
                        .getBytes(StandardCharsets.US_ASCII));
    }
}
