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
package org.apache.seatunnel.e2e.connector.codefresh;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.codefresh.CodefreshRecoveryProbe;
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
 * Verifies native Codefresh API reads through Java 11 Zeta.
 *
 * <p>Independent literal HTTPS fixtures validate each route, raw API key, scope and continuation
 * before committed full rows are compared as a multiset. No production resource table is used to
 * build fixtures.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CodefreshIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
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
        trust = identity("trusted", CodefreshPeer.HOST);
        wrongTrust = identity("untrusted", CodefreshPeer.HOST);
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
        }
    }

    private static final String ACCOUNT = "acct-321";
    private static final String START = "2026-11-01T05:30:00.123Z";
    private static final String END = "2026-11-02T05:30:00.124Z";
    private static final String REPORT_QUERY =
            "dateRange=2026-06-01&dateRange=2026-11-01&granularity=month";
    private static final String[] ALL = {
        "accounts",
        "account_settings",
        "agents",
        "builds",
        "audit",
        "analytics_metadata",
        "analytics_reports",
        "execution_contexts",
        "contexts",
        "projects",
        "pipelines",
        "step_types",
        "helm_repos"
    };

    @Test
    void exportsAllThirteenResourcesWithExactNativeValues() throws Exception {
        Settings settings = new Settings("all-native", ALL);
        settings.pageSize = 2;
        String account = row("_id", "user-X"),
                accountSettings = object("\"schemaVersion\":\"4\",\"updatedAt\":\"" + START + "\"");
        String agent = row("name", "agent-no-id"),
                first = buildRow("b1"),
                second = buildRow("b2"),
                third = buildRow("b3");
        String audit = object("\"id\":9223372036854775808,\"createdAt\":\"" + START + "\"");
        String alpha = row("reportName", "creditConsumption"),
                beta = row("reportName", "activeCommitters");
        String detail =
                object(
                        "\"reportName\":\"creditConsumption\",\"time\":\"2026-09-01\",\"value\":1.23");
        String cube = object("\"cube\":{\"unknownMember\":[null,true,3]}");
        String execution = row("_id", "exec-1"),
                context =
                        object(
                                "\"metadata\":{\"name\":\"restricted/context\"},\"spec\":{\"data\":{\"a\":\"ciphertext\"}}");
        String project = row("id", "proj-1"), pipeline = named("demo/pipeline");
        String step = named("vendor/step"), helm = row("Name", "repo-🌏");
        String metadata = metadata(alpha, beta);
        List<ObjectNode> steps =
                List.of(
                        get("/api/accounts/acct-321/users", array(account)),
                        get("/api/account-settings", accountSettings),
                        get("/api/agents", array(agent)),
                        build("all-native-session", 1, 2, true, first),
                        build("all-native-session", 2, 2, true),
                        build("all-native-session", 3, 2, false, second, third),
                        audit(0, 2, audit),
                        audit(1, 2),
                        get("/api/analytics/metadata", metadata),
                        get("/api/analytics/metadata", metadata),
                        report("creditConsumption", "{\"data\":" + array(detail, detail) + "}"),
                        report("activeCommitters", cube),
                        get("/api/execution-contexts", array(execution)),
                        get("/api/contexts", array(context)),
                        offset("projects", 0, 2, array(project)),
                        offset("projects", 1, 2, "[]"),
                        offset("pipelines", 0, 2, docs(pipeline)),
                        offset("pipelines", 1, 2, docs()),
                        offset("step-types", 0, 2, "{\"docs\":{\"step-key\":" + step + "}}"),
                        offset("step-types", 1, 2, "{\"docs\":{}}"),
                        get("/api/helm/repos", array(helm)));
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, steps.size());
        assertRows(
                settings.name,
                List.of(
                        expected("accounts", "user-X", ACCOUNT, null, account),
                        expected("account_settings", null, null, START, accountSettings),
                        expected("agents", "agent-no-id", null, null, agent),
                        expected("builds", "b1", null, START, first),
                        expected("builds", "b2", null, START, second),
                        expected("builds", "b3", null, START, third),
                        expected("audit", "9223372036854775808", null, START, audit),
                        expected("analytics_metadata", "creditConsumption", null, null, alpha),
                        expected("analytics_metadata", "activeCommitters", null, null, beta),
                        expected(
                                "analytics_reports",
                                null,
                                "creditConsumption",
                                "2026-09-01",
                                detail),
                        expected(
                                "analytics_reports",
                                null,
                                "creditConsumption",
                                "2026-09-01",
                                detail),
                        expected("analytics_reports", null, "activeCommitters", null, cube),
                        expected("execution_contexts", "exec-1", null, null, execution),
                        expected("contexts", "restricted/context", null, null, context),
                        expected("projects", "proj-1", null, null, project),
                        expected("pipelines", "demo/pipeline", null, null, pipeline),
                        expected("step_types", "vendor/step", null, null, step),
                        expected("helm_repos", "repo-🌏", null, null, helm)));
    }

    @Test
    void acceptsVerifiedProjectEnvelopeAndOffsetAfterShortPages() throws Exception {
        Settings settings = new Settings("project-envelope", "projects");
        settings.pageSize = 3;
        String one = row("id", "p1"), two = row("id", "p2"), three = row("id", "p3");
        List<ObjectNode> steps =
                List.of(
                        offset("projects", 0, 3, "{\"projects\":" + array(one) + "}"),
                        offset("projects", 1, 3, array(two, three)),
                        offset("projects", 3, 3, "{\"projects\":[]}"));
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, 3);
        assertRows(
                settings.name,
                List.of(
                        expected("projects", "p1", null, null, one),
                        expected("projects", "p2", null, null, two),
                        expected("projects", "p3", null, null, three)));
    }

    @Test
    void retainsDistinctVersionsOfTheSameStepName() throws Exception {
        Settings settings = new Settings("step-versions", "step_types");
        settings.pageSize = 2;
        String one = object("\"metadata\":{\"name\":\"owner/tool\",\"version\":\"1.0.0\"}");
        String two = object("\"metadata\":{\"name\":\"owner/tool\",\"version\":\"2.0.0\"}");
        program(
                settings.name,
                List.of(
                        offset("step-types", 0, 2, docs(one, two)),
                        offset("step-types", 2, 2, docs())));
        success(run(settings));
        consumed(settings.name, 2);
        assertRows(
                settings.name,
                List.of(
                        expected("step_types", "owner/tool", null, null, one),
                        expected("step_types", "owner/tool", null, null, two)));
    }

    @Test
    void acceptsOneAccountUserObjectAndEmptyAccountUserArray() throws Exception {
        Settings single = new Settings("account-object", "accounts");
        String user = row("_id", "only");
        program(single.name, List.of(get("/api/accounts/acct-321/users", user)));
        success(run(single));
        consumed(single.name, 1);
        assertRows(single.name, List.of(expected("accounts", "only", ACCOUNT, null, user)));
        Settings empty = new Settings("account-empty", "accounts");
        program(empty.name, List.of(get("/api/accounts/acct-321/users", "[]")));
        success(run(empty));
        consumed(empty.name, 1);
        assertRows(empty.name, List.of());
    }

    @Test
    void preservesMillisecondAuditBoundariesAndNativeNullTime() throws Exception {
        Settings settings = new Settings("audit-milliseconds", "audit");
        settings.start = "2026-11-01T11:00:00.123+05:30";
        settings.end = "2026-11-02T00:30:00.124-05:00";
        settings.pageSize = 1;
        String one = object("\"id\":9223372036854775808,\"createdAt\":null");
        program(settings.name, List.of(audit(0, 1, one), audit(1, 1)));
        success(run(settings));
        consumed(settings.name, 2);
        assertRows(
                settings.name, List.of(expected("audit", "9223372036854775808", null, null, one)));
    }

    @Test
    void rejectsMalformedBuildSessionPageAndContinuationBeforePublishing() throws Exception {
        List<String[]> differences =
                List.of(
                        new String[] {"$SESSION", "wrong-session"},
                        new String[] {"\"page\":1", "\"page\":2"},
                        new String[] {"\"nextPage\":false", "\"nextPage\":\"false\""});
        for (int i = 0; i < differences.size(); i++) {
            Settings settings = new Settings("bad-build-page-" + i, "builds");
            ObjectNode invalid =
                    build(settings.name, 1, settings.pageSize, false, buildRow("ignored"));
            invalid.put(
                    "response",
                    invalid.path("response")
                            .asText()
                            .replace(differences.get(i)[0], differences.get(i)[1]));
            fails(settings, List.of(invalid), "invalid build pagination");
            assertRows(settings.name, List.of());
        }
    }

    @Test
    void doesNotRetryBuild503EvenWhenOkHttpWouldAutomaticallyFollowUp() throws Exception {
        Settings settings = new Settings("build-503-zero", "builds");
        settings.attempts = 4;
        fails(
                settings,
                List.of(
                        build(settings.name, 1, settings.pageSize, true, buildRow("unseen"))
                                .put("status", 503)
                                .put("Retry-After", "0")),
                "HTTP 503");
        assertRows(settings.name, List.of());
    }

    @Test
    void doesNotReplayAnAmbiguousBuildResponseAfterItsServerCursorAdvanced() throws Exception {
        Settings settings = new Settings("build-truncated", "builds");
        settings.attempts = 4;
        fails(
                settings,
                List.of(
                        build(settings.name, 1, settings.pageSize, true, buildRow("unseen"))
                                .put("mode", "truncated")),
                "HTTPS failed during a build cursor request");
        assertRows(settings.name, List.of());
    }

    @Test
    void rejectsLoopingAndOversizedPagesWithOperationContext() throws Exception {
        String record = row("id", "repeated");
        Settings loop = new Settings("repeating-offset", "projects");
        loop.pageSize = 1;
        fails(
                loop,
                List.of(
                        offset("projects", 0, 1, array(record)),
                        offset("projects", 1, 1, array(record))),
                "record identity repeated");
        Settings oversized = new Settings("oversized-page", "projects");
        oversized.pageSize = 1;
        fails(
                oversized,
                List.of(offset("projects", 0, 1, array(record, row("id", "second")))),
                "more rows than the requested page size");
        Settings builds = new Settings("build-empty-repeat", "builds");
        fails(
                builds,
                List.of(
                        build(builds.name, 1, builds.pageSize, true, buildRow("repeated")),
                        build(builds.name, 2, builds.pageSize, true),
                        build(builds.name, 3, builds.pageSize, false, buildRow("repeated"))),
                "record identity repeated");
    }

    @Test
    void rejectsInvalidResponseShapeAndFractionalAuditId() throws Exception {
        fails(
                new Settings("invalid-context-envelop", "contexts"),
                List.of(get("/api/contexts", "{\"docs\":[]}")),
                "invalid or oversized response array");
        fails(
                new Settings("fractional-audit-id", "audit"),
                List.of(audit(0, 100, "{\"id\":1.002}")),
                "invalid record identifier");
        fails(
                new Settings("pipeline-missing-docs", "pipelines"),
                List.of(offset("pipelines", 0, 100, "{\"count\":0}")),
                "invalid or oversized response array");
    }

    @Test
    void discoversReportsWithoutEmittingParentRowsAndHonorsTheSelectedSubset() throws Exception {
        Settings settings = new Settings("analytics-subset", "analytics_reports");
        settings.reportNames = List.of("pipelineCreditConsumption");
        String details = object("\"reportName\":\"pipelineCreditConsumption\",\"time\":null");
        program(
                settings.name,
                List.of(
                        get(
                                "/api/analytics/metadata",
                                metadata(
                                        row("reportName", "activeCommitters"),
                                        row("reportName", "pipelineCreditConsumption"))),
                        report("pipelineCreditConsumption", "{\"data\":" + array(details) + "}")));
        success(run(settings));
        consumed(settings.name, 2);
        assertRows(
                settings.name,
                List.of(
                        expected(
                                "analytics_reports",
                                null,
                                "pipelineCreditConsumption",
                                null,
                                details)));
    }

    @Test
    void rejectsUnknownDuplicateOrUnsafeReportNamesAndForeignRows() throws Exception {
        Settings absent = new Settings("unlisted-report", "analytics_reports");
        absent.reportNames = List.of("missing");
        fails(
                absent,
                List.of(get("/api/analytics/metadata", metadata(row("reportName", "present")))),
                "configured report name is not discoverable");
        fails(
                new Settings("duplicate-report-name", "analytics_reports"),
                List.of(
                        get(
                                "/api/analytics/metadata",
                                metadata(row("reportName", "same"), row("reportName", "same")))),
                "invalid or duplicate report name");
        fails(
                new Settings("unsafe-report-name", "analytics_reports"),
                List.of(
                        get(
                                "/api/analytics/metadata",
                                metadata(row("reportName", "https://other.invalid/key")))),
                "invalid or duplicate report name");
        fails(
                new Settings("foreign-report-row", "analytics_reports"),
                List.of(
                        get("/api/analytics/metadata", metadata(row("reportName", "expected"))),
                        report(
                                "expected",
                                "{\"data\":" + array(row("reportName", "different")) + "}")),
                "did not belong to the requested report");
    }

    @Test
    void acceptsEmptyAnalyticsMetadataWithoutIssuingAnyReportRequest() throws Exception {
        Settings settings =
                new Settings("empty-analytics", "analytics_metadata", "analytics_reports");
        program(
                settings.name,
                List.of(
                        get("/api/analytics/metadata", metadata()),
                        get("/api/analytics/metadata", metadata())));
        success(run(settings));
        consumed(settings.name, 2);
        assertRows(settings.name, List.of());
    }

    @Test
    void honorsRateLimitTimingAndRetriesDocumentedAnalyticsPreparation() throws Exception {
        Settings rate = new Settings("rate-then-success", "agents");
        rate.attempts = 3;
        String agent = row("id", "healthy");
        List<ObjectNode> steps =
                List.of(
                        get("/api/agents", "{}").put("status", 429).put("Retry-After", "2"),
                        get("/api/agents", array(agent)));
        program(rate.name, steps);
        success(run(rate));
        consumed(rate.name, 2);
        List<String> times = engine.lines(rate.name + ".times");
        assertTrue(
                Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= 2000L,
                times.toString());
        assertRows(rate.name, List.of(expected("agents", "healthy", null, null, agent)));

        Settings preparing = new Settings("analytics-preparation", "analytics_reports");
        preparing.attempts = 2;
        String detail = object("\"value\":10.50");
        program(
                preparing.name,
                List.of(
                        get(
                                "/api/analytics/metadata",
                                metadata(row("reportName", "creditConsumption"))),
                        report("creditConsumption", "{}").put("status", 432),
                        report("creditConsumption", "{\"data\":" + array(detail) + "}")));
        success(run(preparing));
        consumed(preparing.name, 3);
        assertRows(
                preparing.name,
                List.of(expected("analytics_reports", null, "creditConsumption", null, detail)));
    }

    @Test
    void boundsAttemptsAndRequestCountAndRefusesBackoffBeyondDeadline() throws Exception {
        Settings retries = new Settings("retry-budget", "agents");
        retries.attempts = 2;
        fails(
                retries,
                List.of(
                        get("/api/agents", "{}").put("status", 503).put("Retry-After", "0"),
                        get("/api/agents", "{}").put("status", 503).put("Retry-After", "0")),
                "HTTP 503 retry budget exhausted");

        Settings deadline = new Settings("retry-deadline", "agents");
        deadline.attempts = 3;
        fails(
                deadline,
                List.of(get("/api/agents", "{}").put("status", 429).put("Retry-After", "600")),
                "retry delay exceeds request deadline");

        Settings scan = new Settings("request-budget", "projects");
        scan.requests = 1;
        fails(
                scan,
                List.of(offset("projects", 0, 100, array(row("id", "one")))),
                "max_requests exhausted");
    }

    @Test
    void sendsAReadOnlyRawCredentialAndRedactsProviderDenials() throws Exception {
        for (int status : List.of(401, 403)) {
            Settings settings = new Settings("credential-deny-" + status, "account_settings");
            settings.attempts = 4;
            String body = "{\"error\":\"private-provider-message " + CodefreshPeer.TOKEN + "\"}";
            fails(
                    settings,
                    List.of(get("/api/account-settings", body).put("status", status)),
                    "access denied (HTTP " + status + ")");
            assertRows(settings.name, List.of());
        }
    }

    @Test
    void rejectsInvalidTlsHostAndCrossOriginRedirectWithoutAnotherRequest() throws Exception {
        Settings ca = new Settings("wrong-ca", "helm_repos");
        ca.certificate = wrongTrust;
        fails(ca, List.of(), "TLS certificate");
        selectIdentity("wrong-name");
        Settings san = new Settings("wrong-san", "agents");
        san.certificate = wrongNameTrust;
        fails(san, List.of(), "TLS certificate");
        selectIdentity("trusted");
        fails(
                new Settings("cross-origin-redirect", "agents"),
                List.of(get("/api/agents", "[]").put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void acceptsNegotiatedGzipAndEnforcesDecodedByteLimit() throws Exception {
        Settings gzip = new Settings("negotiated-gzip", "helm_repos");
        String helm = row("Name", "unicode-🌏");
        program(gzip.name, List.of(get("/api/helm/repos", array(helm)).put("mode", "gzip")));
        success(run(gzip));
        consumed(gzip.name, 1);
        assertRows(gzip.name, List.of(expected("helm_repos", "unicode-🌏", null, null, helm)));
        Settings size = new Settings("decoded-byte-limit", "agents");
        size.bytes = 1024;
        fails(
                size,
                List.of(
                        get(
                                        "/api/agents",
                                        "[{\"id\":\"large\",\"text\":\""
                                                + "X".repeat(2048)
                                                + "\"}]")
                                .put("mode", "gzip")),
                "max_response_bytes");
    }

    @Test
    void rejectsUnsupportedEncodingMalformedUtf8DuplicateAndTrailingJson() throws Exception {
        fails(
                new Settings("unsupported-compression", "agents"),
                List.of(get("/api/agents", "[]").put("encoding", "br")),
                "unsupported response compression");
        fails(
                new Settings("bad-content-type", "agents"),
                List.of(get("/api/agents", "[]").put("mime", "text/plain")),
                "Content-Type");
        fails(
                new Settings("invalid-utf8", "agents"),
                List.of(
                        get("/api/agents", "[]")
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "invalid UTF-8");
        fails(
                new Settings("trailing-json", "agents"),
                List.of(get("/api/agents", "[] null")),
                "invalid UTF-8 JSON");
        fails(
                new Settings("duplicate-json", "agents"),
                List.of(get("/api/agents", "[{\"id\":\"first\",\"id\":\"second\"}]")),
                "invalid UTF-8 JSON");
        fails(
                new Settings("unknown-singleton-error", "account_settings"),
                List.of(get("/api/account-settings", "{\"error\":\"private-provider-message\"}")),
                "expected a JSON result object");
    }

    @Test
    void rejectsInvalidResourceSettingsBeforeNetworkAccess() throws Exception {
        Settings account = new Settings("unsafe-account", "accounts");
        account.account = "../other";
        fails(account, List.of(), "account_id");

        Settings submillis = new Settings("submillisecond-start", "audit");
        submillis.start = "2026-11-01T05:30:00.123001Z";
        fails(submillis, List.of(), "millisecond precision");

        Settings reversed = new Settings("reversed-range", "builds");
        reversed.end = reversed.start;
        fails(reversed, List.of(), "upper bound later than start_date");

        Settings hostileOrigin = new Settings("hostile-origin", "agents");
        hostileOrigin.endpoint = "https://codefresh.test/api?unexpected=1";
        fails(hostileOrigin, List.of(), "expected an HTTPS origin");

        Settings report = new Settings("reversed-report-dates", "analytics_reports");
        report.reportDates = List.of("2026-11-01", "2026-06-01");
        fails(report, List.of(), "report_date_range");
    }

    @Test
    void enforcesDeadlineDuringAContinuousResponseTrickle() throws Exception {
        Settings settings = new Settings("body-deadline", "builds");
        settings.timeout = 2600;
        settings.attempts = 3;
        fails(
                settings,
                List.of(build(settings.name, 1, settings.pageSize, false).put("mode", "trickle")),
                "deadline");
        Awaitility.await()
                .atMost(8, TimeUnit.SECONDS)
                .until(() -> engine.exists(settings.name + ".disconnect"));
        assertRows(settings.name, List.of());
    }

    @Test
    void cancelsAnInFlightRequestAndClosesTheSocketWithoutPublishingPartialData() throws Exception {
        Settings settings = new Settings("cancel-active", "agents");
        program(
                settings.name,
                List.of(get("/api/agents", array(row("id", "partial"))).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(settings.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(8, TimeUnit.SECONDS)
                    .until(() -> engine.exists(settings.name + ".disconnect"));
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, 1);
        assertRows(settings.name, List.of());
    }

    @Test
    void restoresBuildsWithANewSessionAndSuppressesCommittedPrefixRows() throws Exception {
        Settings settings = new Settings("build-savepoint", "builds");
        String first = buildRow("committed"), last = buildRow("after");
        String prior = settings.name + "-old";
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                build(prior, 1, settings.pageSize, true, first),
                                build(prior, 2, settings.pageSize, true),
                                build(prior, 3, settings.pageSize, false, last)
                                        .put("mode", "partial")));
        String restored = "build-restored";
        program(
                restored,
                List.of(
                        build(restored, 1, settings.pageSize, true, first),
                        build(restored, 2, settings.pageSize, true),
                        build(restored, 3, settings.pageSize, false, last)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 3);
        List<String> initialIds = engine.lines(settings.name + ".sessions"),
                restoredIds = engine.lines(restored + ".sessions");
        assertEquals(1, new HashSet<>(initialIds).size());
        assertEquals(1, new HashSet<>(restoredIds).size());
        assertNotEquals(initialIds.get(0), restoredIds.get(0));
        assertRows(
                settings.name,
                List.of(
                        expected("builds", "committed", null, START, first),
                        expected("builds", "after", null, START, last)));
    }

    @Test
    void rejectsChangedCommittedBuildPageBeforeReachingTheSavedNextPage() throws Exception {
        Settings settings = new Settings("build-drift-checkpoint", "builds");
        String first = buildRow("stable-id"), last = buildRow("later");
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                build(settings.name, 1, settings.pageSize, true, first),
                                build(settings.name, 2, settings.pageSize, false, last)
                                        .put("mode", "partial")));
        String restored = "build-drift-restored";
        String drift = first.replace("\"nullable\":null", "\"nullable\":42");
        program(restored, List.of(build(restored, 1, settings.pageSize, true, drift)));
        failed(
                engine.restoreJob(settings.config, id, settings.variables()),
                "committed build page changed during session recovery");
        consumed(restored, 1);
        assertRows(settings.name, List.of(expected("builds", "stable-id", null, START, first)));
    }

    @Test
    void restoresANumberedAuditPageWithoutRepeatingPreviousRows() throws Exception {
        Settings settings = new Settings("audit-savepoint", "audit");
        String first = "{\"id\":500}", second = "{\"id\":501}";
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                audit(0, settings.pageSize, first),
                                audit(1, settings.pageSize, second).put("mode", "partial")));
        String restored = "audit-restored";
        program(
                restored,
                List.of(audit(1, settings.pageSize, second), audit(2, settings.pageSize)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 2);
        assertRows(
                settings.name,
                List.of(
                        expected("audit", "500", null, null, first),
                        expected("audit", "501", null, null, second)));
    }

    @Test
    void restoresTheAnalyticsChildWithoutRediscoveringOrRepeatingThePreviousReport()
            throws Exception {
        Settings settings = new Settings("analytics-savepoint", "analytics_reports");
        String a = "{\"value\":1}", b = "{\"value\":2}";
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                get(
                                        "/api/analytics/metadata",
                                        metadata(
                                                row("reportName", "first"),
                                                row("reportName", "second"))),
                                report("first", a),
                                report("second", b).put("mode", "partial")));
        String restored = "analytics-restored";
        program(restored, List.of(report("second", b)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 1);
        assertRows(
                settings.name,
                List.of(
                        expected("analytics_reports", null, "first", null, a),
                        expected("analytics_reports", null, "second", null, b)));
    }

    @Test
    void restoresATerminalSourceWithoutRequestsOrDuplicateCommittedRows() throws Exception {
        Settings settings = new Settings("terminal-savepoint", "agents");
        settings.config = "/codefresh-terminal.conf";
        String row = row("id", "terminal");
        List<JsonNode> expected = List.of(expected("agents", "terminal", null, null, row));
        program(settings.name, List.of(get("/api/agents", array(row))));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(settings.name, expected));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, 1);
        String restored = "terminal-restored";
        program(restored, List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed(restored, 0);
            assertRows(settings.name, expected);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void verifiesPackagedReaderPrefixCanonicalReplayAndTerminalLifecycle() throws Exception {
        List<String> records = new ArrayList<>();
        for (int i = 1; i <= 33; i++) {
            records.add(row("id", "agent-" + i));
        }
        String first = array(records.toArray(new String[0]));
        for (String mode : List.of("resume", "reordered", "changed")) {
            List<String> replay = new ArrayList<>(records);
            if (mode.equals("changed")) {
                replay.set(0, replay.get(0).replace("\"nullable\":null", "\"nullable\":false"));
            } else if (mode.equals("reordered")) {
                replay.set(
                        0,
                        replay.get(0)
                                .replace("{\"id\":\"agent-1\",\"extra\":", "{\"extra\":")
                                .replace("}}", "},\"id\":\"agent-1\"}"));
            }
            String script = "reader-" + mode;
            program(
                    script,
                    List.of(
                            get("/api/agents", first),
                            get("/api/agents", array(replay.toArray(new String[0])))));
            success(engine.probe(mode));
            consumed(script, 2);
        }
        program("reader-zero", List.of());
        success(engine.probe("zero"));
        consumed("reader-zero", 0);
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

    private static String object(String fields) {
        return "{" + fields + EXTRA + "}";
    }

    private static String row(String key, String value) {
        return object("\"" + key + "\":" + JSON.getNodeFactory().textNode(value));
    }

    private static String named(String name) {
        return object("\"metadata\":{\"name\":" + JSON.getNodeFactory().textNode(name) + "}");
    }

    private static String buildRow(String id) {
        return object("\"id\":\"" + id + "\",\"created\":\"" + START + "\"");
    }

    private static String docs(String... rows) {
        return "{\"docs\":" + array(rows) + ",\"count\":" + rows.length + "}";
    }

    private static String metadata(String... rows) {
        List<String> keyed = new ArrayList<>();
        for (int i = 0; i < rows.length; i++) {
            keyed.add("\"bucket-" + i + "\":" + rows[i]);
        }
        return "{\"reports\":{" + String.join(",", keyed) + "}}";
    }

    private static ObjectNode build(
            String session, int page, int size, boolean next, String... rows) {
        return get(
                        "/api/workflow",
                        "{\"workflows\":{\"docs\":"
                                + array(rows)
                                + "},\"pagination\":{\"sessionId\":\"$SESSION\",\"page\":"
                                + page
                                + ",\"pageSize\":"
                                + size
                                + ",\"nextPage\":"
                                + next
                                + "}}")
                .put("session", session)
                .put(
                        "query",
                        "page="
                                + page
                                + "&limit="
                                + size
                                + "&startDate="
                                + START
                                + "&endDate="
                                + END);
    }

    private static ObjectNode audit(int page, int size, String... rows) {
        return get("/api/audit", "{\"data\":" + array(rows) + "}")
                .put(
                        "query",
                        "page="
                                + page
                                + "&pageSize="
                                + size
                                + "&from="
                                + Instant.parse(START).toEpochMilli()
                                + "&to="
                                + Instant.parse(END).toEpochMilli());
    }

    private static ObjectNode offset(String route, int offset, int size, String response) {
        return get("/api/" + route, response).put("query", "offset=" + offset + "&limit=" + size);
    }

    private static ObjectNode report(String name, String response) {
        return get("/api/analytics/reports/" + name, response).put("query", REPORT_QUERY);
    }

    private static String array(String... records) {
        return "[" + String.join(",", records) + "]";
    }

    private static ObjectNode get(String path, String response) {
        return JSON.createObjectNode().put("path", path).put("query", "").put("response", response);
    }

    private static JsonNode expected(
            String resource, String id, String parent, String time, String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("record_id", id)
                        .put("parent_id", parent)
                        .put("record_time", time);
        row.set("payload", JSON.readTree(payload));
        return row;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 5, line);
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
        assertFalse(output.contains(CodefreshPeer.TOKEN), "API key leaked");
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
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
                                "CN=" + hostname,
                                "-ext",
                                "SAN=dns:" + hostname,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                CodefreshPeer.PASSWORD,
                                "-keypass",
                                CodefreshPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CodefreshPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/codefresh-peer/" + name + ".pem";
    }

    /**
     * Binds synthetic protocol parameters and output path to one engine submission.
     *
     * <p>The API key and TLS fixture path only point to this test's owned HTTPS service.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String certificate = trust;
        String account = ACCOUNT;
        String start = START, end = END;
        String endpoint = "https://codefresh.test";
        String config = "/codefresh.conf";
        List<String> reportNames = List.of();
        List<String> reportDates = List.of("2026-06-01", "2026-11-01");
        int requests = 10000, pageSize = 100;
        int attempts = 1, timeout = 60000, bytes = 8388608, interval;

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resources=" + JSON.valueToTree(resources),
                "api.account=" + account,
                "api.token=" + CodefreshPeer.TOKEN,
                "api.certificate=" + certificate,
                "api.endpoint=" + endpoint,
                "api.requests=" + requests,
                "api.page_size=" + pageSize,
                "api.attempts=" + attempts,
                "api.timeout=" + timeout,
                "api.interval=" + interval,
                "api.bytes=" + bytes,
                "api.start=" + start,
                "api.end=" + end,
                "api.granularity=month",
                "api.report_dates=" + JSON.valueToTree(reportDates),
                "api.report_names=" + JSON.valueToTree(reportNames)
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/codefresh-peer";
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
            container.withExtraHost(CodefreshPeer.HOST, "127.0.0.1");
            container.withExtraHost("codefresh-trap.invalid", "127.0.0.1");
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
                stage(container, CodefreshPeer.class);
                stage(container, CodefreshRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Codefresh fixture", failure);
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
                    CodefreshPeer.class.getName(),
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
                    CodefreshRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/codefresh-" + name;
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
