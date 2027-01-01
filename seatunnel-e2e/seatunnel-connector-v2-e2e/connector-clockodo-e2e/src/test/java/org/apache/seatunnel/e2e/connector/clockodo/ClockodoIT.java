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
package org.apache.seatunnel.e2e.connector.clockodo;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.clockodo.ClockodoRecoveryProbe;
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
 * Verifies Clockodo reads through a packaged Zeta engine and an independent HTTPS peer.
 *
 * <p>The peer checks Basic authentication, required application identification, pagination,
 * calendar filters, and user traversal before the test compares all committed rows.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ClockodoIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String BASE = "/api";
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
        trust = identity("trusted", ClockodoPeer.HOST);
        wrongTrust = identity("untrusted", ClockodoPeer.HOST);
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

    private static final String START = "2024-02-01T09:10:11Z";
    private static final String END = "2024-03-04T00:00:00Z";
    private static final String ACCESS =
            "{\"add\":true,\"report\":{\"21\":true},\"edit\":{\"21\":{\"projects\":{\"9\":true}}}}";
    private static final String REPORT =
            "{\"users_id\":77,\"users_name\":\"测试🌏\",\"users_number\":null,\"sum_hours\":5400,\"month_details\":null}";
    // Wire values come from provider operations and the documented JSON fields.
    private static final String[][] RESOURCES = {
        {"projects", "/v4/projects", "data", "5000"},
        {"absences", "/v4/absences", "data", "0"},
        {"customers", "/v3/customers", "data", "5000"},
        {"entries", "/v2/entries", "entries", "1000"},
        {"holidays_carry", "/v3/holidaysCarry", "data", "0"},
        {"holidays_quota", "/v2/holidaysQuota", "data", "0"},
        {"lumpsum_services", "/v4/lumpSumServices", "data", "5000"},
        {"non_business_days", "/v2/nonbusinessDays", "data", "0"},
        {"overtime_carry", "/v3/overtimeCarry", "data", "0"},
        {"services", "/v4/services", "data", "5000"},
        {"surcharges", "/v2/surchargeModels", "data", "0"},
        {"target_hours", "/targethours", "targethours", "0"},
        {"teams", "/v3/teams", "data", "1000"},
        {"user_reports", "/userreports", "userreports", "0"},
        {"users", "/v3/users", "data", "1000"}
    };

    @Test
    void readsAllExplicitResourcesWithNativeScopesAndPrecision() throws Exception {
        List<String> resources = new ArrayList<>();
        for (String[] route : RESOURCES) {
            resources.add(route[0]);
        }
        resources.addAll(List.of("customers_projects", "work_times"));
        verifyCoverage(new Settings("every-resource", resources.toArray(new String[0])), true);
    }

    @Test
    void defaultsToAllSixteenDocumentedResourcesWithoutRequestingTheLegacyPath() throws Exception {
        verifyCoverage(new Settings("documented-defaults"), false);
    }

    private void verifyCoverage(Settings settings, boolean legacy) throws Exception {
        settings.pageSize = 5000;
        List<ObjectNode> steps = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 0; i < RESOURCES.length; i++) {
            String resource = RESOURCES[i][0];
            if (resource.equals("surcharges") && !legacy) {
                continue;
            }
            String id = Integer.toString(21 + i);
            String user = null;
            String year = null;
            String row = record(id, EXTRA);
            switch (resource) {
                case "entries":
                    user = "77";
                    row =
                            record(
                                    id,
                                    ",\"users_id\":77,\"time_since\":\"2024-02-02T10:00:00Z\",\"time_last_change\":\"2024-05-30T01:02:03Z\",\"type\":2,\"lumpsum\":15.30");
                    break;
                case "holidays_carry":
                case "overtime_carry":
                    user = "77";
                    year = "2022";
                    row = record(id, ",\"users_id\":77,\"year\":2022,\"note\":null");
                    break;
                case "holidays_quota":
                    user = "77";
                    row =
                            record(
                                    id,
                                    ",\"users_id\":77,\"year_since\":2023,\"year_until\":null,\"count\":3.50");
                    break;
                case "non_business_days":
                    year = "2024";
                    row = record(id, ",\"evaluated_date\":\"2024-02-29\",\"half_day\":true");
                    break;
                case "target_hours":
                    user = "77";
                    row =
                            record(
                                    id,
                                    ",\"users_id\":77,\"surcharge_models_id\":null,\"date_since\":\"2024-02-01\",\"date_until\":null");
                    break;
                case "user_reports":
                    year = "2024";
                    user = "77";
                    id = null;
                    row = REPORT;
                    break;
                case "users":
                    id = "77";
                    user = "77";
                    row = record(id, ",\"active\":true");
                    break;
                default:
                    break;
            }
            int cap = Integer.parseInt(RESOURCES[i][3]);
            if (cap == 0) {
                String queryYear =
                        resource.equals("non_business_days") || resource.equals("user_reports")
                                ? year
                                : null;
                steps.add(list(resource, queryYear, row));
            } else {
                steps.add(page(resource, cap, 1, 1, 1, row));
            }
            wanted.add(expected(resource, id, user, year, row));
        }
        String leapDay = workDay("77", "2024-02-29"), finalDay = workDay("77", "2024-03-03");
        steps.add(access("77", ACCESS));
        steps.add(work("77", "2024-02-01", "2024-03-02", 1, 1, leapDay));
        steps.add(work("77", "2024-03-03", "2024-03-03", 1, 1, finalDay));
        wanted.addAll(
                List.of(
                        expected("customers_projects", null, "77", null, ACCESS),
                        expected("work_times", null, "77", null, leapDay),
                        expected("work_times", null, "77", null, finalDay)));
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, steps.size());
        assertRows(settings.name, wanted);
    }

    @Test
    void exposesUnavailableLegacyRouteWithItsHttpStatus() throws Exception {
        for (int status : List.of(404, 410)) {
            fails(
                    new Settings("legacy-" + status, "surcharges"),
                    List.of(list("surcharges", null).put("status", status)),
                    "HTTP " + status);
        }
    }

    @Test
    void scansEachYearIndependentlyInAscendingOrder() throws Exception {
        Settings s = new Settings("multi-year", "user_reports", "non_business_days");
        s.years = List.of(2025, 2024);
        String leap = record("6", ",\"evaluated_date\":\"2024-02-29\"");
        String winter = record("6", ",\"evaluated_date\":\"2025-01-01\"");
        program(
                s.name,
                List.of(
                        list("non_business_days", "2024", leap),
                        list("non_business_days", "2025", winter),
                        list("user_reports", "2024", REPORT),
                        list("user_reports", "2025", REPORT)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(
                        expected("non_business_days", "6", null, "2024", leap),
                        expected("non_business_days", "6", null, "2025", winter),
                        expected("user_reports", null, "77", "2024", REPORT),
                        expected("user_reports", null, "77", "2025", REPORT)));
    }

    @Test
    void readsChildrenForEachParentWithoutEmittingTheUnselectedUserCollection() throws Exception {
        Settings s = new Settings("children", "customers_projects", "work_times");
        String first = record("77", ""), second = record("78", "");
        String day = workDay("78", "2024-03-02");
        String booleanAccess = "{\"add\":false,\"report\":false,\"edit\":true}";
        program(
                s.name,
                List.of(
                        page("users", 2, 1, 1, 2, first, second),
                        access("77", ACCESS),
                        work("77", "2024-02-01", "2024-03-02", 0, 0),
                        work("77", "2024-03-03", "2024-03-03", 0, 0),
                        access("78", booleanAccess),
                        work("78", "2024-02-01", "2024-03-02", 1, 1, day),
                        work("78", "2024-03-03", "2024-03-03", 0, 0)));
        success(run(s));
        consumed(s.name, 7);
        assertRows(
                s.name,
                List.of(
                        expected("customers_projects", null, "77", null, ACCESS),
                        expected("customers_projects", null, "78", null, booleanAccess),
                        expected("work_times", null, "78", null, day)));
    }

    @Test
    void honorsNativeCountPagesAcrossShortAndEmptyPages() throws Exception {
        Settings s = new Settings("empty-continuation", "projects");
        String a = record("1", ""), b = record("2", ""), c = record("3", "");
        program(
                s.name,
                List.of(
                        page("projects", 2, 1, 3, 3, a),
                        page("projects", 2, 2, 3, 3),
                        page("projects", 2, 3, 3, 3, b, c)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("projects", "1", null, null, a),
                        expected("projects", "2", null, null, b),
                        expected("projects", "3", null, null, c)));
    }

    @Test
    void readsOneThousandAndOneUsersAtTheOperationSpecificMaximumPageSize() throws Exception {
        Settings s = new Settings("native-users-cap", "users");
        s.pageSize = 5000;
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 1; i <= 1001; ++i) {
            String id = Integer.toString(i), row = record(id, "");
            rows.add(row);
            wanted.add(expected("users", id, id, null, row));
        }
        program(
                s.name,
                List.of(
                        page(
                                "users",
                                1000,
                                1,
                                2,
                                1001,
                                rows.subList(0, 1000).toArray(new String[0])),
                        page("users", 1000, 2, 2, 1001, rows.get(1000))));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, wanted);
    }

    @Test
    void rejectsMissingWrongOrChangingPagingTotalsAndNoProgressLoops() throws Exception {
        String row = record("1", ""), other = record("2", "");
        int i = 0;
        for (String body :
                List.of(
                        "{\"data\":[]}",
                        paging("data", 2, 2, 1, 0),
                        paging("data", 3, 1, 1, 0),
                        paging("data", 2, 1, 1, -1),
                        paging("data", 2, 1, 1, 2, row),
                        paging("data", 2, 1, 0, 1, row))) {
            fails(
                    new Settings("bad-paging-" + i++, "projects"),
                    List.of(page("projects", 2, 1, 0, 0).put("response", body)),
                    "Clockodo");
        }
        fails(
                new Settings("changing-totals", "projects"),
                List.of(
                        page("projects", 2, 1, 2, 3, row, other),
                        page("projects", 2, 2, 2, 4, record("3", ""), record("4", ""))),
                "inconsistent paging totals");
        fails(
                new Settings("repeated-page", "projects"),
                List.of(page("projects", 2, 1, 2, 2, row), page("projects", 2, 2, 2, 2, row)),
                "repeated nonempty page");
    }

    @Test
    void rejectsUnreadableWorkTimeContinuationsAndOutOfScopeRows() throws Exception {
        ObjectNode parent = page("users", 2, 1, 1, 1, record("77", ""));
        fails(
                new Settings("work-continuation", "work_times"),
                List.of(
                        parent,
                        work("77", "2024-02-01", "2024-03-02", 2, 2, workDay("77", "2024-02-29"))),
                "unaddressable continuation");
        fails(
                new Settings("work-foreign-user", "work_times"),
                List.of(
                        parent,
                        work("77", "2024-02-01", "2024-03-02", 1, 1, workDay("88", "2024-02-29"))),
                "requested user");
        fails(
                new Settings("work-foreign-date", "work_times"),
                List.of(
                        parent,
                        work("77", "2024-02-01", "2024-03-02", 1, 1, workDay("77", "2024-03-03"))),
                "outside the requested slice");
        fails(
                new Settings("wrong-year", "non_business_days"),
                List.of(
                        list(
                                "non_business_days",
                                "2024",
                                record("1", ",\"evaluated_date\":\"2025-01-02\""))),
                "requested year");
        fails(
                new Settings("wrong-access-type", "customers_projects"),
                List.of(parent, access("77", "{\"add\":true,\"report\":[],\"edit\":false}")),
                "invalid customer and project access object");
    }

    @Test
    void failsBeforePublishingMalformedRowsAndStopsAtConfiguredCollectionAndScanBudgets()
            throws Exception {
        Settings cap = new Settings("collection-budget", "projects");
        cap.pages = 1;
        fails(
                cap,
                List.of(page("projects", 2, 1, 2, 2, record("1", ""))),
                "max_pages_per_collection");
        Settings scans = new Settings("scan-budget", "projects", "absences");
        scans.scanPages = 1;
        fails(scans, List.of(page("projects", 2, 1, 0, 0)), "max_pages_per_scan");
        Settings items = new Settings("unpaginated-budget", "absences");
        items.maxItems = 1;
        fails(
                items,
                List.of(list("absences", null, record("1", ""), record("2", ""))),
                "max_unpaginated_items");
        for (String row : List.of("{}", "{\"id\":0}", "{\"id\":\"1\"}")) {
            Settings invalid = new Settings("invalid-row-" + row.length(), "projects");
            fails(
                    invalid,
                    List.of(page("projects", 2, 1, 1, 2, record("2", ""), row)),
                    "invalid id");
            assertRows(invalid.name, List.of());
        }
        String duplicate = record("1", "");
        fails(
                new Settings("duplicate-id", "projects"),
                List.of(page("projects", 2, 1, 1, 2, duplicate, duplicate)),
                "duplicate");
    }

    @Test
    void rejectsInvalidOptionsBeforeMakingAnyRequest() throws Exception {
        fails(new Settings("unknown", "unknown"), List.of(), "resources");
        fails(new Settings("duplicate", "projects", "projects"), List.of(), "resources");
        Settings badKey = new Settings("bad-key", "projects");
        badKey.token = " ";
        fails(badKey, List.of(), "token");
        Settings badEmail = new Settings("bad-email", "projects");
        badEmail.email = "no-separator";
        fails(badEmail, List.of(), "access_key");
        Settings badApp = new Settings("bad-app", "projects");
        badApp.application = "one;two";
        fails(badApp, List.of(), "application_name");
        Settings badContact = new Settings("bad-contact", "projects");
        badContact.contact = "invalid";
        fails(badContact, List.of(), "application_contact");
        Settings badDate = new Settings("bad-date", "entries");
        badDate.start = "2024-02-30";
        fails(badDate, List.of(), "start_date");
        Settings badEnd = new Settings("bad-end", "entries");
        badEnd.end = "2024-01-31";
        fails(badEnd, List.of(), "end_date");
        Settings badYears = new Settings("bad-years", "non_business_days");
        badYears.years = List.of(1999);
        fails(badYears, List.of(), "years");
        Settings badSize = new Settings("bad-size", "projects");
        badSize.pageSize = 5001;
        fails(badSize, List.of(), "page_size");
    }

    @Test
    void reportsPermissionAndJsonErrorEnvelopesWithoutCredentialOrBodyLeaks() throws Exception {
        for (int status : List.of(401, 403, 404, 500)) {
            fails(
                    new Settings("http-" + status, "projects"),
                    List.of(
                            page("projects", 2, 1, 0, 0)
                                    .put("status", status)
                                    .put(
                                            "response",
                                            "{\"errors\":[\"private-provider-message\"]}")),
                    "HTTP " + status);
        }
        fails(
                new Settings("error-envelope", "projects"),
                List.of(
                        page("projects", 2, 1, 0, 0)
                                .put(
                                        "response",
                                        "{\"data\":[],\"errors\":[\"private-provider-message\"]}")),
                "successful JSON object");
    }

    @Test
    void verifiesTrustAndHostnameAndRefusesRedirectCredentialForwarding() throws Exception {
        Settings ca = new Settings("wrong-ca", "projects");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "certificate");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", "projects");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "certificate");
        } finally {
            selectIdentity("trusted");
        }
        fails(
                new Settings("redirect", "projects"),
                List.of(page("projects", 2, 1, 0, 0).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsCompressedAndExpandedBodiesAndPreservesValidGzip() throws Exception {
        Settings s = new Settings("gzip", "projects");
        String row = record("1", EXTRA);
        program(s.name, List.of(page("projects", 2, 1, 1, 1, row).put("mode", "gzip")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("projects", "1", null, null, row)));
        for (String mode : List.of("json", "gzip")) {
            Settings small = new Settings("body-" + mode, "projects");
            small.bytes = 256;
            fails(
                    small,
                    List.of(
                            page(
                                            "projects",
                                            2,
                                            1,
                                            1,
                                            1,
                                            record("1", ",\"long\":\"" + "x".repeat(6000) + "\""))
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        fails(
                new Settings("encoding", "projects"),
                List.of(page("projects", 2, 1, 0, 0).put("encoding", "br")),
                "encoding");
    }

    @Test
    void rejectsMalformedUtf8AndTrailingValuesBeforePublishing() throws Exception {
        byte[] malformed = new byte[] {'{', '"', (byte) 0xff, '"', ':', '0', '}'};
        fails(
                new Settings("utf-eight", "projects"),
                List.of(
                        page("projects", 2, 1, 0, 0)
                                .put("bytes", Base64.getEncoder().encodeToString(malformed))),
                "UTF-8");
        fails(
                new Settings("multiple-values", "projects"),
                List.of(
                        page("projects", 2, 1, 0, 0)
                                .put("response", paging("data", 2, 1, 0, 0) + " {}")),
                "JSON");
    }

    @Test
    void honorsRetryAfterAndBoundsExtraAttemptsAndRequestPacing() throws Exception {
        Settings s = new Settings("retry", "projects");
        s.retries = 1;
        program(
                s.name,
                List.of(
                        page("projects", 2, 1, 0, 0).put("status", 429).put("Retry-After", "2"),
                        page("projects", 2, 1, 0, 0)));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 2000);

        Settings exhausted = new Settings("retry-exhausted", "projects");
        exhausted.retries = 1;
        ObjectNode unavailable = page("projects", 2, 1, 0, 0).put("status", 503);
        fails(exhausted, List.of(unavailable, unavailable), "2 attempts");

        Settings cap = new Settings("retry-cap", "projects");
        cap.retries = 1;
        cap.retryDelay = 250;
        fails(
                cap,
                List.of(page("projects", 2, 1, 0, 0).put("status", 429).put("Retry-After", "3")),
                "max_retry_delay_ms");

        Settings paced = new Settings("request-pace", "projects", "absences");
        paced.interval = 700;
        program(paced.name, List.of(page("projects", 2, 1, 0, 0), list("absences", null)));
        success(run(paced));
        consumed(paced.name, 2);
        delayAtLeast(paced.name, 650);
    }

    @Test
    void closesTricklingResponsesAtTheAttemptDeadline() throws Exception {
        Settings s = new Settings("deadline", "projects");
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(page("projects", 2, 1, 0, 0).put("mode", "trickle")), "Clockodo");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0));
        long end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 6000L);
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsAnEngineJobWithAnUnfinishedWorkTimeResponse() throws Exception {
        Settings s = new Settings("cancel", "work_times");
        program(
                s.name,
                List.of(
                        page("users", 2, 1, 1, 1, record("77", "")),
                        work("77", "2024-02-01", "2024-03-02", 0, 0).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/clockodo.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
            consumed(s.name, 2);
            assertRows(s.name, List.of());
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresAnUnfinishedPageWithoutRereadingTheCommittedPredecessor() throws Exception {
        Settings s = new Settings("page-savepoint", "projects");
        String a = record("1", ""), b = record("2", ""), c = record("3", "");
        ObjectNode pending = page("projects", 2, 2, 2, 3, c);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("projects", 2, 1, 2, 3, a, b),
                                pending.deepCopy().put("mode", "partial")));
        program("page-restored", List.of(pending));
        success(engine.restoreJob("/clockodo.conf", id, s.variables()));
        consumed("page-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("projects", "1", null, null, a),
                        expected("projects", "2", null, null, b),
                        expected("projects", "3", null, null, c)));
    }

    @Test
    void restoresTheNextYearWithoutReplayingTheCompletedYear() throws Exception {
        Settings s = new Settings("year-savepoint", "non_business_days");
        s.years = List.of(2024, 2025);
        String a = record("1", ",\"evaluated_date\":\"2024-02-29\"");
        String b = record("1", ",\"evaluated_date\":\"2025-01-01\"");
        ObjectNode pending = list("non_business_days", "2025", b);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                list("non_business_days", "2024", a),
                                pending.deepCopy().put("mode", "partial")));
        program("year-restored", List.of(pending));
        success(engine.restoreJob("/clockodo.conf", id, s.variables()));
        consumed("year-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("non_business_days", "1", null, "2024", a),
                        expected("non_business_days", "1", null, "2025", b)));
    }

    @Test
    void revalidatesTheParentThenRestoresTheOutstandingWorkSlice() throws Exception {
        Settings s = new Settings("child-savepoint", "users", "customers_projects", "work_times");
        String user = record("77", ",\"active\":true");
        String first = workDay("77", "2024-02-29"), second = workDay("77", "2024-03-03");
        ObjectNode parent = page("users", 2, 1, 1, 1, user);
        ObjectNode pending = work("77", "2024-03-03", "2024-03-03", 1, 1, second);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                parent,
                                access("77", ACCESS),
                                work("77", "2024-02-01", "2024-03-02", 1, 1, first),
                                pending.deepCopy().put("mode", "partial")));
        program("child-restored", List.of(parent, pending));
        success(engine.restoreJob("/clockodo.conf", id, s.variables()));
        consumed("child-restored", 2);
        assertRows(
                s.name,
                List.of(
                        expected("users", "77", "77", null, user),
                        expected("customers_projects", null, "77", null, ACCESS),
                        expected("work_times", null, "77", null, first),
                        expected("work_times", null, "77", null, second)));
    }

    @Test
    void rejectsAChangedParentPageBeforeReissuingAnyChildRequest() throws Exception {
        Settings s = new Settings("parent-change", "customers_projects");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("users", 2, 1, 1, 1, record("77", ",\"active\":true")),
                                access("77", ACCESS).put("mode", "partial")));
        program(
                "parent-changed",
                List.of(page("users", 2, 1, 1, 1, record("77", ",\"active\":false"))));
        Container.ExecResult result = engine.restoreJob("/clockodo.conf", id, s.variables());
        assertNotEquals(0, result.getExitCode());
        assertTrue((result.getStdout() + result.getStderr()).contains("changed before replay"));
        consumed("parent-changed", 1);
        assertRows(s.name, List.of());
    }

    @Test
    void restoresATerminalSourceWithZeroHttpAndNoDuplicateCommittedRows() throws Exception {
        Settings s = new Settings("terminal-savepoint", "projects");
        String row = record("1", "");
        List<JsonNode> wanted = List.of(expected("projects", "1", null, null, row));
        program(s.name, List.of(page("projects", 2, 1, 1, 1, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/clockodo-terminal.conf", id, s.variables()));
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
        program("terminal-restored", List.of());
        Future<Container.ExecResult> resumed =
                tasks.submit(() -> engine.restoreJob("/clockodo-terminal.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, wanted);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void serializesExactRow32AndRejectsChangedReplayBeforePublishingTheSuffix() throws Exception {
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 33; ++i) {
            rows.add(
                    record(
                            Integer.toString(1000 + i),
                            ",\"description\":\"synthetic-response-record\""));
        }
        for (String mode : List.of("resume", "changed")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed")) {
                replay.set(0, record("1000", ",\"description\":\"modified-provider-row\""));
            }
            String name = "reader-" + mode;
            program(
                    name,
                    List.of(
                            page("projects", 50, 1, 1, 33, rows.toArray(new String[0])),
                            page("projects", 50, 1, 1, 33, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 2);
        }
        program("reader-zero", List.of());
        success(engine.probe("zero"));
        consumed("reader-zero", 0);
    }

    private static String[] route(String resource) {
        for (String[] route : RESOURCES) {
            if (route[0].equals(resource)) {
                return route;
            }
        }
        throw new AssertionError("Missing fixture route");
    }

    private static String record(String id, String fields) {
        return "{\"id\":" + id + fields + "}";
    }

    private static String workDay(String user, String date) {
        return "{\"date\":\""
                + date
                + "\",\"users_id\":"
                + user
                + ",\"offset\":0,\"intervals\":[{\"time_since\":\""
                + date
                + "T08:00:00Z\",\"time_until\":null}]}";
    }

    private static String paging(
            String array, int limit, int page, int pages, int total, String... rows) {
        return "{\"paging\":{\"items_per_page\":"
                + limit
                + ",\"current_page\":"
                + page
                + ",\"count_pages\":"
                + pages
                + ",\"count_items\":"
                + total
                + "},\""
                + array
                + "\":"
                + array(rows)
                + "}";
    }

    private static ObjectNode page(
            String resource, int limit, int page, int pages, int total, String... rows) {
        String[] route = route(resource);
        String query = "items_per_page=" + limit + "&page=" + page;
        if (resource.equals("entries")) {
            query += "&time_since=" + START + "&time_until=" + END;
        }
        return get(BASE + route[1], paging(route[2], limit, page, pages, total, rows))
                .put("query", query);
    }

    private static ObjectNode list(String resource, String year, String... rows) {
        String[] route = route(resource);
        return get(BASE + route[1], "{\"" + route[2] + "\":" + array(rows) + "}")
                .put("query", year == null ? "" : "year=" + year);
    }

    private static ObjectNode access(String user, String response) {
        return get(BASE + "/v2/users/" + user + "/access/customers-projects", response);
    }

    private static ObjectNode work(
            String user, String first, String last, int pages, int total, String... rows) {
        return get(BASE + "/v2/workTimes", paging("work_time_days", 1000, 1, pages, total, rows))
                .put("query", "date_since=" + first + "&date_until=" + last + "&users_id=" + user);
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/clockodo.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            long baseline = engine.getCompletedCheckpointCount(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.getCompletedCheckpointCount(id) > baseline);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            engine.touch(s.name + ".release");
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, steps.size());
        return id;
    }

    private void delayAtLeast(String name, long millis) throws Exception {
        List<String> times = engine.lines(name + ".times");
        assertTrue(
                Long.parseLong(times.get(1)) - Long.parseLong(times.get(0)) >= millis,
                times.toString());
    }

    private static String array(String... records) {
        return "[" + String.join(",", records) + "]";
    }

    private static ObjectNode get(String path, String response) {
        return JSON.createObjectNode().put("path", path).put("query", "").put("response", response);
    }

    private static JsonNode expected(
            String resource, String id, String user, String year, String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("id", id)
                        .put("user_id", user)
                        .put("year", year);
        row.set("record", JSON.readTree(payload));
        return row;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(
                    parsed.isObject()
                            && parsed.size() == 5
                            && parsed.has("id")
                            && parsed.has("user_id")
                            && parsed.has("year"),
                    line);
            assertTrue(parsed.path("record").isTextual(), line);
            ObjectNode row = (ObjectNode) parsed;
            row.set("record", JSON.readTree(parsed.path("record").textValue()));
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
        return engine.executeJob("/clockodo.conf", jobId(), settings.variables());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(ClockodoPeer.TOKEN), "data API key leaked");
        assertFalse(output.contains(ClockodoPeer.EMAIL), "authentication email leaked");
        assertFalse(output.contains(ClockodoPeer.BASIC), "Basic credential leaked");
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
                                "CN=" + hostname,
                                "-ext",
                                "SAN=dns:" + hostname,
                                "-storetype",
                                "PKCS12",
                                "-keystore",
                                store.toString(),
                                "-storepass",
                                ClockodoPeer.PASSWORD,
                                "-keypass",
                                ClockodoPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, ClockodoPeer.PASSWORD.toCharArray());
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
     * Synthetic job settings with explicit paging and transport limits.
     *
     * <p>Each invocation passes a fresh argument array to the real engine container.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String trust = ClockodoIT.trust;
        String token = ClockodoPeer.TOKEN;
        int request = 60000;
        int operation = 70000;
        int retries;
        int interval;
        int retryDelay = 60000;
        int bytes = 8388608;
        int pages = 10000;
        int scanPages = 100000;
        String email = ClockodoPeer.EMAIL;
        String application = ClockodoPeer.APP;
        String contact = ClockodoPeer.CONTACT;
        String start = "2024-02-01T09:10:11Z";
        String end = "2024-03-03";
        List<Integer> years = List.of(2024);
        int maxItems = 10000;
        int pageSize = 2;

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            ArrayNode selection = JSON.createArrayNode();
            for (String resource : resources) {
                selection.add(resource);
            }
            List<String> values =
                    new ArrayList<>(
                            List.of(
                                    "api.output=" + name,
                                    "api.resources=" + selection,
                                    "api.token=" + token,
                                    "api.certificate=" + trust,
                                    "api.request_timeout=" + request,
                                    "api.operation_timeout=" + operation,
                                    "api.retries=" + retries,
                                    "api.retry_delay=" + retryDelay,
                                    "api.bytes=" + bytes,
                                    "api.pages=" + pages,
                                    "api.scan_pages=" + scanPages,
                                    "api.email=" + email,
                                    "api.application=" + application,
                                    "api.contact=" + contact,
                                    "api.start=" + start,
                                    "api.end=" + end,
                                    "api.years=" + years,
                                    "api.max_items=" + maxItems,
                                    "api.interval=" + interval,
                                    "api.page_size=" + pageSize));
            return values.toArray(new String[0]);
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/clockodo-peer";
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
            container.withExtraHost(ClockodoPeer.HOST, "127.0.0.1");
            container.withExtraHost("clockodo-trap.invalid", "127.0.0.1");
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
                stage(container, ClockodoPeer.class);
                stage(container, ClockodoRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Clockodo fixture", failure);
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
                    ClockodoPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/clockodo.conf",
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
                            + "/libs/*:"
                            + SEATUNNEL_HOME
                            + "starter/"
                            + getStartModuleName()
                            + ".jar:/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*",
                    ClockodoRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/clockodo-" + name;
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
