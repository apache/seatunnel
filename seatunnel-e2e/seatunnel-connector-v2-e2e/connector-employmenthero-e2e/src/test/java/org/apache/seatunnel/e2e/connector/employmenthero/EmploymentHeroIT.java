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
package org.apache.seatunnel.e2e.connector.employmenthero;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.employmenthero.EmploymentHeroRecoveryProbe;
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
import java.net.URLEncoder;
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
import java.util.Locale;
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
 * Verifies native native OAuth, discovered parent ownership and exact page recovery through the
 * Java 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify native query/form authentication, checked one-based page
 * traversal and fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EmploymentHeroIT extends TestSuiteBase {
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

    @BeforeAll
    void startsOnlyOwnedTlsAndEngineServices() throws Exception {
        trust =
                identity(
                        "trusted",
                        EmploymentHeroPeer.HOST + ",dns:" + EmploymentHeroPeer.TOKEN_HOST);
        wrongTrust =
                identity(
                        "untrusted",
                        EmploymentHeroPeer.HOST + ",dns:" + EmploymentHeroPeer.TOKEN_HOST);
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

    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"";

    private static final String ORG = uuid(1),
            ORG_TWO = uuid(2),
            EMP = uuid(101),
            EMP_TWO = uuid(102);

    @Test
    void readsAllTenCollectionsThroughRealDiscoveredOrganisationEmployeeRelationships()
            throws Exception {
        Settings s = new Settings("all-ten");
        s.resources = null;
        List<ObjectNode> steps = new ArrayList<>();
        steps.add(grant());
        steps.add(
                page(
                        "organisations",
                        null,
                        null,
                        1,
                        20,
                        1,
                        2,
                        record(ORG, ""),
                        record(ORG_TWO, "")));
        List<JsonNode> wanted =
                new ArrayList<>(
                        List.of(
                                expected("organisations", ORG, null, record(ORG, "")),
                                expected("organisations", ORG_TWO, null, record(ORG_TWO, ""))));
        for (String org : List.of(ORG, ORG_TWO)) {
            String raw =
                    record(
                            EMP,
                            ",\"account_email\":\"fixture@example.invalid\",\"teams\":[{\"id\":\""
                                    + uuid(900)
                                    + "\",\"name\":\"Group\"}]"
                                    + EXTRA);
            steps.add(page("employees", org, null, 1, 20, 1, 1, raw));
            wanted.add(expected("employees", org, EMP, raw));
        }
        int id = 1000;
        for (String resource :
                List.of(
                        "leave_requests",
                        "employee_certifications",
                        "pay_details",
                        "teams",
                        "policies",
                        "certifications",
                        "custom_fields",
                        "employee_custom_fields"))
            for (String org : List.of(ORG, ORG_TWO)) {
                boolean employee =
                        List.of("employee_certifications", "pay_details", "employee_custom_fields")
                                .contains(resource);
                String fields =
                        resource.equals("pay_details")
                                ? ",\"salary\":123456789.12345678900,\"effective_from\":\"2020-01-01\",\"currency\":\"AUD\""
                                : resource.equals("employee_custom_fields")
                                        ? ",\"value\":[{\"id\":\"option\",\"value\":\"selected\"}]"
                                        : resource.equals("certifications")
                                                ? ",\"additional_info_files\":[\"https://employmenthero-trap.invalid/file\"],\"frequency_attributes\":{}"
                                                : ",\"name\":\"fixture\"";
                String raw = record(uuid(id++), fields + EXTRA);
                steps.add(page(resource, org, employee ? EMP : null, 1, 20, 1, 1, raw));
                wanted.add(expected(resource, org, employee ? EMP : null, raw));
            }
        program(s.name, steps);
        success(run(s));
        consumed(s.name, 20);
        assertRows(s.name, wanted);
    }

    @Test
    void discoversUnselectedParentsWithoutOutputOrDuplicateChildExpansion() throws Exception {
        Settings s = new Settings("hidden-dependencies");
        s.resources = "pay_details";
        String org = record(ORG, ""),
                employee = record(EMP, ""),
                pay = record(uuid(200), ",\"salary\":50");
        program(
                s.name,
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 1, 2, org, org),
                        page("employees", ORG, null, 1, 20, 1, 2, employee, employee),
                        page("pay_details", ORG, EMP, 1, 20, 1, 1, pay)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(s.name, List.of(expected("pay_details", ORG, EMP, pay)));
        Settings empty = new Settings("no-organisations");
        empty.resources = null;
        program(empty.name, List.of(grant(), page("organisations", null, null, 1, 20, 0, 0)));
        success(run(empty));
        consumed(empty.name, 2);
        assertRows(empty.name, List.of());
        Settings noEmployees = new Settings("no-employees");
        noEmployees.resources = "employee_certifications,pay_details,employee_custom_fields";
        program(
                noEmployees.name,
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 1, 1, org),
                        page("employees", ORG, null, 1, 20, 0, 0)));
        success(run(noEmployees));
        consumed(noEmployees.name, 3);
        assertRows(noEmployees.name, List.of());
        Settings selected = new Settings("selected-identities");
        selected.resources = "employees,pay_details";
        selected.organisations = ORG_TWO;
        selected.employees = EMP_TWO;
        String selectedEmployee = record(EMP_TWO, "");
        String selectedPay = record(uuid(300), ",\"salary\":50");
        program(
                selected.name,
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 2, 2, record(ORG, "")),
                        page("organisations", null, null, 2, 20, 2, 2, record(ORG_TWO, "")),
                        page(
                                "employees",
                                ORG_TWO,
                                null,
                                1,
                                20,
                                1,
                                2,
                                record(EMP, ""),
                                selectedEmployee),
                        page("pay_details", ORG_TWO, EMP_TWO, 1, 20, 1, 1, selectedPay)));
        success(run(selected));
        consumed(selected.name, 5);
        assertRows(
                selected.name,
                List.of(
                        expected("employees", ORG_TWO, EMP_TWO, selectedEmployee),
                        expected("pay_details", ORG_TWO, EMP_TWO, selectedPay)));
        Settings badSelector = new Settings("bad-selector");
        badSelector.organisations = "../bad";
        fails(badSelector, List.of(), "organisation_ids");
        Settings duplicateSelector = new Settings("duplicate-selector");
        duplicateSelector.employees = EMP + "," + EMP;
        fails(duplicateSelector, List.of(), "employee_ids");
    }

    @Test
    void followsNativeTotalPagesAcrossShortEmptyAndFullTerminalPages() throws Exception {
        Settings s = new Settings("native-pages");
        String a = record(ORG, ""), b = record(ORG_TWO, "");
        program(
                s.name,
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 3, 2, a),
                        page("organisations", null, null, 2, 20, 3, 2),
                        page("organisations", null, null, 3, 20, 3, 2, b)));
        success(run(s));
        consumed(s.name, 4);
        assertRows(
                s.name,
                List.of(
                        expected("organisations", ORG, null, a),
                        expected("organisations", ORG_TWO, null, b)));
        Settings hundred = new Settings("hundred");
        hundred.page = 100;
        List<String> rows = new ArrayList<>();
        List<JsonNode> wanted = new ArrayList<>();
        for (int i = 1; i <= 100; i++) {
            String row = record(uuid(i), "");
            rows.add(row);
            wanted.add(expected("organisations", uuid(i), null, row));
        }
        program(
                hundred.name,
                List.of(
                        grant(),
                        page(
                                "organisations",
                                null,
                                null,
                                1,
                                100,
                                1,
                                100,
                                rows.toArray(new String[0]))));
        success(run(hundred));
        consumed(hundred.name, 2);
        assertRows(hundred.name, wanted);
        Settings over = new Settings("page-over");
        over.page = 101;
        fails(over, List.of(), "page_size");
        Settings budget = new Settings("page-budget");
        budget.pages = 1;
        fails(
                budget,
                List.of(grant(), page("organisations", null, null, 1, 20, 2, 2, a)),
                "max_pages_per_resource");
    }

    @Test
    void rejectsInvalidNativePaginationEnvelopesAndUuidIdentitiesBeforePageOutput()
            throws Exception {
        int i = 0;
        for (String key : List.of("page_index", "item_per_page", "total_items", "total_pages"))
            for (JsonNode value :
                    List.of(
                            JSON.getNodeFactory().textNode("1"),
                            JSON.getNodeFactory().numberNode(-1),
                            JSON.getNodeFactory().nullNode())) {
                ObjectNode step = page("organisations", null, null, 1, 20, 1, 1, record(ORG, ""));
                ObjectNode body = (ObjectNode) JSON.readTree(step.path("response").asText());
                ((ObjectNode) body.path("data")).set(key, value);
                step.put("response", body.toString());
                fails(new Settings("bad-meta-" + i++), List.of(grant(), step), "pagination");
            }
        for (String raw :
                List.of(
                        "{}",
                        "[]",
                        "{\"error\":\"private-provider-message\"}",
                        "{\"data\":{\"items\":null}}"))
            fails(
                    new Settings("bad-envelope-" + i++),
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0).put("response", raw)),
                    "envelope");
        for (String raw :
                List.of(
                        "{}",
                        "{\"id\":null}",
                        "{\"id\":1}",
                        "{\"id\":\"not-a-uuid\"}",
                        "{\"id\":\"../employees\"}"))
            fails(
                    new Settings("bad-id-" + i++),
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 1, 2, record(ORG, ""), raw)),
                    "invalid native id");
        Settings mismatch = new Settings("returned-page");
        ObjectNode wrong = page("organisations", null, null, 1, 20, 2, 1, record(ORG, ""));
        ObjectNode wrongBody = (ObjectNode) JSON.readTree(wrong.path("response").asText());
        ((ObjectNode) wrongBody.path("data")).put("page_index", 2);
        wrong.put("response", wrongBody.toString());
        fails(mismatch, List.of(grant(), wrong), "pagination");
    }

    @Test
    void enforcesDiscoveryBudgetsAtomicallyForOrganisationsAndEmployeeRelationships()
            throws Exception {
        Settings orgs = new Settings("org-cap");
        orgs.subjects = 1;
        fails(
                orgs,
                List.of(
                        grant(),
                        page(
                                "organisations",
                                null,
                                null,
                                1,
                                20,
                                1,
                                2,
                                record(ORG, ""),
                                record(ORG_TWO, ""))),
                "max_subjects");
        Settings employees = new Settings("employee-cap");
        employees.resources = "employees";
        employees.subjects = 2;
        fails(
                employees,
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 1, 1, record(ORG, "")),
                        page(
                                "employees",
                                ORG,
                                null,
                                1,
                                20,
                                1,
                                2,
                                record(EMP, ""),
                                record(EMP_TWO, ""))),
                "max_subjects");
        Settings exact = new Settings("subject-exact");
        exact.resources = "employees";
        exact.subjects = 2;
        String row = record(EMP, "");
        program(
                exact.name,
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 1, 1, record(ORG, "")),
                        page("employees", ORG, null, 1, 20, 1, 1, row)));
        success(run(exact));
        consumed(exact.name, 3);
        assertRows(exact.name, List.of(expected("employees", ORG, EMP, row)));
    }

    @Test
    void validatesCredentialsResourcesAndBudgetsBeforeAnyNetworkRequest() throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_subjects",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms",
                        "max_retry_delay_ms")) {
            Settings s = new Settings("option-" + key);
            s.override = key;
            s.overrideValue = 0;
            fails(s, List.of(), key);
        }
        for (String key : List.of("client_id", "client_secret", "refresh_token")) {
            Settings s = new Settings("credential-" + key);
            s.override = key;
            s.overrideValue = "";
            fails(s, List.of(), key);
        }
        for (String resources : List.of("unknown", "employees,employees")) {
            Settings s = new Settings("resource-" + resources.length());
            s.resources = resources;
            fails(s, List.of(), "resources");
        }
    }

    @Test
    void refreshesByNativeQueryAndFormExpiryAndOneUnauthorizedReadUsingTheLatestRefreshToken()
            throws Exception {
        Settings expiry = new Settings("token-expiry");
        String a = record(ORG, ""), b = record(ORG_TWO, "");
        program(
                expiry.name,
                List.of(
                        grant(EmploymentHeroPeer.REFRESH_TOKEN, EmploymentHeroPeer.TOKEN, 1),
                        page("organisations", null, null, 1, 20, 2, 2, a).put("delay_ms", 1100),
                        grant(
                                EmploymentHeroPeer.ROTATED_REFRESH_TOKEN,
                                EmploymentHeroPeer.SECOND_TOKEN,
                                900),
                        page("organisations", null, null, 2, 20, 2, 2, b)
                                .put("bearer", EmploymentHeroPeer.SECOND_TOKEN)));
        success(run(expiry));
        consumed(expiry.name, 4);
        assertRows(
                expiry.name,
                List.of(
                        expected("organisations", ORG, null, a),
                        expected("organisations", ORG_TWO, null, b)));
        Settings renewal = new Settings("unauthorized-renewal");
        program(
                renewal.name,
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 0, 0).put("status", 401),
                        grant(
                                EmploymentHeroPeer.ROTATED_REFRESH_TOKEN,
                                EmploymentHeroPeer.SECOND_TOKEN,
                                900),
                        page("organisations", null, null, 1, 20, 0, 0)
                                .put("bearer", EmploymentHeroPeer.SECOND_TOKEN)));
        success(run(renewal));
        consumed(renewal.name, 4);
        Settings twice = new Settings("unauthorized-twice");
        twice.retries = 3;
        fails(
                twice,
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 0, 0).put("status", 401),
                        grant(
                                EmploymentHeroPeer.ROTATED_REFRESH_TOKEN,
                                EmploymentHeroPeer.SECOND_TOKEN,
                                900),
                        page("organisations", null, null, 1, 20, 0, 0)
                                .put("bearer", EmploymentHeroPeer.SECOND_TOKEN)
                                .put("status", 401)),
                "HTTP 401 after renewing");
    }

    @Test
    void boundsTokenThrottlingAndNeverBlindlyReplaysUnknownOrInvalidTokenPosts() throws Exception {
        Settings throttled = new Settings("token-throttle");
        throttled.retries = 1;
        program(
                throttled.name,
                List.of(
                        grant().put("status", 429).put("Retry-After", "1"),
                        grant(),
                        page("organisations", null, null, 1, 20, 0, 0)));
        success(run(throttled));
        consumed(throttled.name, 3);
        delayAtLeast(throttled.name, 1000);
        Settings disconnected = new Settings("token-disconnect");
        disconnected.retries = 3;
        fails(
                disconnected,
                List.of(grant().put("mode", "disconnect")),
                "token request did not complete");
        Settings server = new Settings("token-server-error");
        server.retries = 3;
        fails(
                server,
                List.of(grant().put("status", 503).put("response", "private-provider-message")),
                "token HTTP 503");
        int i = 0;
        for (String raw :
                List.of(
                        "{}",
                        "{\"access_token\":\"x\",\"token_type\":\"Bearer\",\"expires_in\":0,\"refresh_token\":\"r\"}",
                        "{\"access_token\":\"x\",\"token_type\":\"Basic\",\"expires_in\":900,\"refresh_token\":\"r\"}",
                        "{\"access_token\":\"x\",\"token_type\":\"Bearer\",\"expires_in\":900}")) {
            Settings s = new Settings("invalid-token-" + i++);
            s.retries = 3;
            fails(s, List.of(grant().put("response", raw)), "invalid account token response");
        }
        fails(
                new Settings("expired-during-grant"),
                List.of(
                        grant(EmploymentHeroPeer.REFRESH_TOKEN, EmploymentHeroPeer.TOKEN, 1)
                                .put("delay_ms", 1200)),
                "expired during acquisition");
    }

    @Test
    void retriesOnlyBoundedTransientReadsAndRetainsPrivateFailureDiagnostics() throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("transient-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0)
                                    .put("status", status)
                                    .put("Retry-After", "1"),
                            page("organisations", null, null, 1, 20, 0, 0)));
            success(run(s));
            consumed(s.name, 3);
            delayBetweenAtLeast(s.name, 1, 2, 1000);
        }
        for (int status : List.of(400, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        fails(
                new Settings("redirect"),
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 0, 0)
                                .put("status", 302)
                                .put("mode", "redirect")),
                "HTTP 302");
        Settings huge = new Settings("huge-advice");
        huge.retries = 3;
        fails(
                huge,
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 0, 0)
                                .put("status", 429)
                                .put("Retry-After", "99999")),
                "retry delay exceeds");
    }

    @Test
    void boundsWireDecodedJsonUtf8MediaAndMalformedSuccessfulBodiesWithoutReplay()
            throws Exception {
        String empty = page("organisations", null, null, 1, 20, 0, 0).path("response").asText(),
                exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0)
                                    .put("response", exact)
                                    .put("mode", mode)));
            success(run(s));
            consumed(s.name, 2);
            Settings over = new Settings("over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0)
                                    .put("response", exact + " ")
                                    .put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings s = new Settings("stored-" + chunked);
            s.bytes = 1024;
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("gzip-" + mode);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0).put("mode", mode)),
                    "EmploymentHero");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0).put("mime", mime)),
                    "EmploymentHero");
        fails(
                new Settings("utf8"),
                List.of(
                        grant(),
                        page("organisations", null, null, 1, 20, 0, 0)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw : List.of("{\"data\":{},\"data\":{}}", empty + " {}"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0).put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        grant(),
                        page(
                                "organisations",
                                null,
                                null,
                                1,
                                20,
                                1,
                                1,
                                record(
                                        ORG,
                                        ",\"nested\":" + "[".repeat(95) + "0" + "]".repeat(95)))),
                "JSON");
    }

    @Test
    void verifiesTlsAndClosesTokenAndDataSocketsBeforeCancellationOrDeadlineCleanup()
            throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        for (boolean token : List.of(true, false)) {
            Settings s = new Settings("cancel-" + token);
            List<ObjectNode> steps =
                    token
                            ? List.of(grant().put("mode", "trickle"))
                            : List.of(
                                    grant(),
                                    page("organisations", null, null, 1, 20, 0, 0)
                                            .put("mode", "trickle"));
            program(s.name, steps);
            String id = jobId();
            Future<Container.ExecResult> running = tasks.submit(() -> s.executeJob(engine, id));
            try {
                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".started"));
                success(engine.cancelJob(id));
                running.get(30, TimeUnit.SECONDS);
                Awaitility.await()
                        .atMost(10, TimeUnit.SECONDS)
                        .until(() -> engine.exists(s.name + ".disconnected"));
            } finally {
                engine.touch(s.name + ".release");
                if (!running.isDone()) {
                    engine.cancelJob(id);
                    running.cancel(true);
                }
            }
            consumed(s.name, steps.size());
            assertRows(s.name, List.of());
        }
        Settings headers = new Settings("token-deadline");
        headers.timeout = 1000;
        headers.operation = 1000;
        fails(headers, List.of(grant().put("delay_ms", 2500)), "deadline");
        Settings body = new Settings("data-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(
                    body,
                    List.of(
                            grant(),
                            page("organisations", null, null, 1, 20, 0, 0).put("mode", "trickle")),
                    "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnected"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresOrganisationDiscoveryWithoutReissuingTheOrganisationList() throws Exception {
        Settings s = new Settings("org-discovery-savepoint");
        s.resources = "employees";
        String employee = record(EMP, EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                grant(),
                                page("organisations", null, null, 1, 20, 1, 1, record(ORG, "")),
                                page("employees", ORG, null, 1, 20, 1, 1, employee)
                                        .put("mode", "partial")));
        assertRows(s.name, List.of());
        s.secret = "rotated-same-application-secret+/=";
        program(
                "org-discovery-restored",
                List.of(
                        grant().put("secret", s.secret),
                        page("employees", ORG, null, 1, 20, 1, 1, employee)));
        success(s.restoreJob(engine, id));
        consumed("org-discovery-restored", 2);
        assertRows(s.name, List.of(expected("employees", ORG, EMP, employee)));
    }

    @Test
    void restoresEmployeeDiscoveryWithoutReissuingItsParents() throws Exception {
        Settings s = new Settings("employee-discovery-savepoint");
        s.resources = "pay_details";
        String pay = record(uuid(200), EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                grant(),
                                page("organisations", null, null, 1, 20, 1, 1, record(ORG, "")),
                                page("employees", ORG, null, 1, 20, 1, 1, record(EMP, "")),
                                page("pay_details", ORG, EMP, 1, 20, 1, 1, pay)
                                        .put("mode", "partial")));
        program(
                "employee-discovery-restored",
                List.of(grant(), page("pay_details", ORG, EMP, 1, 20, 1, 1, pay)));
        success(s.restoreJob(engine, id));
        consumed("employee-discovery-restored", 2);
        assertRows(s.name, List.of(expected("pay_details", ORG, EMP, pay)));
    }

    @Test
    void restoresTheNextParentAndCommittedPageWithoutReplayingEarlierWork() throws Exception {
        Settings parent = new Settings("parent-savepoint");
        parent.resources = "employees";
        String first = record(EMP, ""), second = record(EMP_TWO, "");
        String id =
                saveBlocked(
                        parent,
                        List.of(
                                grant(),
                                page(
                                        "organisations",
                                        null,
                                        null,
                                        1,
                                        20,
                                        1,
                                        2,
                                        record(ORG, ""),
                                        record(ORG_TWO, "")),
                                page("employees", ORG, null, 1, 20, 1, 1, first),
                                page("employees", ORG_TWO, null, 1, 20, 1, 1, second)
                                        .put("mode", "partial")));
        program(
                "parent-restored",
                List.of(grant(), page("employees", ORG_TWO, null, 1, 20, 1, 1, second)));
        success(parent.restoreJob(engine, id));
        consumed("parent-restored", 2);
        assertRows(
                parent.name,
                List.of(
                        expected("employees", ORG, EMP, first),
                        expected("employees", ORG_TWO, EMP_TWO, second)));
        Settings page = new Settings("page-savepoint");
        page.resources = "teams";
        String a = record(uuid(301), ""), b = record(uuid(302), "");
        String pageId =
                saveBlocked(
                        page,
                        List.of(
                                grant(),
                                page("organisations", null, null, 1, 20, 1, 1, record(ORG, "")),
                                page("teams", ORG, null, 1, 20, 2, 2, a),
                                page("teams", ORG, null, 2, 20, 2, 2, b).put("mode", "partial")));
        program("page-restored", List.of(grant(), page("teams", ORG, null, 2, 20, 2, 2, b)));
        success(page.restoreJob(engine, pageId));
        consumed("page-restored", 2);
        assertRows(
                page.name,
                List.of(expected("teams", ORG, null, a), expected("teams", ORG, null, b)));
    }

    @Test
    void verifiesPartialDiscoveryReplayMutationCopiesAndTerminalZeroWorkThroughPackagedReaders()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "changed-metadata",
                        "employee-partial",
                        "filtered-change")) {
            List<String> rows = new ArrayList<>();
            for (int i = 1; i <= 33; i++)
                rows.add(
                        record(
                                uuid(mode.equals("employee-partial") ? 100 + i : i),
                                ",\"marker\":\"synthetic-response-record\""));
            if (mode.equals("filtered-change"))
                rows.add(record(uuid(999), ",\"marker\":\"outside\""));
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("filtered-change"))
                replay.set(33, replay.get(33).replace("outside", "changed"));
            if (mode.equals("changed-prefix"))
                replay.set(0, replay.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                replay.set(32, replay.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 1; i <= 33; i++)
                    replay.set(
                            i - 1,
                            "{\"marker\":\"synthetic-response-record\",\"id\":\""
                                    + uuid(i)
                                    + "\"}");
            String resource = mode.equals("employee-partial") ? "employees" : "organisations",
                    org = mode.equals("employee-partial") ? ORG : null;
            List<ObjectNode> steps = new ArrayList<>(List.of(grant()));
            if (org != null)
                steps.add(page("organisations", null, null, 1, 50, 1, 1, record(ORG, "")));
            steps.add(
                    page(resource, org, null, 1, 50, 2, rows.size(), rows.toArray(new String[0])));
            steps.add(grant());
            steps.add(
                    page(
                            resource,
                            org,
                            null,
                            1,
                            50,
                            2,
                            mode.equals("changed-metadata") ? 34 : rows.size(),
                            replay.toArray(new String[0])));
            boolean reject = (mode.startsWith("changed-") || mode.equals("filtered-change"));
            if (!reject) steps.add(page(resource, org, null, 2, 50, 2, 33));
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    @Test
    void restoresATerminalSavepointWithoutAnyRequestOrDuplicateRows() throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/employmenthero-terminal.conf";
        String row = record(ORG, EXTRA);
        program(s.name, List.of(grant(), page("organisations", null, null, 1, 20, 1, 1, row)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.executeJob(engine, id));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    assertRows(
                                            s.name,
                                            List.of(expected("organisations", ORG, null, row))));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(s.name, 2);
        program("terminal-restored", List.of());
        Future<Container.ExecResult> resumed = tasks.submit(() -> s.restoreJob(engine, id));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected("organisations", ORG, null, row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    private static String uuid(int id) {
        return String.format(Locale.ROOT, "%08x-0000-0000-0000-000000000000", id);
    }

    private static String record(String id, String extra) {
        return "{\"id\":" + JSON.getNodeFactory().textNode(id) + extra + "}";
    }

    private static JsonNode expected(String resource, String org, String employee, String raw)
            throws IOException {
        JsonNode record = JSON.readTree(raw);
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("id", record.path("id").asText());
        if (org == null) row.putNull("organisation_id");
        else row.put("organisation_id", org);
        if (employee == null) row.putNull("employee_id");
        else row.put("employee_id", employee);
        row.set("record", record);
        return row;
    }

    private static ObjectNode grant() {
        return grant(EmploymentHeroPeer.REFRESH_TOKEN, EmploymentHeroPeer.TOKEN, 900);
    }

    private static ObjectNode grant(String refresh, String token, int expires) {
        String raw =
                JSON.createObjectNode()
                        .put("access_token", token)
                        .put("token_type", "bearer")
                        .put("expires_in", expires)
                        .put("refresh_token", EmploymentHeroPeer.ROTATED_REFRESH_TOKEN)
                        .toString();
        ObjectNode step =
                JSON.createObjectNode()
                        .put("path", "/oauth2/token")
                        .put("grant", true)
                        .put("response", raw);
        step.putObject("query").put("grant_type", "refresh_token").put("refresh_token", refresh);
        return step;
    }

    private static ObjectNode page(
            String resource,
            String org,
            String employee,
            int page,
            int size,
            long pages,
            long total,
            String... rows) {
        ObjectNode root = JSON.createObjectNode(), data = root.putObject("data");
        ArrayNode items = data.putArray("items");
        for (String raw : rows) {
            try {
                items.add(JSON.readTree(raw));
            } catch (IOException invalid) {
                throw new IllegalArgumentException("invalid independent fixture", invalid);
            }
        }
        data.put("page_index", page)
                .put("item_per_page", size)
                .put("total_items", total)
                .put("total_pages", pages);
        String path = "/api/v1/organisations";
        if (!resource.equals("organisations")) {
            path += "/" + org;
            if (employee != null) path += "/employees/" + employee;
            path +=
                    "/"
                            + (resource.equals("employee_certifications")
                                    ? "certifications"
                                    : resource.equals("employee_custom_fields")
                                            ? "custom_fields"
                                            : resource);
        }
        ObjectNode step =
                JSON.createObjectNode().put("path", path).put("response", root.toString());
        step.putObject("query")
                .put("page_index", Integer.toString(page))
                .put("item_per_page", Integer.toString(size));
        return step;
    }

    private void delayBetweenAtLeast(String name, int first, int second, long millis)
            throws Exception {
        List<String> times = engine.lines(name + ".times");
        assertTrue(
                Long.parseLong(times.get(second)) - Long.parseLong(times.get(first)) >= millis,
                times.toString());
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.executeJob(engine, id));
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

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 5, line);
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
        return settings.executeJob(engine, jobId());
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        for (String secret :
                List.of(
                        EmploymentHeroPeer.SECRET,
                        settings.secret,
                        EmploymentHeroPeer.ACCESS_KEY,
                        EmploymentHeroPeer.REFRESH_TOKEN,
                        EmploymentHeroPeer.ROTATED_REFRESH_TOKEN,
                        EmploymentHeroPeer.TOKEN,
                        EmploymentHeroPeer.SECOND_TOKEN)) {
            assertFalse(output.contains(secret), "native credential leaked");
            assertFalse(
                    output.contains(URLEncoder.encode(secret, StandardCharsets.UTF_8)),
                    "encoded credential leaked");
        }
        assertFalse(output.contains("private-provider-message"), "provider payload leaked");
        consumed(settings.name, steps.size());
        assertRows(settings.name, List.of());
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
                                EmploymentHeroPeer.PASSWORD,
                                "-keypass",
                                EmploymentHeroPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EmploymentHeroPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return Files.readString(directory.resolve(name + ".pem"));
    }

    /**
     * Supplies selected reads and bounded OAuth/discovery options through engine configuration.
     *
     * <p>Synthetic credentials are written as JSON in the temporary job configuration.
     */
    private static final class Settings {
        final String name;
        String trust = EmploymentHeroIT.trust,
                config = "/employmenthero.conf",
                resources = "organisations",
                secret = EmploymentHeroPeer.SECRET,
                organisations,
                employees,
                override;
        Object overrideValue;
        int page = 20,
                pages = 10000,
                subjects = 10000,
                bytes = 16777216,
                connect = 10000,
                timeout = 30000,
                operation = 120000,
                retries = 0,
                retryDelay = 60000;

        Settings(String name) {
            this.name = name;
        }

        Container.ExecResult executeJob(Engine engine, String id) throws Exception {
            return runJob(engine, id, false);
        }

        Container.ExecResult restoreJob(Engine engine, String id) throws Exception {
            return runJob(engine, id, true);
        }

        private Container.ExecResult runJob(Engine engine, String id, boolean restore)
                throws Exception {
            // The container discovers plugin names in the resource before it passes CLI variables.
            Path resources = Path.of("src", "test", "resources");
            String template = Files.readString(resources.resolve(config.substring(1)));
            Path jobConfig = Files.createTempFile(resources, "employmenthero-job-", ".conf");
            try {
                Files.writeString(
                        jobConfig, template.replace("${api.source}", source().toString()));
                String resource = "/" + jobConfig.getFileName();
                String output = "api.output=" + name;
                return restore
                        ? engine.restoreJob(resource, id, output)
                        : engine.executeJob(resource, id, output);
            } finally {
                Files.deleteIfExists(jobConfig);
            }
        }

        private ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("plugin_name", "EmploymentHero")
                            .put("parallelism", 1)
                            .put("plugin_output", "employmenthero_rows")
                            .put("client_id", EmploymentHeroPeer.ACCESS_KEY)
                            .put("client_secret", secret)
                            .put("refresh_token", EmploymentHeroPeer.REFRESH_TOKEN)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("max_subjects", subjects)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (resources != null) {
                ArrayNode selected = source.putArray("resources");
                for (String r : resources.split(",")) selected.add(r);
            }
            if (organisations != null) {
                ArrayNode ids = source.putArray("organisation_ids");
                for (String id : organisations.split(",")) ids.add(id);
            }
            if (employees != null) {
                ArrayNode ids = source.putArray("employee_ids");
                for (String id : employees.split(",")) ids.add(id);
            }
            if (override != null) {
                if (overrideValue instanceof Integer) source.put(override, (Integer) overrideValue);
                else source.put(override, (String) overrideValue);
            }
            return source;
        }
    }
    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/employmenthero-peer";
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
            container.withExtraHost(EmploymentHeroPeer.HOST, "127.0.0.1");
            container.withExtraHost(EmploymentHeroPeer.TOKEN_HOST, "127.0.0.1");
            container.withExtraHost("employmenthero-trap.invalid", "127.0.0.1");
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
                stage(container, EmploymentHeroPeer.class);
                stage(container, EmploymentHeroRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java EmploymentHero fixture", failure);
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
                    EmploymentHeroPeer.class.getName(),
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
                    EmploymentHeroRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/employmenthero-" + name;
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
