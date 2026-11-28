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
package org.apache.seatunnel.e2e.connector.commcare;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.commcare.CommCareRecoveryProbe;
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
 * Verifies native CommCare API reads through Java 11 Zeta.
 *
 * <p>Independent literal HTTPS fixtures validate each route, API key placement, scope and
 * continuation before committed full rows are compared as a multiset. No production resource table
 * is used to build fixtures.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CommCareIT extends TestSuiteBase {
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
        trust = identity("trusted", CommCarePeer.HOST);
        wrongTrust = identity("untrusted", CommCarePeer.HOST);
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

    private static final String PROJECT = "field-study";
    private static final String APPLICATION = "app-803";
    private static final String PREFIX = "/a/field-study/api";
    private static final String START = "2026-11-01T12:00:00.000123Z";
    private static final String END = "2026-11-01T12:00:00.004250Z";
    private static final String LOW = "2026-11-01T12:00:00";
    private static final String HIGH = "2026-11-01T12:00:00.004";
    private static final String SAME_INDEX = "2026-11-01T12:00:00.004083Z";
    private static final String NS_A = "urn:survey:daily";
    private static final String NS_B = "https://form-doc.invalid/λ?key=a+b&other=%20";
    private static final String NS_C = "urn:survey:other";
    private static final String SHARED_LABEL = "Shared display label";
    private static final String LOCAL_LABEL = "访谈 🌏";

    @Test
    void discoversAllNamespacesAndJoinsCasesAcrossTwoModulesAndNativePages() throws Exception {
        Settings settings = new Settings("all-contract", "forms", "cases");
        settings.formLimit = 2;
        settings.caseLimit = 2;
        String one = form("f1", NS_A, START);
        String two = form("f2", NS_A, START.substring(0, START.length() - 1));
        String three = form("f3", NS_A, "2026-11-01T12:00:00.001Z");
        String four = form("f4", NS_B, SAME_INDEX);
        String five = form("f5", NS_C, "2026-11-01T12:00:00.003Z");
        String clipped = form("clipped", NS_C, END);
        List<String> formIds = new ArrayList<>();
        for (int i = 0; i < 2000; i++) {
            formIds.add("foreign-" + i);
        }
        formIds.add("f1");
        String linked = relation("linked", START, formIds.toArray(new String[0]));
        String linkedOther = relation("linked-other", SAME_INDEX, "not-discovered", "f4", "f5");
        String unmatched =
                relation("unmatched", SAME_INDEX, "clipped", "different-application-form");
        String beforeStart = relation("out-of-window-case", "2026-11-01T12:00:00.000100Z", "f1");
        List<ObjectNode> steps =
                List.of(
                        discover(
                                module(
                                        definition(NS_A, "en", " " + SHARED_LABEL + " "),
                                        definition(NS_B, "en", SHARED_LABEL)),
                                module(
                                        definition(NS_C, "zh", LOCAL_LABEL),
                                        definition(NS_A, "de", "Repeated"))),
                        forms(NS_A, 0, 2, 3, "?offset=2&limit=2", one, two),
                        forms(NS_A, 2, 2, 3, null, three),
                        forms(NS_B, 0, 2, 1, null, four),
                        forms(NS_C, 0, 2, 2, null, five, clipped),
                        cases(0, 2, 4, PREFIX + "/case/v1/?offset=2", linked, unmatched),
                        cases(2, 2, 4, null, linkedOther, beforeStart));
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, steps.size());
        assertRows(
                settings.name,
                List.of(
                        expected("forms", "f1", NS_A, SHARED_LABEL, START, one),
                        expected("forms", "f2", NS_A, SHARED_LABEL, START, two),
                        expected(
                                "forms",
                                "f3",
                                NS_A,
                                SHARED_LABEL,
                                "2026-11-01T12:00:00.001Z",
                                three),
                        expected("forms", "f4", NS_B, SHARED_LABEL, SAME_INDEX, four),
                        expected(
                                "forms", "f5", NS_C, LOCAL_LABEL, "2026-11-01T12:00:00.003Z", five),
                        expected("cases", "linked", null, null, START, linked),
                        expected("cases", "linked-other", null, null, SAME_INDEX, linkedOther)));
    }

    @Test
    void readsHiddenFormsWhenOnlyCasesAreSelected() throws Exception {
        Settings settings = new Settings("case-only", "cases");
        String target = relation("c1", START, "f1");
        String unrelated = relation("c2", START, "other-form");
        program(
                settings.name,
                List.of(
                        discover(module(definition(NS_A, "es", "Lectura"))),
                        forms(NS_A, 0, settings.formLimit, 1, null, form("f1", NS_A, START)),
                        cases(0, settings.caseLimit, 2, null, unrelated, target)));
        success(run(settings));
        consumed(settings.name, 3);
        assertRows(settings.name, List.of(expected("cases", "c1", null, null, START, target)));
    }

    @Test
    void omitsCaseRequestsWhenTheSelectedFormsHaveNoIdsInTheWindow() throws Exception {
        Settings settings = new Settings("empty-index", "forms", "cases");
        program(
                settings.name,
                List.of(
                        discover(module(definition(NS_A, "en", "Label"))),
                        forms(NS_A, 0, settings.formLimit, 1, null, form("upper", NS_A, END))));
        success(run(settings));
        consumed(settings.name, 2);
        assertRows(settings.name, List.of());
    }

    @Test
    void supportsAnEmptyApplicationWithoutInventingFormsOrCases() throws Exception {
        Settings settings = new Settings("empty-application", "forms", "cases");
        program(settings.name, List.of(discover()));
        success(run(settings));
        consumed(settings.name, 1);
        assertRows(settings.name, List.of());
    }

    @Test
    void preservesZeroFractionAndUnnamedUnicodeFormValues() throws Exception {
        Settings settings = new Settings("zero-fraction-time", "forms");
        settings.start = "2026-11-01T20:00:00+08:00";
        String raw = form("零时", NS_C, "2026-11-01T12:00:00");
        program(
                settings.name,
                List.of(
                        discover(module("{\"xmlns\":" + quote(NS_C) + ",\"name\":{}}")),
                        forms(NS_C, 0, settings.formLimit, 1, null, raw)));
        success(run(settings));
        consumed(settings.name, 2);
        assertRows(
                settings.name,
                List.of(expected("forms", "零时", NS_C, null, "2026-11-01T12:00:00Z", raw)));
    }

    @Test
    void followsShortAndEmptyNativePagesWithValidatedNextLinks() throws Exception {
        Settings settings = new Settings("empty-page-with-next", "forms");
        settings.formLimit = 2;
        String a = form("first", NS_A, START), b = form("last", NS_A, SAME_INDEX);
        List<ObjectNode> steps =
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, 2, 5, "?offset=2", a),
                        forms(
                                NS_A,
                                2,
                                2,
                                5,
                                "https://commcare.test" + PREFIX + "/form/v1/?offset=4&limit=2"),
                        forms(NS_A, 4, 2, 5, null, b));
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, steps.size());
        assertRows(
                settings.name,
                List.of(
                        expected("forms", "first", NS_A, "Form", START, a),
                        expected("forms", "last", NS_A, "Form", SAME_INDEX, b)));
    }

    @Test
    void bisectsOversizedWindowsAtTheIndexPrecisionWithoutLosingBoundaryRows() throws Exception {
        Settings settings = new Settings("split-windows", "forms");
        settings.formLimit = 1;
        settings.windowRows = 2;
        String pivot = "2026-11-01T12:00:00.002Z";
        String first = form("at-start", NS_A, START);
        String second = form("at-pivot", NS_A, pivot);
        String last = form("before-end", NS_A, SAME_INDEX);
        String upper = form("exclusive-end", NS_A, END);
        List<ObjectNode> steps =
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, 1, 4, "?offset=1", first),
                        formsWindow(NS_A, 0, 1, 1, null, LOW, "2026-11-01T12:00:00.001", first),
                        formsWindow(
                                NS_A,
                                0,
                                1,
                                3,
                                "?offset=1",
                                "2026-11-01T12:00:00.002",
                                HIGH,
                                second),
                        formsWindow(
                                NS_A,
                                0,
                                1,
                                1,
                                null,
                                "2026-11-01T12:00:00.002",
                                "2026-11-01T12:00:00.002",
                                second),
                        formsWindow(
                                NS_A, 0, 1, 2, "?offset=1", "2026-11-01T12:00:00.003", HIGH, last),
                        formsWindow(NS_A, 1, 1, 2, null, "2026-11-01T12:00:00.003", HIGH, upper));
        program(settings.name, steps);
        success(run(settings));
        consumed(settings.name, steps.size());
        assertRows(
                settings.name,
                List.of(
                        expected("forms", "at-start", NS_A, "Form", START, first),
                        expected("forms", "at-pivot", NS_A, "Form", pivot, second),
                        expected("forms", "before-end", NS_A, "Form", SAME_INDEX, last)));
    }

    @Test
    void failsAnUnsplittableMillisecondCohortBeforePublishingAnything() throws Exception {
        Settings settings = new Settings("dense-bucket", "forms");
        settings.formLimit = 1;
        settings.windowRows = 1;
        settings.end = "2026-11-01T12:00:00.000990Z";
        fails(
                settings,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        formsWindow(
                                NS_A, 0, 1, 2, "?offset=1", LOW, LOW, form("first", NS_A, START))),
                "millisecond cohort exceeds max_window_rows");
        assertRows(settings.name, List.of());
    }

    @Test
    void refusesToResplitAPartiallyPublishedWindowWhenItsCountGrows() throws Exception {
        Settings settings = new Settings("growing-window", "forms");
        settings.formLimit = 1;
        settings.windowRows = 2;
        fails(
                settings,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, 1, 2, "?offset=1", form("first", NS_A, START)),
                        forms(NS_A, 1, 1, 3, "?offset=2", form("second", NS_A, START))),
                "window grew beyond max_window_rows");
    }

    @Test
    void rejectsContinuationChangingOriginProjectPathOrLockedQuery() throws Exception {
        List<String> bad =
                List.of(
                        "https://commcare-trap.invalid" + PREFIX + "/form/v1/?offset=1",
                        "/a/other/api/form/v1/?offset=1",
                        PREFIX + "/case/v1/?offset=1",
                        "?offset=1&app_id=other",
                        "?offset=1&xmlns=urn%3Aother",
                        "?offset=1&indexed_on_end=2027-01-01T00%3A00%3A00",
                        "?offset=1&offset=2",
                        "?offset=1&limit=1000",
                        "?offset=1&username=other",
                        "?offset=1#fragment");
        for (int index = 0; index < bad.size(); index++) {
            Settings settings = new Settings("unsafe-next-" + index, "forms");
            settings.formLimit = 1;
            fails(
                    settings,
                    List.of(
                            discover(module(definition(NS_A, "en", "Form"))),
                            forms(
                                    NS_A,
                                    0,
                                    1,
                                    2,
                                    bad.get(index),
                                    form("must-stay-hidden", NS_A, START))),
                    "continuation changed");
            assertRows(settings.name, List.of());
        }
    }

    @Test
    void rejectsNonadvancingAndInconsistentTerminalContinuations() throws Exception {
        Settings loop = new Settings("next-loop", "forms");
        loop.formLimit = 1;
        fails(
                loop,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, 1, 2, "?offset=0", form("not-published", NS_A, START))),
                "offset did not advance");
        Settings terminal = new Settings("early-terminal", "forms");
        terminal.formLimit = 1;
        fails(
                terminal,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, 1, 20, null, form("not-published", NS_A, START))),
                "inconsistent continuation");
    }

    @Test
    void checksApplicationIdentityAndRejectsPartialModuleErrors() throws Exception {
        fails(
                new Settings("wrong-app-id", "forms"),
                List.of(application("{\"id\":\"other-app\",\"modules\":[]}")),
                "does not match the requested ID");
        fails(
                new Settings("module-error", "forms"),
                List.of(discover("{\"error\":\"private-provider-message\"}")),
                "invalid or oversized module forms");
        fails(
                new Settings("missing-namespace", "forms"),
                List.of(discover(module("{\"name\":{}}"))),
                "missing or invalid form namespace");
    }

    @Test
    void refusesCrossScopeFormRowsAndMalformedCaseLinkage() throws Exception {
        Settings crossDomain = new Settings("foreign-domain-form", "forms");
        fails(
                crossDomain,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(
                                NS_A,
                                0,
                                crossDomain.formLimit,
                                1,
                                null,
                                form("foreign", NS_A, START)
                                        .replace(PROJECT, "different-project"))),
                "record did not belong to the requested project");
        Settings crossApp = new Settings("foreign-app-form", "forms");
        fails(
                crossApp,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(
                                NS_A,
                                0,
                                crossApp.formLimit,
                                1,
                                null,
                                form("foreign", NS_A, START)
                                        .replace(APPLICATION, "different-app"))),
                "form did not belong to the requested application");
        Settings crossNamespace = new Settings("foreign-ns-form", "forms");
        fails(
                crossNamespace,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(
                                NS_A,
                                0,
                                crossNamespace.formLimit,
                                1,
                                null,
                                form("foreign", NS_C, START))),
                "form did not belong to the requested namespace");
        Settings brokenLink = new Settings("invalid-case-linkage", "cases");
        fails(
                brokenLink,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, brokenLink.formLimit, 1, null, form("f1", NS_A, START)),
                        cases(
                                0,
                                brokenLink.caseLimit,
                                1,
                                null,
                                relation("c1", START, "f1").replace("[\"f1\"]", "[17]"))),
                "invalid case form ID");
    }

    @Test
    void rejectsARepeatedFormIdAndAnOverflowingRelationshipIndex() throws Exception {
        Settings repeats = new Settings("repeat-form-id", "forms", "cases");
        repeats.formLimit = 1;
        String raw = form("same", NS_A, START);
        fails(
                repeats,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, 1, 2, "?offset=1", raw),
                        forms(NS_A, 1, 1, 2, null, raw)),
                "record identity repeated");
        Settings cap = new Settings("form-index-cap", "cases");
        cap.formIds = 1;
        fails(
                cap,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, cap.formLimit, 2, null, raw, form("second", NS_A, START))),
                "case form index exceeds max_form_ids");
        assertRows(cap.name, List.of());
    }

    @Test
    void observesRetryAfterRecoversReadErrorsAndTreatsHttp500AsFailure() throws Exception {
        Settings throttled = new Settings("provider-429", "forms");
        throttled.attempts = 3;
        String raw = form("after-retry", NS_A, START);
        program(
                throttled.name,
                List.of(
                        discover().put("status", 429).put("Retry-After", "2"),
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, throttled.formLimit, 1, null, raw)
                                .put("status", 503)
                                .put("Retry-After", "0"),
                        forms(NS_A, 0, throttled.formLimit, 1, null, raw)));
        success(run(throttled));
        consumed(throttled.name, 4);
        List<String> timestamps = engine.lines(throttled.name + ".times");
        assertTrue(
                Long.parseLong(timestamps.get(1)) - Long.parseLong(timestamps.get(0)) >= 2000L,
                timestamps.toString());
        assertRows(
                throttled.name,
                List.of(expected("forms", "after-retry", NS_A, "Form", START, raw)));

        Settings broken = new Settings("legacy-500-not-eof", "forms");
        broken.attempts = 2;
        fails(
                broken,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, broken.formLimit, 0, null).put("status", 500),
                        forms(NS_A, 0, broken.formLimit, 0, null).put("status", 500)),
                "HTTP 500 retry budget exhausted");
    }

    @Test
    void boundsRetriesAndSubdivisionsAndRefusesDelayOutsideDeadline() throws Exception {
        Settings deadline = new Settings("retry-too-late", "forms");
        deadline.attempts = 4;
        fails(
                deadline,
                List.of(discover().put("status", 429).put("Retry-After", "600")),
                "retry delay exceeds request deadline");
        Settings requests = new Settings("request-budget", "forms");
        requests.requests = 1;
        fails(
                requests,
                List.of(discover(module(definition(NS_A, "en", "Form")))),
                "max_requests exhausted");
    }

    @Test
    void sendsOnlyTheNativeHeaderAndSanitizesPermissionFailures() throws Exception {
        for (int status : List.of(401, 403)) {
            Settings settings = new Settings("permission-" + status, "forms");
            settings.attempts = 4;
            fails(
                    settings,
                    List.of(
                            application(
                                            "{\"error\":\"private-provider-message "
                                                    + CommCarePeer.TOKEN
                                                    + "\"}")
                                    .put("status", status)),
                    "access denied (HTTP " + status + ")");
        }
        Settings dataPermission = new Settings("data-permission", "cases");
        fails(
                dataPermission,
                List.of(
                        discover(module(definition(NS_A, "en", "Label"))),
                        forms(NS_A, 0, dataPermission.formLimit, 0, null).put("status", 403)),
                "access denied (HTTP 403)");
    }

    @Test
    void rejectsUntrustedCaWrongHostnameAndCrossOriginRedirects() throws Exception {
        Settings ca = new Settings("wrong-ca", "forms");
        ca.certificate = wrongTrust;
        fails(ca, List.of(), "TLS certificate");
        selectIdentity("wrong-name");
        Settings hostname = new Settings("wrong-hostname", "forms");
        hostname.certificate = wrongNameTrust;
        fails(hostname, List.of(), "TLS certificate");
        selectIdentity("trusted");
        fails(
                new Settings("redirect", "forms"),
                List.of(discover().put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void decodesGzipAndRejectsOversizedDecodedResponses() throws Exception {
        Settings gzip = new Settings("accepted-gzip", "forms");
        String raw = form("compressed", NS_A, START);
        program(
                gzip.name,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))).put("mode", "gzip"),
                        forms(NS_A, 0, gzip.formLimit, 1, null, raw).put("mode", "gzip")));
        success(run(gzip));
        consumed(gzip.name, 2);
        assertRows(gzip.name, List.of(expected("forms", "compressed", NS_A, "Form", START, raw)));
        Settings cap = new Settings("decoded-body-cap", "forms");
        cap.bytes = 1024;
        fails(
                cap,
                List.of(
                        discover(module(definition(NS_A, "en", "X".repeat(2400))))
                                .put("mode", "gzip")),
                "max_response_bytes");
    }

    @Test
    void rejectsWrongMimeEncodingUtf8DuplicateFieldsAndTrailingJson() throws Exception {
        fails(
                new Settings("wrong-mime", "forms"),
                List.of(discover().put("mime", "text/html")),
                "Content-Type");
        fails(
                new Settings("unsupported-compression", "forms"),
                List.of(discover().put("encoding", "br")),
                "unsupported response compression");
        fails(
                new Settings("malformed-utf8", "forms"),
                List.of(
                        discover()
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "invalid UTF-8");
        fails(
                new Settings("duplicate-field", "forms"),
                List.of(application("{\"id\":\"app-803\",\"id\":\"other\",\"modules\":[]}")),
                "invalid UTF-8 JSON");
        fails(
                new Settings("trailing-json", "forms"),
                List.of(application("{\"id\":\"app-803\",\"modules\":[]} null")),
                "invalid UTF-8 JSON");
    }

    @Test
    void validatesSelectorsAndWindowBeforeOpeningATlsSocket() throws Exception {
        Settings project = new Settings("bad-project", "forms");
        project.project = "../other";
        fails(project, List.of(), "project_space");
        Settings application = new Settings("bad-application", "forms");
        application.application = "app?1";
        fails(application, List.of(), "app_id");
        Settings path = new Settings("bad-endpoint", "forms");
        path.endpoint = "https://commcare.test/a/field-study";
        fails(path, List.of(), "expected an HTTPS origin");
        Settings time = new Settings("bad-time-precision", "forms");
        time.start = "2026-11-01T12:00:00.000123456Z";
        fails(time, List.of(), "microsecond precision");
        Settings reversed = new Settings("reverse-window", "forms");
        reversed.end = reversed.start;
        fails(reversed, List.of(), "must be later than start_date");
    }

    @Test
    void closesAContinuouslyTricklingResponseAtThePageDeadline() throws Exception {
        Settings settings = new Settings("body-deadline", "forms");
        settings.timeout = 2600;
        settings.attempts = 2;
        fails(
                settings,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, settings.formLimit, 1, null, form("partial", NS_A, START))
                                .put("mode", "trickle")),
                "deadline");
        Awaitility.await()
                .atMost(8, TimeUnit.SECONDS)
                .until(() -> engine.exists(settings.name + ".disconnect"));
        assertRows(settings.name, List.of());
    }

    @Test
    void cancelsFormIoWithoutPublishingAnIncompletePage() throws Exception {
        Settings settings = new Settings("cancel-form", "forms");
        program(
                settings.name,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, settings.formLimit, 1, null, form("partial", NS_A, START))
                                .put("mode", "trickle")));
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
        consumed(settings.name, 2);
        assertRows(settings.name, List.of());
    }

    @Test
    void restoresFromTheNativeFormOffsetWithoutRereadingApplicationOrPriorPage() throws Exception {
        Settings settings = new Settings("form-offset-savepoint", "forms");
        settings.formLimit = 1;
        String first = form("first", NS_A, START), second = form("second", NS_A, SAME_INDEX);
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                discover(module(definition(NS_A, "en", "Form"))),
                                forms(NS_A, 0, 1, 2, "?offset=1", first),
                                forms(NS_A, 1, 1, 2, null, second).put("mode", "partial")));
        String restored = "restored-offset";
        program(restored, List.of(forms(NS_A, 1, 1, 2, null, second)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 1);
        assertRows(
                settings.name,
                List.of(
                        expected("forms", "first", NS_A, "Form", START, first),
                        expected("forms", "second", NS_A, "Form", SAME_INDEX, second)));
    }

    @Test
    void restoresNextNamespaceAndKeepsEarlierNamespaceIdsForCases() throws Exception {
        Settings settings = new Settings("namespace-savepoint", "forms", "cases");
        String a = form("a", NS_A, START), b = form("b", NS_B, START);
        String ca = relation("ca", START, "a"), cb = relation("cb", SAME_INDEX, "b");
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                discover(
                                        module(
                                                definition(NS_A, "en", "A"),
                                                definition(NS_B, "en", "B"))),
                                forms(NS_A, 0, settings.formLimit, 1, null, a),
                                forms(NS_B, 0, settings.formLimit, 1, null, b)
                                        .put("mode", "partial")));
        String restored = "restored-namespace";
        program(
                restored,
                List.of(
                        forms(NS_B, 0, settings.formLimit, 1, null, b),
                        cases(0, settings.caseLimit, 2, null, ca, cb)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 2);
        assertRows(
                settings.name,
                List.of(
                        expected("forms", "a", NS_A, "A", START, a),
                        expected("forms", "b", NS_B, "B", START, b),
                        expected("cases", "ca", null, null, START, ca),
                        expected("cases", "cb", null, null, SAME_INDEX, cb)));
    }

    @Test
    void restoresTheCaseIntersectionWithTheCommittedFormIndex() throws Exception {
        Settings settings = new Settings("case-index-savepoint", "forms", "cases");
        String raw = form("previous-form", NS_A, START);
        String linked = relation("linked-after-restore", SAME_INDEX, "previous-form"),
                unmatched = relation("excluded", START, "foreign");
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                discover(module(definition(NS_A, "en", "Form"))),
                                forms(NS_A, 0, settings.formLimit, 1, null, raw),
                                cases(0, settings.caseLimit, 2, null, linked, unmatched)
                                        .put("mode", "partial")));
        String restored = "restored-case-index";
        program(restored, List.of(cases(0, settings.caseLimit, 2, null, linked, unmatched)));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 1);
        assertRows(
                settings.name,
                List.of(
                        expected("forms", "previous-form", NS_A, "Form", START, raw),
                        expected("cases", "linked-after-restore", null, null, SAME_INDEX, linked)));
    }

    @Test
    void restoresThePartitionedWindowAndPreservesTheExactCutoff() throws Exception {
        Settings settings = new Settings("window-savepoint", "forms");
        settings.formLimit = 1;
        settings.windowRows = 2;
        String a = form("lower", NS_A, START), b = form("upper", NS_A, SAME_INDEX);
        ObjectNode upper = formsWindow(NS_A, 0, 1, 1, null, "2026-11-01T12:00:00.002", HIGH, b);
        String id =
                saveBlocked(
                        settings,
                        List.of(
                                discover(module(definition(NS_A, "en", "Form"))),
                                forms(NS_A, 0, 1, 3, "?offset=1", a),
                                formsWindow(NS_A, 0, 1, 1, null, LOW, "2026-11-01T12:00:00.001", a),
                                upper.deepCopy().put("mode", "partial")));
        String restored = "restored-window";
        program(restored, List.of(upper));
        success(engine.restoreJob(settings.config, id, settings.variables()));
        consumed(restored, 1);
        assertRows(
                settings.name,
                List.of(
                        expected("forms", "lower", NS_A, "Form", START, a),
                        expected("forms", "upper", NS_A, "Form", SAME_INDEX, b)));
    }

    @Test
    void restoresTerminalStateWithoutAnotherProviderRequestOrDuplicateRows() throws Exception {
        Settings settings = new Settings("terminal-savepoint", "forms", "cases");
        settings.config = "/commcare-terminal.conf";
        String a = form("terminal", NS_A, START),
                b = relation("terminal-case", SAME_INDEX, "terminal");
        List<JsonNode> wanted =
                List.of(
                        expected("forms", "terminal", NS_A, "Form", START, a),
                        expected("cases", "terminal-case", null, null, SAME_INDEX, b));
        program(
                settings.name,
                List.of(
                        discover(module(definition(NS_A, "en", "Form"))),
                        forms(NS_A, 0, settings.formLimit, 1, null, a),
                        cases(0, settings.caseLimit, 1, null, b)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(settings.config, id, settings.variables()));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertRows(settings.name, wanted));
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        consumed(settings.name, 3);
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
            assertRows(settings.name, wanted);
        } finally {
            if (!resumed.isDone()) {
                engine.cancelJob(id);
            }
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    @Test
    void validatesARealPackagedCasePrefixAndRejectsChangedFilteredInput() throws Exception {
        List<String> rows = new ArrayList<>();
        rows.add(relation("filtered-row", START, "unrelated"));
        for (int i = 1; i <= 33; i++) {
            rows.add(relation("case-" + i, START, "probe-form"));
        }
        for (String mode : List.of("resume", "reordered", "changed-filtered")) {
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-filtered")) {
                replay.set(0, replay.get(0).replace("\"nullable\":null", "\"nullable\":42"));
            } else if (mode.equals("reordered")) {
                ObjectNode reordered = (ObjectNode) JSON.readTree(replay.get(0));
                JsonNode priorDomain = reordered.remove("domain");
                reordered.set("domain", priorDomain);
                replay.set(0, reordered.toString());
            }
            String name = "reader-" + mode;
            program(
                    name,
                    List.of(
                            discover(module(definition(NS_A, "en", "Probe"))),
                            forms(NS_A, 0, 500, 1, null, form("probe-form", NS_A, START)),
                            cases(0, 1000, 34, null, rows.toArray(new String[0])),
                            cases(0, 1000, 34, null, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 4);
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

    private static String quote(String value) {
        return JSON.getNodeFactory().textNode(value).toString();
    }

    private static String array(String... records) {
        return "[" + String.join(",", records) + "]";
    }

    private static String form(String id, String namespace, String time) {
        return "{\"id\":"
                + quote(id)
                + ",\"app_id\":"
                + quote(APPLICATION)
                + ",\"domain\":"
                + quote(PROJECT)
                + ",\"indexed_on\":"
                + quote(time)
                + ",\"form\":{\"@xmlns\":"
                + quote(namespace)
                + ",\"custom_field\":[null,7]}"
                + ",\"attachments\":{\"safe.txt\":{\"url\":\"https://attachment.invalid/not-requested\"}}"
                + EXTRA
                + "}";
    }

    private static String relation(String id, String time, String... forms) {
        List<String> links = new ArrayList<>();
        for (String formId : forms) {
            links.add(quote(formId));
        }
        return "{\"case_id\":"
                + quote(id)
                + ",\"domain\":"
                + quote(PROJECT)
                + ",\"indexed_on\":"
                + quote(time)
                + ",\"xform_ids\":"
                + array(links.toArray(new String[0]))
                + ",\"properties\":{\"case_name\":\"synthetic case\"}"
                + EXTRA
                + "}";
    }

    private static String module(String... forms) {
        return "{\"forms\":" + array(forms) + "}";
    }

    private static String definition(String namespace, String language, String label) {
        return "{\"xmlns\":"
                + quote(namespace)
                + ",\"name\":{"
                + quote(language)
                + ":"
                + quote(label)
                + "}}";
    }

    private static ObjectNode application(String response) {
        return get(PREFIX + "/application/v1/app-803/", response)
                .put("query", "format=json&extras=true");
    }

    private static ObjectNode discover(String... modules) {
        return application("{\"id\":\"app-803\",\"modules\":" + array(modules) + "}");
    }

    private static ObjectNode forms(
            String namespace, int offset, int limit, long totals, String next, String... rows) {
        return formsWindow(namespace, offset, limit, totals, next, LOW, HIGH, rows);
    }

    private static ObjectNode formsWindow(
            String namespace,
            int offset,
            int limit,
            long totals,
            String next,
            String low,
            String high,
            String... rows) {
        return get(PREFIX + "/form/v1/", envelope(offset, limit, totals, next, rows))
                .put(
                        "query",
                        filters(offset, limit, low, high)
                                + "&app_id=app-803&xmlns="
                                + URLEncoder.encode(namespace, StandardCharsets.UTF_8));
    }

    private static ObjectNode cases(
            int offset, int limit, long totals, String next, String... rows) {
        return get(PREFIX + "/case/v1/", envelope(offset, limit, totals, next, rows))
                .put("query", filters(offset, limit, LOW, HIGH));
    }

    private static String filters(int offset, int limit, String low, String high) {
        return "format=json&order_by=indexed_on&limit="
                + limit
                + "&offset="
                + offset
                + "&indexed_on_start="
                + low
                + "&indexed_on_end="
                + high;
    }

    private static String envelope(
            int offset, int limit, long totals, String next, String... rows) {
        return "{\"meta\":{\"offset\":"
                + offset
                + ",\"limit\":"
                + limit
                + ",\"total_count\":"
                + totals
                + ",\"next\":"
                + (next == null ? "null" : quote(next))
                + "},\"objects\":"
                + array(rows)
                + "}";
    }

    private static ObjectNode get(String path, String response) {
        return JSON.createObjectNode().put("path", path).put("query", "").put("response", response);
    }

    private static JsonNode expected(
            String resource,
            String id,
            String namespace,
            String formName,
            String time,
            String payload)
            throws IOException {
        ObjectNode row =
                JSON.createObjectNode()
                        .put("resource", resource)
                        .put("record_id", id)
                        .put("app_id", APPLICATION)
                        .put("xmlns", namespace)
                        .put("form_name", formName)
                        .put("indexed_on", time);
        row.set("payload", JSON.readTree(payload));
        return row;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 7, line);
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
        assertFalse(output.contains(CommCarePeer.TOKEN), "API key leaked");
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
                                CommCarePeer.PASSWORD,
                                "-keypass",
                                CommCarePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CommCarePeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/commcare-peer/" + name + ".pem";
    }

    /**
     * Independently binds the project, authorization and time window of one engine submission.
     *
     * <p>Each submission uses only synthetic records and the test deployment origin.
     */
    private static final class Settings {
        final String name;
        final String[] resources;
        String certificate = trust;
        String project = PROJECT;
        String application = APPLICATION;
        String start = START;
        String end = END;
        String endpoint = "https://commcare.test";
        String config = "/commcare.conf";
        int requests = 10000;
        int formLimit = 500;
        int caseLimit = 1000;
        int windowRows = 10000;
        int formIds = 100000;
        int attempts = 1;
        int timeout = 60000;
        int bytes = 8388608;
        int interval;

        Settings(String name, String... resources) {
            this.name = name;
            this.resources = resources;
        }

        String[] variables() {
            return new String[] {
                "api.output=" + name,
                "api.resources=" + JSON.valueToTree(resources),
                "api.project=" + project,
                "api.app=" + application,
                "api.user=" + CommCarePeer.USER,
                "api.token=" + CommCarePeer.TOKEN,
                "api.certificate=" + certificate,
                "api.endpoint=" + endpoint,
                "api.requests=" + requests,
                "api.form_limit=" + formLimit,
                "api.case_limit=" + caseLimit,
                "api.window_rows=" + windowRows,
                "api.form_ids=" + formIds,
                "api.attempts=" + attempts,
                "api.timeout=" + timeout,
                "api.interval=" + interval,
                "api.bytes=" + bytes,
                "api.start=" + start,
                "api.end=" + end
            };
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/commcare-peer";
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
            container.withExtraHost(CommCarePeer.HOST, "127.0.0.1");
            container.withExtraHost("commcare-trap.invalid", "127.0.0.1");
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
                stage(container, CommCarePeer.class);
                stage(container, CommCareRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java CommCare fixture", failure);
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
                    CommCarePeer.class.getName(),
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
                    CommCareRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/commcare-" + name;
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
