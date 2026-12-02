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
package org.apache.seatunnel.e2e.connector.elasticemail;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.elasticemail.ElasticEmailRecoveryProbe;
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
import java.time.OffsetDateTime;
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
 * Verifies native API-key collection reads, response shapes and offset recovery through the Java 11
 * Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, native offset traversal and half-open
 * event windows and fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ElasticEmailIT extends TestSuiteBase {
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
        trust = identity("trusted", ElasticEmailPeer.HOST);
        wrongTrust = identity("untrusted", ElasticEmailPeer.HOST);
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

    private static final String FIRST = "2024-02-29T00:00:00Z", LAST = "2024-03-01T00:00:00Z";
    private static final String EXTRA =
            ",\"nullable\":null,\"nested\":{\"array\":[false,null,[1,2]]},\"amount\":123456789012345678.12345678900,\"label\":\"数据\"";

    @Test
    void readsAllNineNativeResourcesWithCompletePayloadsAndCorrectResponseShapes()
            throws Exception {
        Settings s = new Settings("all-nine");
        s.resources = null;
        String campaign =
                "{\"Name\":\"campaign+/=\",\"Recipients\":{\"ListNames\":[\"list\"],\"SegmentNames\":[]}"
                        + EXTRA
                        + "}";
        String contact =
                "{\"Email\":\"case+tag@example.invalid\",\"CustomFields\":{\"city\":\"New York\",\"age\":\"34\"},\"Consent\":{\"ConsentIP\":null}"
                        + EXTRA
                        + "}";
        String event = event("transaction-one", FIRST, "Sent", EXTRA);
        String file =
                "{\"FileName\":\"file+/=.txt\",\"Size\":1234,\"ContentType\":\"application/pdf\",\"ExpirationDate\":null,\"DateAdded\":\"2010-01-01T00:00:00Z\"}";
        String route =
                "{\"PublicId\":\"route-1\",\"Name\":\"route\",\"FilterType\":\"EmailAddress\",\"Filter\":\"inbound@example.invalid\",\"ActionType\":\"NotifyViaHttp\",\"ActionParameter\":\"https://elasticemail-trap.invalid/private\",\"SortOrder\":0}";
        String list =
                "{\"PublicListID\":\"e33eba7a-c20d-4d3d-8f2f-5eef42f58e6f\",\"ListName\":\"List\",\"AllowUnsubscribe\":true}";
        String segment = "{\"Name\":\"segment\",\"Rule\":\"Status = Engaged\"}";
        String statistics =
                "{\"Recipients\":9223372036854775807,\"EmailTotal\":1234,\"Delivered\":0,\"Opened\":0,\"ManualCancel\":0}";
        String template =
                "{\"Name\":\"template\",\"TemplateScope\":\"Personal\",\"Subject\":\"subject\",\"Body\":[{\"ContentType\":\"HTML\",\"Content\":\"<b>fixture</b>\",\"Charset\":\"utf-8\"}]}";
        program(
                s.name,
                List.of(
                        page("campaigns", 0, 100, campaign),
                        page("contacts", 0, 100, contact),
                        page("events", 0, 100, event),
                        page("files", 0, 100, file),
                        unpaged("inboundroute", route),
                        page("lists", 0, 100, list),
                        page("segments", 0, 100, segment),
                        report(FIRST, LAST, statistics),
                        templates("Personal", 0, 100, template)));
        success(run(s));
        consumed(s.name, 9);
        assertRows(
                s.name,
                List.of(
                        expected("campaigns", "campaign+/=", null, campaign),
                        expected("contacts", "case+tag@example.invalid", null, contact),
                        expected("events", null, FIRST, event),
                        expected("files", "file+/=.txt", null, file),
                        expected("inboundroute", "route-1", null, route),
                        expected("lists", "e33eba7a-c20d-4d3d-8f2f-5eef42f58e6f", null, list),
                        expected("segments", "segment", null, segment),
                        expected("statistics", null, null, statistics),
                        expected("templates", "template", null, template)));
    }

    @Test
    void readsGlobalTemplatesAndUsesAnIndependentStatisticsLowerBoundWithoutPagination()
            throws Exception {
        Settings global = new Settings("global-templates");
        global.resources = "templates";
        global.scopeType = "Global";
        String template =
                "{\"Name\":\"global\",\"TemplateScope\":\"Global\",\"Body\":[{\"ContentType\":\"PlainText\",\"Content\":\"test\"}]}";
        program(global.name, List.of(templates("Global", 0, 100, template)));
        success(run(global));
        consumed(global.name, 1);
        assertRows(global.name, List.of(expected("templates", "global", null, template)));
        Settings statistics = new Settings("statistics-from");
        statistics.resources = "statistics";
        statistics.statisticsFrom = "2024-01-01T00:00:00Z";
        String raw = "{\"Recipients\":0,\"EmailTotal\":0,\"InProgress\":0}";
        program(statistics.name, List.of(report(statistics.statisticsFrom, LAST, raw)));
        success(run(statistics));
        consumed(statistics.name, 1);
        assertRows(statistics.name, List.of(expected("statistics", null, null, raw)));
    }

    @Test
    void readsUnpagedRouteArraysBeyondPageSizeAndTreatsAReportAsExactlyOneRecord()
            throws Exception {
        Settings s = new Settings("unpaged-shapes");
        s.resources = "inboundroute,statistics";
        s.page = 1;
        List<String> routes = new ArrayList<>();
        List<JsonNode> expected = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            String row =
                    "{\"PublicId\":\"route-" + i + "\",\"Name\":\"route\",\"ActionType\":\"Stop\"}";
            routes.add(row);
            expected.add(expected("inboundroute", "route-" + i, null, row));
        }
        String statistics = "{\"EmailTotal\":0}";
        expected.add(expected("statistics", null, null, statistics));
        program(
                s.name,
                List.of(
                        unpaged("inboundroute", routes.toArray(new String[0])),
                        report(FIRST, LAST, statistics)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, expected);
    }

    @Test
    void keepsDirectoriesAndStatisticsWhenOnlyTheEventWindowIsEmpty() throws Exception {
        Settings s = new Settings("empty-event-window");
        s.resources = "events,contacts,statistics,templates";
        s.end = FIRST;
        String
                contact =
                        "{\"Email\":\"old@example.invalid\",\"DateAdded\":\"2010-01-01T00:00:00Z\"}",
                statistics = "{\"EmailTotal\":0}",
                template =
                        "{\"Name\":\"old\",\"TemplateScope\":\"Personal\",\"DateAdded\":\"2010-01-01T00:00:00Z\"}";
        program(
                s.name,
                List.of(
                        page("contacts", 0, 100, contact),
                        report(FIRST, FIRST, statistics),
                        templates("Personal", 0, 100, template)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("contacts", "old@example.invalid", null, contact),
                        expected("statistics", null, null, statistics),
                        expected("templates", "old", null, template)));
        Settings only = new Settings("empty-events-only");
        only.end = FIRST;
        program(only.name, List.of());
        success(run(only));
        consumed(only.name, 0);
        assertRows(only.name, List.of());
    }

    @Test
    void filtersHalfOpenExactInstantsWithoutDeduplicatingEventsFromTheSameMessage()
            throws Exception {
        Settings s = new Settings("event-window");
        String before = event("same", "2024-02-28T23:59:59.999999999Z", "Sent", ""),
                lower = event("same", "2024-02-29T01:00:00+01:00", "Sent", EXTRA),
                another = event("same", FIRST, "Open", EXTRA),
                last = event("last", "2024-02-29T23:59:59.999999999Z", "Click", EXTRA),
                upper = event("upper", LAST, "Sent", "");
        program(s.name, List.of(page("events", 0, 100, before, lower, another, last, upper)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(
                        expected("events", null, FIRST, lower),
                        expected("events", null, FIRST, another),
                        expected("events", null, "2024-02-29T23:59:59.999999999Z", last)));
    }

    @Test
    void continuesAFullRawEventPageEvenWhenEveryRowWasFilteredOut() throws Exception {
        Settings s = new Settings("filtered-full-page");
        s.page = 1;
        String outside = event("upper", LAST, "Sent", ""),
                inside = event("inside", FIRST, "Open", EXTRA);
        program(
                s.name,
                List.of(
                        page("events", 0, 1, outside),
                        page("events", 1, 1, inside),
                        page("events", 2, 1)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(s.name, List.of(expected("events", null, FIRST, inside)));
        Settings budget = new Settings("raw-page-budget");
        budget.page = 1;
        budget.pages = 1;
        fails(budget, List.of(page("events", 0, 1, outside)), "max_pages_per_resource");
    }

    @Test
    void enforcesTheThousandRowRequestBoundAndIndependentRawResponseLimit() throws Exception {
        Settings s = new Settings("page-thousand");
        s.page = 1000;
        List<String> records = new ArrayList<>();
        List<JsonNode> expected = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            String row = event("event-" + i, FIRST, "Sent", "");
            records.add(row);
            expected.add(expected("events", null, FIRST, row));
        }
        program(
                s.name,
                List.of(
                        page("events", 0, 1000, records.toArray(new String[0])),
                        page("events", 1000, 1000)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, expected);
        Settings tooLarge = new Settings("page-over");
        tooLarge.page = 1001;
        fails(tooLarge, List.of(), "page_size");
        Settings rows = new Settings("raw-row-cap");
        rows.maxRows = 1;
        fails(
                rows,
                List.of(
                        page(
                                "events",
                                0,
                                100,
                                event("a", FIRST, "Sent", ""),
                                event("b", FIRST, "Open", ""))),
                "row or page limit");
        Settings server = new Settings("server-page-over");
        server.page = 1;
        fails(
                server,
                List.of(
                        page(
                                "events",
                                0,
                                1,
                                event("a", FIRST, "Sent", ""),
                                event("b", FIRST, "Open", ""))),
                "row or page limit");
    }

    @Test
    void rejectsWrongNativeShapesInvalidRequiredIdentitiesAndEventDatesAtomically()
            throws Exception {
        for (String raw :
                List.of(
                        "{\"EventDate\":null}",
                        "{\"EventDate\":\"2024-02-30T00:00:00Z\"}",
                        "{\"EventDate\":1}",
                        "{}"))
            fails(
                    new Settings("invalid-event-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("events", 0, 100, event("valid", FIRST, "Sent", EXTRA), raw)),
                    "EventDate");
        for (String resource : List.of("campaigns", "contacts")) {
            Settings s = new Settings("required-id-" + resource);
            s.resources = resource;
            String valid =
                    resource.equals("campaigns")
                            ? "{\"Name\":\"valid\",\"Recipients\":{}}"
                            : "{\"Email\":\"valid@example.invalid\"}";
            fails(
                    s,
                    List.of(page(resource, 0, 100, valid, "{}")),
                    "invalid " + (resource.equals("campaigns") ? "Name" : "Email"));
        }
        for (String resource : List.of("events", "inboundroute", "statistics")) {
            Settings s = new Settings("shape-" + resource);
            s.resources = resource;
            ObjectNode step =
                    resource.equals("inboundroute")
                            ? unpaged(resource)
                            : resource.equals("statistics")
                                    ? report(FIRST, LAST, "[]")
                                    : page(resource, 0, 100).put("response", "{}");
            if (resource.equals("inboundroute")) step.put("response", "{}");
            fails(s, List.of(step), "response shape");
        }
        Settings error = new Settings("report-error");
        error.resources = "statistics";
        fails(
                error,
                List.of(report(FIRST, LAST, "{\"Error\":\"private-provider-message\"}")),
                "provider error");
    }

    @Test
    void retriesOnlyBoundedTransientGetsAndKeepsPermanentFailuresAndBodiesPrivate()
            throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("transient-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            page("events", 0, 100).put("status", status).put("Retry-After", "1"),
                            page("events", 0, 100)));
            success(run(s));
            consumed(s.name, 2);
            delayAtLeast(s.name, 1000);
        }
        for (int status : List.of(400, 401, 403, 404)) {
            Settings s = new Settings("permanent-" + status);
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            page("events", 0, 100)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        fails(
                new Settings("redirect"),
                List.of(page("events", 0, 100).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsRetryAdviceAndRetriesDisconnectedReadsWithoutChangingTheNativeQuery()
            throws Exception {
        Settings disconnected = new Settings("read-disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(page("events", 0, 100).put("mode", "disconnect"), page("events", 0, 100)));
        success(run(disconnected));
        consumed(disconnected.name, 2);
        Settings huge = new Settings("advice-over");
        huge.retries = 3;
        fails(
                huge,
                List.of(page("events", 0, 100).put("status", 429).put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings date = new Settings("http-date");
        date.retries = 1;
        program(
                date.name,
                List.of(
                        page("events", 0, 100)
                                .put("status", 503)
                                .put("retry_after_date_seconds", 2),
                        page("events", 0, 100)));
        success(run(date));
        consumed(date.name, 2);
    }

    @Test
    void enforcesExactWireDecodedMediaUtf8AndJsonParsingBoundsWithoutReplay() throws Exception {
        String exact = "[]" + " ".repeat(1022);
        assertEquals(1024, exact.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-cap-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(page("events", 0, 100).put("response", exact).put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = new Settings("one-over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(page("events", 0, 100).put("response", exact + " ").put("mode", mode)),
                    "max_response_bytes");
        }
        for (boolean chunked : List.of(false, true)) {
            Settings s = new Settings("wire-stored-" + chunked);
            s.bytes = 1024;
            s.retries = 3;
            fails(
                    s,
                    List.of(
                            page("events", 0, 100)
                                    .put("response", exact)
                                    .put("mode", "stored_gzip")
                                    .put("chunked", chunked)),
                    "wire response exceeds max_response_bytes");
        }
        for (String mode : List.of("bad_gzip", "truncated_gzip")) {
            Settings s = new Settings("corrupt-" + mode);
            s.retries = 3;
            fails(s, List.of(page("events", 0, 100).put("mode", mode)), "ElasticEmail");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(page("events", 0, 100).put("mime", mime)),
                    "ElasticEmail");
        fails(
                new Settings("bad-utf8"),
                List.of(
                        page("events", 0, 100)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw :
                List.of(
                        "[{\"EventDate\":\"" + FIRST + "\",\"EventDate\":\"" + LAST + "\"}]",
                        "[] []"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("events", 0, 100).put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        page(
                                "events",
                                0,
                                100,
                                event(
                                        "nested",
                                        FIRST,
                                        "Sent",
                                        ",\"extra\":" + "[".repeat(95) + "0" + "]".repeat(95)))),
                "JSON");
    }

    @Test
    void validatesTemplateVisibilityTimePrecisionAndResourceScopeBeforeAnyRequest()
            throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_rows_per_response",
                        "max_response_bytes",
                        "connect_timeout_ms",
                        "request_timeout_ms",
                        "operation_timeout_ms",
                        "max_retry_delay_ms")) {
            Settings s = new Settings("bad-option-" + key);
            s.override = key;
            s.overrideValue = 0;
            fails(s, List.of(), key);
        }
        Settings templates = new Settings("missing-template-scope");
        templates.resources = "templates";
        templates.scopeType = null;
        fails(templates, List.of(), "scope_type");
        Settings all = new Settings("default-all-needs-scope");
        all.resources = null;
        all.scopeType = null;
        fails(all, List.of(), "scope_type");
        Settings invalidScope = new Settings("bad-template-scope");
        invalidScope.scopeType = "Private";
        fails(invalidScope, List.of(), "scope_type");
        for (String resources : List.of("contacts,contacts", "unknown")) {
            Settings s = new Settings("bad-resource-" + resources.length());
            s.resources = resources;
            fails(s, List.of(), "resources");
        }
        for (String start : List.of("2024-02-30T00:00:00Z", "2024-02-29T00:00:00.001Z")) {
            Settings s = new Settings("bad-start-" + start.length());
            s.start = start;
            fails(s, List.of(), "start_date");
        }
        Settings statistics = new Settings("bad-report-window");
        statistics.resources = "statistics";
        statistics.statisticsFrom = "2024-03-02T00:00:00Z";
        fails(statistics, List.of(), "statistics_from");
    }

    @Test
    void verifiesTlsIdentityAndInterruptsTheActiveResponseBeforeFixtureCleanup() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        Settings s = new Settings("cancel-active");
        program(s.name, List.of(page("events", 0, 100).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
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
        consumed(s.name, 1);
        assertRows(s.name, List.of());
    }

    @Test
    void enforcesTheTotalDeadlineAndClosesATricklingBodyBeforeFixtureRelease() throws Exception {
        Settings headers = new Settings("header-deadline");
        headers.timeout = 1000;
        headers.operation = 1000;
        fails(headers, List.of(page("events", 0, 100).put("delay_ms", 2500)), "deadline");
        Settings body = new Settings("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(body, List.of(page("events", 0, 100).put("mode", "trickle")), "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnected"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresTheCommittedNativeOffsetWithoutReplayingItsPreviousPage() throws Exception {
        Settings s = new Settings("offset-savepoint");
        s.page = 1;
        String a = event("a", FIRST, "Sent", EXTRA), b = event("b", FIRST, "Open", EXTRA);
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("events", 0, 1, a),
                                page("events", 1, 1, b).put("mode", "partial")));
        assertRows(s.name, List.of(expected("events", null, FIRST, a)));
        program("offset-restored", List.of(page("events", 1, 1, b), page("events", 2, 1)));
        success(engine.executeSettings(s, id, true));
        consumed("offset-restored", 2);
        assertRows(
                s.name,
                List.of(expected("events", null, FIRST, a), expected("events", null, FIRST, b)));
    }

    @Test
    void restoresThePendingResourceWithoutReplayingTheCompletedDirectory() throws Exception {
        Settings s = new Settings("resource-savepoint");
        s.resources = "contacts,files";
        String contact = "{\"Email\":\"done@example.invalid\"}",
                file = "{\"FileName\":\"pending.txt\",\"Size\":0}";
        String id =
                saveBlocked(
                        s,
                        List.of(
                                page("contacts", 0, 100, contact),
                                page("files", 0, 100, file).put("mode", "partial")));
        assertRows(s.name, List.of(expected("contacts", "done@example.invalid", null, contact)));
        program("resource-restored", List.of(page("files", 0, 100, file)));
        success(engine.executeSettings(s, id, true));
        consumed("resource-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("contacts", "done@example.invalid", null, contact),
                        expected("files", "pending.txt", null, file)));
    }

    @Test
    void verifiesSerializedPartialEventReplayFilteredRowsFrozenUpperAndZeroWork() throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "reordered-object",
                        "filtered-change",
                        "frozen")) {
            List<String> first = new ArrayList<>();
            for (int i = 1; i <= 33; i++)
                first.add(
                        event(
                                "event-" + i,
                                FIRST,
                                "Sent",
                                ",\"marker\":\"synthetic-response-record\""));
            first.add(event("outside", LAST, "Sent", ",\"marker\":\"outside\""));
            List<String> replay = new ArrayList<>(first);
            if (mode.equals("changed-prefix"))
                replay.set(0, replay.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                replay.set(32, replay.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("filtered-change"))
                replay.set(33, replay.get(33).replace("outside", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 1; i <= 33; i++)
                    replay.set(
                            i - 1,
                            "{\"marker\":\"synthetic-response-record\",\"To\":\"fixture@example.invalid\",\"EventDate\":\""
                                    + FIRST
                                    + "\",\"EventType\":\"Sent\",\"MsgID\":\"same-message\",\"TransactionID\":\"event-"
                                    + i
                                    + "\"}");
            List<ObjectNode> steps =
                    new ArrayList<>(
                            List.of(
                                    page("events", 0, 34, first.toArray(new String[0])),
                                    page("events", 0, 34, replay.toArray(new String[0]))));
            boolean rejected = mode.startsWith("changed-") || mode.equals("filtered-change");
            if (!rejected) steps.add(page("events", 34, 34));
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, rejected ? 2 : 3);
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String event(String transaction, String at, String type, String extra) {
        return "{\"TransactionID\":"
                + JSON.getNodeFactory().textNode(transaction)
                + ",\"MsgID\":\"same-message\",\"EventType\":"
                + JSON.getNodeFactory().textNode(type)
                + ",\"EventDate\":"
                + JSON.getNodeFactory().textNode(at)
                + ",\"To\":\"fixture@example.invalid\""
                + extra
                + "}";
    }

    private static JsonNode expected(String resource, String id, String time, String raw)
            throws IOException {
        ObjectNode out = JSON.createObjectNode().put("resource", resource);
        if (id == null) out.putNull("id");
        else out.put("id", id);
        if (time == null) out.putNull("record_time");
        else out.put("record_time", OffsetDateTime.parse(time).toInstant().toString());
        out.set("record", JSON.readTree(raw));
        return out;
    }

    private static ObjectNode array(String resource, String... rows) {
        ArrayNode root = JSON.createArrayNode();
        for (String raw : rows) {
            try {
                root.add(JSON.readTree(raw));
            } catch (IOException invalid) {
                throw new IllegalArgumentException("invalid independent fixture", invalid);
            }
        }
        return JSON.createObjectNode()
                .put("path", "/v4/" + resource)
                .put("response", root.toString());
    }

    private static ObjectNode page(String resource, int offset, int limit, String... rows) {
        ObjectNode step = array(resource, rows);
        ObjectNode query =
                step.putObject("query")
                        .put("limit", Integer.toString(limit))
                        .put("offset", Integer.toString(offset));
        if (resource.equals("events")) query.put("from", FIRST).put("to", LAST);
        return step;
    }

    private static ObjectNode unpaged(String resource, String... rows) {
        return array(resource, rows);
    }

    private static ObjectNode templates(String scope, int offset, int limit, String... rows) {
        ObjectNode step = page("templates", offset, limit, rows);
        ((ObjectNode) step.path("query")).put("scopeType", scope);
        return step;
    }

    private static ObjectNode report(String from, String to, String raw) {
        ObjectNode step =
                JSON.createObjectNode().put("path", "/v4/statistics").put("response", raw);
        step.putObject("query").put("from", from).put("to", to);
        return step;
    }

    @Test
    void restoresATerminalSavepointWithoutAnyRequestOrDuplicateRows() throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/elasticemail-terminal.conf";
        String row = event("terminal", FIRST, "Sent", EXTRA);
        program(s.name, List.of(page("events", 0, 100, row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
        try {
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    assertRows(
                                            s.name, List.of(expected("events", null, FIRST, row))));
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
                tasks.submit(() -> engine.executeSettings(s, id, true));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> "RUNNING".equals(engine.getJobStatus(id)));
            long baseline = engine.completedAcrossPipelines(id);
            Awaitility.await()
                    .atMost(35, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) > baseline);
            consumed("terminal-restored", 0);
            assertRows(s.name, List.of(expected("events", null, FIRST, row)));
        } finally {
            if (!resumed.isDone()) engine.cancelJob(id);
            resumed.get(30, TimeUnit.SECONDS);
        }
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeSettings(s, id, false));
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
            assertTrue(parsed.isObject() && parsed.size() == 4, line);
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
        return engine.executeSettings(settings, jobId(), false);
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(ElasticEmailPeer.SECRET), "native API key leaked");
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
                                ElasticEmailPeer.PASSWORD,
                                "-keypass",
                                ElasticEmailPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, ElasticEmailPeer.PASSWORD.toCharArray());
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
     * Supplies native resource, event/report bounds and explicit template visibility.
     *
     * <p>Synthetic API keys are encoded in the runtime HOCON job, not passed in the command.
     */
    private static final class Settings {
        final String name;
        String trust = ElasticEmailIT.trust,
                config = "/elasticemail.conf",
                resources = "events",
                start = FIRST,
                end = LAST,
                scopeType = "Personal",
                statisticsFrom,
                override;
        Object overrideValue;
        int page = 100,
                pages = 10000,
                maxRows = 20000,
                bytes = 16777216,
                connect = 10000,
                timeout = 30000,
                operation = 120000,
                retries = 0,
                retryDelay = 60000;

        Settings(String name) {
            this.name = name;
        }

        ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("parallelism", 1)
                            .put("plugin_output", "elasticemail_rows")
                            .put("api_key", ElasticEmailPeer.SECRET)
                            .put("tls_trust_certificate", trust)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("max_rows_per_response", maxRows)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (start != null) source.put("start_date", start);
            if (end != null) source.put("end_date", end);
            if (scopeType != null) source.put("scope_type", scopeType);
            if (statisticsFrom != null) source.put("statistics_from", statisticsFrom);
            if (resources != null) {
                ArrayNode selected = source.putArray("resources");
                for (String resource : resources.split(",")) selected.add(resource);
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
        private static final String PEER = "/tmp/elasticemail-peer";
        private final Path fixtures;
        private final HttpClient checkpoints =
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

        private Engine(Path fixtures) {
            this.fixtures = fixtures;
        }

        private Container.ExecResult executeSettings(
                Settings settings, String jobId, boolean restore)
                throws IOException, InterruptedException {
            // Materialize the typed job before plugin discovery, then keep the standard
            // E2E entry point (including its thread cleanup checks).
            Path template = ContainerUtil.getResourcesFile(settings.config).toPath();
            String document = Files.readString(template);
            String sourceMarker = "ElasticEmail { parallelism = 1 }";
            if (!document.contains(sourceMarker)) {
                throw new IOException("Missing ElasticEmail source in the fixture template");
            }
            document = document.replace(sourceMarker, "ElasticEmail " + settings.source());
            Path config = Files.createTempFile(template.getParent(), "elasticemail-job-", ".conf");
            try {
                Files.writeString(config, document);
                String file = "/" + config.getFileName();
                String output = "api.output=" + settings.name;
                return restore ? restoreJob(file, jobId, output) : executeJob(file, jobId, output);
            } finally {
                Files.deleteIfExists(config);
            }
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
            container.withExtraHost(ElasticEmailPeer.HOST, "127.0.0.1");
            container.withExtraHost("elasticemail-trap.invalid", "127.0.0.1");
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
                stage(container, ElasticEmailPeer.class);
                stage(container, ElasticEmailRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java ElasticEmail fixture", failure);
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
                    ElasticEmailPeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/elasticemail.conf",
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
                            + "/libs/*:/tmp/seatunnel/lib/*:/tmp/seatunnel/connectors/*:/tmp/seatunnel/starter/seatunnel-starter.jar",
                    ElasticEmailRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/elasticemail-" + name;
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
