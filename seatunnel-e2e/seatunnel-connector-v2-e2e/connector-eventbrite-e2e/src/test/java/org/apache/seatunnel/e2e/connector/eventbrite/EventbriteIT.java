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
package org.apache.seatunnel.e2e.connector.eventbrite;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.eventbrite.EventbriteRecoveryProbe;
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
 * Verifies native Bearer collection reads, ownership discovery and cursor recovery through the Java
 * 11 Zeta engine.
 *
 * <p>Independent TLS fixtures verify raw authentication, native offset traversal, segment-parent
 * transitions and fingerprinted page recovery without contacting a customer account.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class EventbriteIT extends TestSuiteBase {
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
        trust = identity("trusted", EventbritePeer.HOST);
        wrongTrust = identity("untrusted", EventbritePeer.HOST);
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

    private static final String FIRST = "2024-02-29T00:00:00Z",
            LAST = "2024-03-01T00:00:00Z",
            CURSOR = "next+/=^#";

    @Test
    void readsFourteenNativeFamiliesWithExactOwnershipAndNullableSettingsIdentity()
            throws Exception {
        Settings s = new Settings("fourteen");
        s.resources = null;
        String org = record("o", ",\"created\":\"2024-02-29T00:00:00\"" + EXTRA),
                event =
                        record(
                                "e",
                                ",\"organization_id\":\"o\",\"changed\":\"2024-02-29T01:00:00Z\""),
                attendee =
                        record(
                                "a",
                                ",\"event_id\":\"e\",\"changed\":\"2024-02-29T02:00:00Z\"" + EXTRA),
                category = record("c", ""),
                format = record("f", ""),
                order =
                        record(
                                "order",
                                ",\"organization_id\":\"o\",\"event_id\":\"e\",\"changed\":\"2024-02-29T03:00:00Z\""),
                member = "{\"user_id\":\"u\",\"role_id\":\"r\"}",
                role = record("r", ""),
                question = record("email", ",\"required\":true"),
                custom = record("q", ",\"question\":\"Name?\""),
                settings = "{\"first_name\":true,\"home_address\":false}",
                ticket = record("t", ",\"quantity_total\":5"),
                available = "{\"name\":\"General\",\"price\":null}",
                venue = record("v", "");
        program(
                s.name,
                List.of(
                        page("organizations", null, null, null, null, org),
                        page("events", "o", null, null, null, event),
                        page("attendees", "o", "e", null, null, attendee),
                        page("categories", null, null, null, null, category),
                        page("formats", null, null, null, null, format),
                        page("orders", "o", null, null, null, order),
                        page("organizations_members", "o", null, null, null, member),
                        page("organizations_roles", "o", null, null, null, role),
                        page("default_questions", "o", "e", null, null, question),
                        page("custom_questions", "o", "e", null, null, custom),
                        singleton("e", settings),
                        page("ticket_classes", "o", "e", null, null, ticket),
                        page("available_ticket_classes", "o", "e", null, null, available),
                        page("venues", "o", null, null, null, venue)));
        success(run(s));
        consumed(s.name, 14);
        assertRows(
                s.name,
                List.of(
                        expected("organizations", "o", null, "o", FIRST, org),
                        expected("events", "o", "e", "e", "2024-02-29T01:00:00Z", event),
                        expected("attendees", "o", "e", "a", "2024-02-29T02:00:00Z", attendee),
                        expected("categories", null, null, "c", null, category),
                        expected("formats", null, null, "f", null, format),
                        expected("orders", "o", "e", "order", "2024-02-29T03:00:00Z", order),
                        expected("organizations_members", "o", null, "u", null, member),
                        expected("organizations_roles", "o", null, "r", null, role),
                        expected("default_questions", "o", "e", "email", null, question),
                        expected("custom_questions", "o", "e", "q", null, custom),
                        expected("ticket_buyer_settings", "o", "e", null, null, settings),
                        expected("ticket_classes", "o", "e", "t", null, ticket),
                        expected("available_ticket_classes", "o", "e", null, null, available),
                        expected("venues", "o", null, "v", null, venue)));
    }

    @Test
    void discoversOldParentsWithoutFilteringNewChildChangesAndDoesNotDuplicateExpansion()
            throws Exception {
        Settings s = new Settings("old-parents");
        s.resources = "attendees";
        String org = record("o", ",\"created\":\"2001-01-01T00:00:00\""),
                event = record("e", ",\"changed\":\"2001-01-01T00:00:00Z\""),
                a = record("a", ",\"changed\":\"2024-02-29T00:00:00.000000001Z\""),
                past = record("past", ",\"changed\":\"2024-02-28T23:59:59.999999999Z\""),
                end = record("end", ",\"changed\":\"2024-03-01T00:00:00Z\"");
        program(
                s.name,
                List.of(
                        page("organizations", null, null, null, null, org, org),
                        page("events", "o", null, null, null, event, event),
                        page("attendees", "o", "e", null, null, past, a, end)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(expected("attendees", "o", "e", "a", "2024-02-29T00:00:00.000000001Z", a)));
        Settings empty = new Settings("no-organizations");
        empty.resources = "attendees";
        program(empty.name, List.of(page("organizations", null, null, null, null)));
        success(run(empty));
        consumed(empty.name, 1);
        assertRows(empty.name, List.of());
        Settings dates = new Settings("empty-window");
        dates.resources = "organizations,events,attendees,orders";
        dates.end = FIRST;
        program(dates.name, List.of());
        success(run(dates));
        consumed(dates.name, 0);
        assertRows(dates.name, List.of());
        Settings global = new Settings("global-empty-window");
        global.resources = "events,categories";
        global.end = FIRST;
        String category = record("c", "");
        program(global.name, List.of(page("categories", null, null, null, null, category)));
        success(run(global));
        consumed(global.name, 1);
        assertRows(global.name, List.of(expected("categories", null, null, "c", null, category)));
        Settings undated = new Settings("undated-empty-window");
        undated.resources = "ticket_buyer_settings";
        undated.end = FIRST;
        program(
                undated.name,
                List.of(
                        page("organizations", null, null, null, null, record("o", "")),
                        page("events", "o", null, null, null, record("e", "")),
                        singleton("e", "{}")));
        success(run(undated));
        consumed(undated.name, 3);
        assertRows(
                undated.name,
                List.of(expected("ticket_buyer_settings", "o", "e", null, null, "{}")));
    }

    @Test
    void treatsOpaqueContinuationAndHasMoreFlagAsAuthoritativeRatherThanPageLength()
            throws Exception {
        Settings s = new Settings("native-cursors");
        String a = record("a", EXTRA), b = record("b", "");
        ObjectNode last = page("categories", null, null, CURSOR, null, b);
        ObjectNode envelope = (ObjectNode) JSON.readTree(last.path("response").asText());
        ((ObjectNode) envelope.path("pagination"))
                .put("continuation", "terminal-token-must-not-be-followed");
        last.put("response", envelope.toString());
        program(
                s.name,
                List.of(
                        page(
                                "categories",
                                null,
                                null,
                                null,
                                "https://eventbrite-trap.invalid/?x=1&y=2",
                                a),
                        page(
                                "categories",
                                null,
                                null,
                                "https://eventbrite-trap.invalid/?x=1&y=2",
                                CURSOR),
                        last));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(
                        expected("categories", null, null, "a", null, a),
                        expected("categories", null, null, "b", null, b)));
        Settings exact = new Settings("exact-page-budget");
        exact.pages = 1;
        program(exact.name, List.of(page("categories", null, null, null, null, a)));
        success(run(exact));
        consumed(exact.name, 1);
        assertRows(exact.name, List.of(expected("categories", null, null, "a", null, a)));
        Settings budget = new Settings("over-page-budget");
        budget.pages = 1;
        fails(
                budget,
                List.of(page("categories", null, null, null, CURSOR, a)),
                "max_pages_per_resource");
        Settings cycle = new Settings("cursor-cycle");
        fails(
                cycle,
                List.of(
                        page("categories", null, null, null, "A"),
                        page("categories", null, null, "A", "B"),
                        page("categories", null, null, "B", "A", a)),
                "continuation cycle");
    }

    @Test
    void rejectsMalformedPaginationOwnershipIdentitiesAndDatesBeforePublishingAPrefix()
            throws Exception {
        int index = 0;
        for (String metadata :
                List.of(
                        "{}",
                        "{\"has_more_items\":1}",
                        "{\"has_more_items\":true}",
                        "{\"has_more_items\":true,\"continuation\":\"\"}",
                        "{\"has_more_items\":true,\"continuation\":42}",
                        "{\"has_more_items\":false,\"page_number\":0}",
                        "{\"has_more_items\":false,\"page_size\":1}",
                        "{\"has_more_items\":false,\"object_count\":1}",
                        "{\"has_more_items\":false,\"page_count\":\"1\"}")) {
            ObjectNode step =
                    page("categories", null, null, null, null, record("a", ""), record("b", ""));
            ObjectNode raw = (ObjectNode) JSON.readTree(step.path("response").asText());
            raw.set("pagination", JSON.readTree(metadata));
            fails(
                    new Settings("bad-pagination-" + index++),
                    List.of(step.put("response", raw.toString())),
                    "pagination");
        }
        for (String raw : List.of("{}", "{\"id\":null}", "{\"id\":123}", "{\"id\":\" \"}", "[]"))
            fails(
                    new Settings("bad-id-" + index++),
                    List.of(page("categories", null, null, null, null, record("valid", ""), raw)),
                    "Eventbrite");
        for (String raw :
                List.of(
                        "[]",
                        "{}",
                        "{\"categories\":null}",
                        "{\"error\":\"private-provider-message\"}"))
            fails(
                    new Settings("bad-envelope-" + index++),
                    List.of(page("categories", null, null, null, null).put("response", raw)),
                    "Eventbrite");
        Settings parent = new Settings("unsafe-parent");
        parent.resources = "events";
        fails(
                parent,
                List.of(
                        page(
                                "organizations",
                                null,
                                null,
                                null,
                                null,
                                record("o", ""),
                                record("../escape", ""))),
                "parent id");
        Settings ownership = new Settings("wrong-owner");
        ownership.resources = "events";
        fails(
                ownership,
                List.of(
                        page("organizations", null, null, null, null, record("o", "")),
                        page(
                                "events",
                                "o",
                                null,
                                null,
                                null,
                                record(
                                        "e",
                                        ",\"organization_id\":\"other\",\"changed\":\"2024-02-29T00:00:00Z\""))),
                "ownership");
        Settings time = new Settings("bad-date");
        time.resources = "organizations";
        fails(
                time,
                List.of(
                        page(
                                "organizations",
                                null,
                                null,
                                null,
                                null,
                                record("valid", ",\"created\":\"2024-02-29T00:00:00\""),
                                record("bad", ",\"created\":\"2024-02-30T00:00:00Z\""))),
                "created");
        Settings child = new Settings("wrong-child-owner");
        child.resources = "ticket_classes";
        fails(
                child,
                List.of(
                        page("organizations", null, null, null, null, record("o", "")),
                        page("events", "o", null, null, null, record("e", "")),
                        page(
                                "ticket_classes",
                                "o",
                                "e",
                                null,
                                null,
                                record("t", ",\"event_id\":\"other\""))),
                "ownership");
    }

    @Test
    void enforcesRawRowsAndCombinedDiscoveryBudgetsBeforeCommittingTheirPage() throws Exception {
        Settings rows = new Settings("rows-over");
        rows.maxRows = 1;
        fails(
                rows,
                List.of(
                        page(
                                "categories",
                                null,
                                null,
                                null,
                                null,
                                record("a", ""),
                                record("b", ""))),
                "max_rows_per_response");
        Settings exact = new Settings("subjects-exact");
        exact.resources = "ticket_buyer_settings";
        exact.subjects = 2;
        program(
                exact.name,
                List.of(
                        page("organizations", null, null, null, null, record("o", "")),
                        page("events", "o", null, null, null, record("e", "")),
                        singleton("e", "{}")));
        success(run(exact));
        consumed(exact.name, 3);
        assertRows(
                exact.name, List.of(expected("ticket_buyer_settings", "o", "e", null, null, "{}")));
        Settings optional = new Settings("nullable-available-identity");
        optional.resources = "available_ticket_classes";
        String missing = "{\"name\":\"missing\"}", nil = "{\"id\":null}", blank = "{\"id\":\" \"}";
        program(
                optional.name,
                List.of(
                        page("organizations", null, null, null, null, record("o", "")),
                        page("events", "o", null, null, null, record("e", "")),
                        page(
                                "available_ticket_classes",
                                "o",
                                "e",
                                null,
                                null,
                                missing,
                                nil,
                                blank)));
        success(run(optional));
        consumed(optional.name, 3);
        assertRows(
                optional.name,
                List.of(
                        expected("available_ticket_classes", "o", "e", null, null, missing),
                        expected("available_ticket_classes", "o", "e", null, null, nil),
                        expected("available_ticket_classes", "o", "e", null, null, blank)));
        Settings invalid = new Settings("nontext-available-identity");
        invalid.resources = "available_ticket_classes";
        fails(
                invalid,
                List.of(
                        page("organizations", null, null, null, null, record("o", "")),
                        page("events", "o", null, null, null, record("e", "")),
                        page("available_ticket_classes", "o", "e", null, null, "{\"id\":123}")),
                "invalid id");
        Settings over = new Settings("subjects-over");
        over.resources = "ticket_buyer_settings";
        over.subjects = 1;
        fails(
                over,
                List.of(
                        page("organizations", null, null, null, null, record("o", "")),
                        page("events", "o", null, null, null, record("e", ""))),
                "max_subjects");
    }

    @Test
    void validatesRequiredTokenWindowResourcesAndFiniteOptionsBeforeRemoteTraffic()
            throws Exception {
        for (String key :
                List.of(
                        "page_size",
                        "max_pages_per_resource",
                        "max_rows_per_response",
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
        Settings token = new Settings("empty-token");
        token.override = "private_token";
        token.overrideValue = "";
        fails(token, List.of(), "private_token");
        Settings page = new Settings("page-201");
        page.page = 201;
        fails(page, List.of(), "page_size");
        int i = 0;
        for (String start :
                List.of(
                        "2024-02-30T00:00:00Z",
                        "2024-02-29T00:00:00+00:00",
                        "2024-02-29T00:00:00.1Z")) {
            Settings s = new Settings("bad-start-" + i++);
            s.start = start;
            fails(s, List.of(), "start_date");
        }
        Settings reverse = new Settings("reverse-window");
        reverse.end = "2024-02-28T00:00:00Z";
        fails(reverse, List.of(), "end_date");
        for (String resource : List.of("unknown", "categories,categories")) {
            Settings s = new Settings("resources-" + resource.length());
            s.resources = resource;
            fails(s, List.of(), "resources");
        }
    }

    @Test
    void retriesOnlyEligibleGetsAndBoundsAdviceWithoutExposingCredentialsOrBodies()
            throws Exception {
        for (int status : List.of(408, 429, 500, 502, 503, 504)) {
            Settings s = new Settings("retry-" + status);
            s.retries = 1;
            program(
                    s.name,
                    List.of(
                            page("categories", null, null, null, null)
                                    .put("status", status)
                                    .put("Retry-After", "1"),
                            page("categories", null, null, null, null)));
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
                            page("categories", null, null, null, null)
                                    .put("status", status)
                                    .put("response", "private-provider-message")),
                    "HTTP " + status);
        }
        Settings huge = new Settings("huge-advice");
        huge.retries = 3;
        fails(
                huge,
                List.of(
                        page("categories", null, null, null, null)
                                .put("status", 429)
                                .put("Retry-After", "99999")),
                "retry delay exceeds");
        Settings disconnected = new Settings("disconnect");
        disconnected.retries = 1;
        program(
                disconnected.name,
                List.of(
                        page("categories", null, null, null, null).put("mode", "disconnect"),
                        page("categories", null, null, null, null)));
        success(run(disconnected));
        consumed(disconnected.name, 2);
        fails(
                new Settings("redirect"),
                List.of(
                        page("categories", null, null, null, null)
                                .put("status", 302)
                                .put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsWireDecodedJsonUtf8MediaAndInvalidSuccessfulResponsesWithoutReplay()
            throws Exception {
        String empty = page("categories", null, null, null, null).path("response").asText(),
                exact = empty + " ".repeat(1024 - empty.getBytes(StandardCharsets.UTF_8).length);
        for (String mode : List.of("json", "gzip")) {
            Settings s = new Settings("exact-" + mode);
            s.bytes = 1024;
            program(
                    s.name,
                    List.of(
                            page("categories", null, null, null, null)
                                    .put("response", exact)
                                    .put("mode", mode)));
            success(run(s));
            consumed(s.name, 1);
            Settings over = new Settings("over-" + mode);
            over.bytes = 1024;
            over.retries = 3;
            fails(
                    over,
                    List.of(
                            page("categories", null, null, null, null)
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
                            page("categories", null, null, null, null)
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
                    List.of(page("categories", null, null, null, null).put("mode", mode)),
                    "Eventbrite");
        }
        for (String mime : List.of("text/html", "application/json; charset=iso-8859-1"))
            fails(
                    new Settings("mime-" + mime.length()),
                    List.of(page("categories", null, null, null, null).put("mime", mime)),
                    "Eventbrite");
        fails(
                new Settings("utf8"),
                List.of(
                        page("categories", null, null, null, null)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(new byte[] {(byte) 0xc3, 0x28}))),
                "UTF-8");
        for (String raw : List.of("{\"categories\":[],\"categories\":[]}", empty + " {}"))
            fails(
                    new Settings("json-" + Integer.toUnsignedString(raw.hashCode())),
                    List.of(page("categories", null, null, null, null).put("response", raw)),
                    "JSON");
        fails(
                new Settings("depth"),
                List.of(
                        page(
                                "categories",
                                null,
                                null,
                                null,
                                null,
                                record(
                                        "nested",
                                        ",\"nested\":" + "[".repeat(95) + "0" + "]".repeat(95)))),
                "JSON");
    }

    @Test
    void verifiesTlsAndClosesActiveSocketsBeforeCancellationAndDeadlineCleanup() throws Exception {
        Settings untrusted = new Settings("untrusted");
        untrusted.trust = wrongTrust;
        fails(untrusted, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("wrong-name");
        Settings wrong = new Settings("wrong-name");
        wrong.trust = wrongNameTrust;
        fails(wrong, List.of(), "HTTPS certificate verification or negotiation failed");
        selectIdentity("trusted");
        Settings s = new Settings("cancel");
        program(s.name, List.of(page("categories", null, null, null, null).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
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
        Settings headers = new Settings("header-deadline");
        headers.timeout = 1000;
        headers.operation = 1000;
        fails(
                headers,
                List.of(page("categories", null, null, null, null).put("delay_ms", 2500)),
                "deadline");
        Settings body = new Settings("body-deadline");
        body.timeout = 1000;
        body.operation = 1000;
        try {
            fails(
                    body,
                    List.of(page("categories", null, null, null, null).put("mode", "trickle")),
                    "deadline");
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(body.name + ".disconnected"));
        } finally {
            engine.touch(body.name + ".release");
        }
    }

    @Test
    void restoresOrganizationAndEventDiscoveryWithoutReadingCommittedParentsAgain()
            throws Exception {
        Settings org = new Settings("org-savepoint");
        org.resources = "events";
        String event = record("e", ",\"changed\":\"2024-02-29T00:00:00Z\"");
        String orgId =
                saveBlocked(
                        org,
                        List.of(
                                page("organizations", null, null, null, null, record("o", "")),
                                page("events", "o", null, null, null, event)
                                        .put("mode", "partial")));
        program("org-restored", List.of(page("events", "o", null, null, null, event)));
        success(org.runJob(engine, orgId, true));
        consumed("org-restored", 1);
        assertRows(org.name, List.of(expected("events", "o", "e", "e", FIRST, event)));
        Settings child = new Settings("event-savepoint");
        child.resources = "ticket_classes";
        String ticket = record("t", EXTRA);
        String childId =
                saveBlocked(
                        child,
                        List.of(
                                page("organizations", null, null, null, null, record("o", "")),
                                page("events", "o", null, null, null, record("e", "")),
                                page("ticket_classes", "o", "e", null, null, ticket)
                                        .put("mode", "partial")));
        program("event-restored", List.of(page("ticket_classes", "o", "e", null, null, ticket)));
        success(child.runJob(engine, childId, true));
        consumed("event-restored", 1);
        assertRows(child.name, List.of(expected("ticket_classes", "o", "e", "t", null, ticket)));
    }

    @Test
    void restoresParentAndNativeCursorWithoutReplayingCommittedRows() throws Exception {
        Settings parent = new Settings("parent-savepoint");
        parent.resources = "ticket_classes";
        String a = record("a", ""), b = record("b", "");
        String parentId =
                saveBlocked(
                        parent,
                        List.of(
                                page("organizations", null, null, null, null, record("o", "")),
                                page(
                                        "events",
                                        "o",
                                        null,
                                        null,
                                        null,
                                        record("e1", ""),
                                        record("e2", "")),
                                page("ticket_classes", "o", "e1", null, null, a),
                                page("ticket_classes", "o", "e2", null, null, b)
                                        .put("mode", "partial")));
        program("parent-restored", List.of(page("ticket_classes", "o", "e2", null, null, b)));
        success(parent.runJob(engine, parentId, true));
        consumed("parent-restored", 1);
        assertRows(
                parent.name,
                List.of(
                        expected("ticket_classes", "o", "e1", "a", null, a),
                        expected("ticket_classes", "o", "e2", "b", null, b)));
        Settings cursor = new Settings("cursor-savepoint");
        String cursorId =
                saveBlocked(
                        cursor,
                        List.of(
                                page("categories", null, null, null, CURSOR, a),
                                page("categories", null, null, CURSOR, null, b)
                                        .put("mode", "partial")));
        program("cursor-restored", List.of(page("categories", null, null, CURSOR, null, b)));
        success(cursor.runJob(engine, cursorId, true));
        consumed("cursor-restored", 1);
        assertRows(
                cursor.name,
                List.of(
                        expected("categories", null, null, "a", null, a),
                        expected("categories", null, null, "b", null, b)));
    }

    @Test
    void restoresTerminalStateWithoutIssuingAnotherProviderRequest() throws Exception {
        Settings s = new Settings("terminal-savepoint");
        s.config = "/eventbrite-terminal.conf";
        String raw = record("a", EXTRA);
        program(s.name, List.of(page("categories", null, null, null, null, raw)));
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
        try {
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    engine.lines(s.name + ".requests").size() == 1
                                            && engine.completedAcrossPipelines(id) >= 4);
            success(engine.savepointJob(id));
            running.get(30, TimeUnit.SECONDS);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
        program("terminal-restored", List.of());
        Future<Container.ExecResult> restored = tasks.submit(() -> s.runJob(engine, id, true));
        try {
            Awaitility.await()
                    .atMost(45, TimeUnit.SECONDS)
                    .until(() -> engine.completedAcrossPipelines(id) >= 4);
            success(engine.cancelJob(id));
            restored.get(30, TimeUnit.SECONDS);
        } finally {
            if (!restored.isDone()) {
                engine.cancelJob(id);
                restored.cancel(true);
            }
        }
        consumed("terminal-restored", 0);
        assertRows(s.name, List.of(expected("categories", null, null, "a", null, raw)));
    }

    @Test
    void checksPartialPublicationFrozenWindowsCompletePageDigestsAndZeroWorkState()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "organization-partial",
                        "attendee-partial",
                        "changed-prefix",
                        "changed-suffix",
                        "changed-excluded",
                        "changed-pagination",
                        "reordered-object",
                        "frozen-window")) {
            boolean organization = mode.equals("organization-partial"),
                    attendee = mode.equals("attendee-partial");
            String resource = organization ? "organizations" : attendee ? "attendees" : "events",
                    org = organization ? null : "o",
                    event = attendee ? "e" : null,
                    date = organization ? "created" : "changed";
            List<String> rows = new ArrayList<>();
            for (int i = 1; i <= 33; i++)
                rows.add(
                        record(
                                "r" + i,
                                ",\""
                                        + date
                                        + "\":\"2024-02-29T00:00:00Z\",\"marker\":\"synthetic-response-record\""));
            rows.add(
                    record(
                            "future",
                            ",\"" + date + "\":\"2025-01-01T00:00:00Z\",\"marker\":\"excluded\""));
            List<String> replay = new ArrayList<>(rows);
            if (mode.equals("changed-prefix"))
                replay.set(0, replay.get(0).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-suffix"))
                replay.set(32, replay.get(32).replace("synthetic-response-record", "changed"));
            if (mode.equals("changed-excluded"))
                replay.set(33, replay.get(33).replace("excluded", "changed"));
            if (mode.equals("reordered-object"))
                for (int i = 1; i <= 33; i++)
                    replay.set(
                            i - 1,
                            "{\"marker\":\"synthetic-response-record\",\"changed\":\"2024-02-29T00:00:00Z\",\"id\":\"r"
                                    + i
                                    + "\"}");
            ObjectNode
                    first = page(resource, org, event, null, CURSOR, rows.toArray(new String[0])),
                    second =
                            page(resource, org, event, null, CURSOR, replay.toArray(new String[0]));
            if (mode.equals("changed-pagination")) {
                ObjectNode root = (ObjectNode) JSON.readTree(second.path("response").asText());
                ((ObjectNode) root.path("pagination")).put("object_count", 999);
                second.put("response", root.toString());
            }
            List<ObjectNode> steps = new ArrayList<>();
            if (!organization)
                steps.add(page("organizations", null, null, null, null, record("o", "")));
            if (attendee) steps.add(page("events", "o", null, null, null, record("e", "")));
            steps.add(first);
            steps.add(second);
            if (!mode.startsWith("changed-")) steps.add(page(resource, org, event, CURSOR, null));
            program("probe-" + mode, steps);
            success(engine.probe(mode));
            consumed("probe-" + mode, steps.size());
        }
        program("probe-zero", List.of());
        success(engine.probe("zero"));
        consumed("probe-zero", 0);
    }

    private static String record(String id, String extra) {
        return "{\"id\":" + JSON.getNodeFactory().textNode(id) + extra + "}";
    }

    private static JsonNode expected(
            String resource, String org, String event, String id, String time, String raw)
            throws IOException {
        ObjectNode row = JSON.createObjectNode().put("resource", resource);
        if (org == null) row.putNull("organization_id");
        else row.put("organization_id", org);
        if (event == null) row.putNull("event_id");
        else row.put("event_id", event);
        if (id == null) row.putNull("id");
        else row.put("id", id);
        if (time == null) row.putNull("record_time");
        else row.put("record_time", time);
        row.set("record", JSON.readTree(raw));
        return row;
    }

    private static ObjectNode singleton(String event, String raw) {
        return JSON.createObjectNode()
                .put("path", "/v3/events/" + event + "/ticket_buyer_settings/")
                .put("response", raw);
    }

    private static ObjectNode page(
            String resource,
            String org,
            String event,
            String incoming,
            String next,
            String... rows) {
        String path, field;
        switch (resource) {
            case "organizations":
                path = "/v3/users/me/organizations/";
                field = "organizations";
                break;
            case "events":
                path = "/v3/organizations/" + org + "/events/";
                field = "events";
                break;
            case "attendees":
                path = "/v3/events/" + event + "/attendees/";
                field = "attendees";
                break;
            case "orders":
                path = "/v3/organizations/" + org + "/orders/";
                field = "orders";
                break;
            case "organizations_members":
                path = "/v3/organizations/" + org + "/members/";
                field = "members";
                break;
            case "organizations_roles":
                path = "/v3/organizations/" + org + "/roles/";
                field = "roles";
                break;
            case "default_questions":
                path = "/v3/events/" + event + "/canned_questions/";
                field = "questions";
                break;
            case "custom_questions":
                path = "/v3/events/" + event + "/questions/";
                field = "questions";
                break;
            case "ticket_classes":
                path = "/v3/events/" + event + "/ticket_classes/";
                field = "ticket_classes";
                break;
            case "available_ticket_classes":
                path = "/v3/events/" + event + "/ticket_classes/for_sale/";
                field = "ticket_classes";
                break;
            case "venues":
                path = "/v3/organizations/" + org + "/venues/";
                field = "venues";
                break;
            case "categories":
                path = "/v3/categories/";
                field = "categories";
                break;
            case "formats":
                path = "/v3/formats/";
                field = "formats";
                break;
            default:
                throw new IllegalArgumentException("unknown independent fixture resource");
        }
        ObjectNode root = JSON.createObjectNode();
        ArrayNode array = root.putArray(field);
        for (String raw : rows)
            try {
                array.add(JSON.readTree(raw));
            } catch (IOException bad) {
                throw new IllegalArgumentException("invalid independent fixture", bad);
            }
        ObjectNode pagination = root.putObject("pagination").put("has_more_items", next != null);
        if (next != null) pagination.put("continuation", next);
        ObjectNode
                step = JSON.createObjectNode().put("path", path).put("response", root.toString()),
                query = step.putObject("query");
        if (resource.equals("events")) query.put("page_size", "50");
        if (resource.equals("attendees") || resource.equals("orders"))
            query.put("changed_since", FIRST);
        if (resource.equals("default_questions")) query.put("include_all", "true");
        if (incoming != null) query.put("continuation", incoming);
        return step;
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running = tasks.submit(() -> s.runJob(engine, id, false));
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
            assertTrue(parsed.isObject() && parsed.size() == 6, line);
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
        return settings.runJob(engine, jobId(), false);
    }

    private void fails(Settings settings, List<ObjectNode> steps, String reason) throws Exception {
        program(settings.name, steps);
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(EventbritePeer.SECRET), "private Bearer token leaked");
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
                                EventbritePeer.PASSWORD,
                                "-keypass",
                                EventbritePeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, EventbritePeer.PASSWORD.toCharArray());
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
     * Supplies native resource selections, UTC windows and bounded ownership discovery options.
     *
     * <p>Synthetic API keys are passed as individual command arguments.
     */
    private static final class Settings {
        final String name;
        String trust = EventbriteIT.trust,
                config = "/eventbrite.conf",
                resources = "categories",
                start = FIRST,
                end = LAST,
                override;
        Object overrideValue;
        int page = 50,
                pages = 10000,
                maxRows = 20000,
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

        private Container.ExecResult runJob(Engine engine, String id, boolean restore)
                throws Exception {
            // The container discovers plugins before the CLI applies job variables.
            Path template = ContainerUtil.getResourcesFile(config).toPath();
            String document = Files.readString(template);
            String marker = "Eventbrite {}";
            if (!document.contains(marker)) {
                throw new IOException("Missing Eventbrite source in " + config);
            }
            Path job = Files.createTempFile(template.getParent(), "eventbrite-job-", ".conf");
            try {
                Files.writeString(job, document.replace(marker, "Eventbrite " + source()));
                String resource = "/" + job.getFileName();
                String[] variables = {
                    "api.output=" + name, "api.private_token=" + EventbritePeer.SECRET
                };
                return restore
                        ? engine.restoreJob(resource, id, variables)
                        : engine.executeJob(resource, id, variables);
            } finally {
                Files.deleteIfExists(job);
            }
        }

        private ObjectNode source() {
            ObjectNode source =
                    JSON.createObjectNode()
                            .put("parallelism", 1)
                            .put("plugin_output", "eventbrite_rows")
                            .put("private_token", "${api.private_token}")
                            .put("tls_trust_certificate", trust)
                            .put("start_date", start)
                            .put("page_size", page)
                            .put("max_pages_per_resource", pages)
                            .put("max_rows_per_response", maxRows)
                            .put("max_subjects", subjects)
                            .put("max_response_bytes", bytes)
                            .put("connect_timeout_ms", connect)
                            .put("request_timeout_ms", timeout)
                            .put("operation_timeout_ms", operation)
                            .put("max_retries", retries)
                            .put("max_retry_delay_ms", retryDelay);
            if (end != null) source.put("end_date", end);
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
        private static final String PEER = "/tmp/eventbrite-peer";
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
            container.withExtraHost(EventbritePeer.HOST, "127.0.0.1");
            container.withExtraHost("eventbrite-trap.invalid", "127.0.0.1");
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
                stage(container, EventbritePeer.class);
                stage(container, EventbriteRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java Eventbrite fixture", failure);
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
                    EventbritePeer.class.getName(),
                    PEER);
        }

        private Container.ExecResult probe(String mode) throws Exception {
            ContainerUtil.copyConnectorJarToContainer(
                    server,
                    "/eventbrite.conf",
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
                    EventbriteRecoveryProbe.class.getName(),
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
            String path = "/tmp/seatunnel_mnt/eventbrite-" + name;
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
