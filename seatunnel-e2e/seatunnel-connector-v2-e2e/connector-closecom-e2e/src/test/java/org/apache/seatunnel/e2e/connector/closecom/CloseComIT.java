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
package org.apache.seatunnel.e2e.connector.closecom;

import org.apache.seatunnel.shade.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.closecom.CloseComRecoveryProbe;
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
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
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
 * Verifies native CloseCom reads through the real Java 11 Zeta engine and HTTPS.
 *
 * <p>Independent literal provider fixtures cover all 45 resources, per-operation pagination and
 * limits, native typed tasks, filtered connected accounts and complete committed records.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class CloseComIT extends TestSuiteBase {
    private static final ObjectMapper JSON =
            new ObjectMapper()
                    .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
                    .setNodeFactory(JsonNodeFactory.withExactBigDecimals(true));
    private static final String BASE = "/api/v1/";
    private static final Instant START =
            LocalDate.now(ZoneOffset.UTC).minusDays(7).atStartOfDay().toInstant(ZoneOffset.UTC);
    private static final Instant STOP = START.plusSeconds(86400);
    private static final Instant TIME = START.plusSeconds(3600);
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
        trust = identity("trusted", CloseComPeer.HOST);
        wrongTrust = identity("untrusted", CloseComPeer.HOST);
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

    // Each literal operation is independently checked against the current provider specification.
    private static final String[][] WIRES = {
        {"users", "user", "OFFSET", "1000", "1000", "", ""},
        {"lead_custom_fields", "custom_field/lead", "OFFSET", "1000", "1000", "", ""},
        {"contact_custom_fields", "custom_field/contact", "OFFSET", "1000", "1000", "", ""},
        {"opportunity_custom_fields", "custom_field/opportunity", "OFFSET", "1000", "1000", "", ""},
        {"activity_custom_fields", "custom_field/activity", "OFFSET", "1000", "1000", "", ""},
        {"contacts", "contact", "OFFSET", "100", "1000", "", ""},
        {"lead_statuses", "status/lead", "ONCE", "0", "0", "", ""},
        {"opportunity_statuses", "status/opportunity", "ONCE", "0", "0", "", ""},
        {"email_templates", "email_template", "OFFSET", "100", "5000", "", ""},
        {"email_sequences", "sequence", "OFFSET", "1000", "1000", "", ""},
        {"dialer", "dialer", "OFFSET", "100", "100", "", ""},
        {"email_bulk_actions", "bulk_action/email", "OFFSET", "100", "1000", "", ""},
        {
            "sequence_subscription_bulk_actions",
            "bulk_action/sequence_subscription",
            "OFFSET",
            "100",
            "1000",
            "",
            ""
        },
        {"delete_bulk_actions", "bulk_action/delete", "OFFSET", "100", "1000", "", ""},
        {"edit_bulk_actions", "bulk_action/edit", "OFFSET", "100", "1000", "", ""},
        {"integration_links", "integration_link", "ONCE", "0", "0", "", ""},
        {"pipelines", "pipeline", "ONCE", "0", "0", "", ""},
        {"send_as", "send_as", "ONCE", "0", "0", "", ""},
        {"custom_activities", "custom_activity", "ONCE", "0", "0", "", ""},
        {"roles", "role", "ONCE", "0", "0", "", ""},
        {"smart_views", "saved_search", "OFFSET", "100", "600", "", ""},
        {"leads", "lead", "OFFSET", "200", "200", "date_updated", ""},
        {"opportunities", "opportunity", "OFFSET", "250", "250", "date_updated", ""},
        {"events", "event", "CURSOR", "50", "50", "date_updated", ""},
        {"created_activities", "activity/created", "OFFSET", "100", "100", "date_created", ""},
        {"note_activities", "activity/note", "OFFSET", "100", "100", "date_created", ""},
        {
            "email_thread_activities",
            "activity/emailthread",
            "OFFSET",
            "100",
            "100",
            "date_created",
            ""
        },
        {"email_activities", "activity/email", "OFFSET", "100", "100", "date_created", ""},
        {"sms_activities", "activity/sms", "OFFSET", "100", "100", "date_created", ""},
        {"call_activities", "activity/call", "OFFSET", "100", "100", "date_created", ""},
        {"meeting_activities", "activity/meeting", "OFFSET", "100", "100", "date_created", ""},
        {
            "lead_status_change_activities",
            "activity/status_change/lead",
            "OFFSET",
            "100",
            "100",
            "date_created",
            ""
        },
        {
            "opportunity_status_change_activities",
            "activity/status_change/opportunity",
            "OFFSET",
            "100",
            "100",
            "date_created",
            ""
        },
        {
            "task_completed_activities",
            "activity/task_completed",
            "OFFSET",
            "100",
            "100",
            "date_created",
            ""
        },
        {"lead_tasks", "task", "OFFSET", "1000", "1000", "date_created", "lead"},
        {
            "incoming_email_tasks",
            "task",
            "OFFSET",
            "1000",
            "1000",
            "date_created",
            "incoming_email"
        },
        {
            "email_followup_tasks",
            "task",
            "OFFSET",
            "1000",
            "1000",
            "date_created",
            "email_followup"
        },
        {"missed_call_tasks", "task", "OFFSET", "1000", "1000", "date_created", "missed_call"},
        {
            "answered_detached_call_tasks",
            "task",
            "OFFSET",
            "1000",
            "1000",
            "date_created",
            "answered_detached_call"
        },
        {"voicemail_tasks", "task", "OFFSET", "1000", "1000", "date_created", "voicemail"},
        {
            "opportunity_due_tasks",
            "task",
            "OFFSET",
            "1000",
            "1000",
            "date_created",
            "opportunity_due"
        },
        {"incoming_sms_tasks", "task", "OFFSET", "1000", "1000", "date_created", "incoming_sms"},
        {"google_connected_accounts", "connected_account", "ONCE", "0", "0", "", "google"},
        {
            "custom_email_connected_accounts",
            "connected_account",
            "ONCE",
            "0",
            "0",
            "",
            "custom_email"
        },
        {"zoom_connected_accounts", "connected_account", "ONCE", "0", "0", "", "zoom"}
    };

    @Test
    void exportsAll45CollectionsWithTheirNativeRoutesDefaultsTypesAndExactThreeColumns()
            throws Exception {
        for (String[] w : WIRES) {
            Settings s = new Settings("all-" + w[0], w[0]);
            String time = w[5].isEmpty() ? null : TIME.atOffset(ZoneOffset.ofHours(3)).toString();
            String row = record("native", w[5], time, w[6], EXTRA);
            String[] rows =
                    w[1].equals("connected_account")
                            ? new String[] {
                                record("google", "", null, "google", ""),
                                record("custom_email", "", null, "custom_email", ""),
                                record("zoom", "", null, "zoom", "")
                            }
                            : new String[] {row};
            if (w[1].equals("connected_account")) {
                row = record(w[6], "", null, w[6], "");
            }
            program(s.name, List.of(operation(w, null, false, rows)));
            success(run(s));
            consumed(s.name, 1);
            assertRows(
                    s.name,
                    List.of(
                            expected(
                                    w[1].equals("connected_account") ? w[6] : "native",
                                    w[5].isEmpty() ? null : TIME.toString(),
                                    row)));
        }
    }

    @Test
    void advancesOffsetsByActualRawCountAndStopsOnAnExplicitFullFinalPage() throws Exception {
        Settings s = new Settings("raw-offset", "users");
        s.pageSize = 2;
        s.config = "/closecom-sized.conf";
        String a = record("A", "", null, "", EXTRA),
                b = record("B", "", null, "", ""),
                c = record("C", "", null, "", "");
        program(s.name, List.of(offset("user", 0, 2, true, a), offset("user", 1, 2, false, b, c)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(expected("A", null, a), expected("B", null, b), expected("C", null, c)));
    }

    @Test
    void handlesTheCurrentUnpagedRolesAndMixedConnectedAccountEndpointWithoutInventedQueries()
            throws Exception {
        Settings role = new Settings("roles-unpaged", "roles");
        role.pageSize = 5000;
        role.config = "/closecom-sized.conf";
        String row = record("role-one", "", null, "", EXTRA);
        program(role.name, List.of(once("role", row)));
        success(run(role));
        consumed(role.name, 1);
        assertRows(role.name, List.of(expected("role-one", null, row)));
        Settings s = new Settings("accounts-filter", "google_connected_accounts");
        String wanted = record("G", "", null, "google", EXTRA);
        program(
                s.name,
                List.of(
                        once(
                                "connected_account",
                                record("E", "", null, "custom_email", ""),
                                record("Z", "", null, "zoom", ""),
                                wanted)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("G", null, wanted)));
    }

    @Test
    void usesOffsetPagingForSmartViewsAndFailsWhenItsDocumentedSkipCapWouldBeExceeded()
            throws Exception {
        Settings s = new Settings("smart-cap", "smart_views");
        s.config = "/closecom-sized.conf";
        s.pageSize = 600;
        List<String> rows = new ArrayList<>();
        for (int i = 0; i < 600; i++) {
            rows.add(record("V" + i, "", null, "", ""));
        }
        fails(
                s,
                List.of(
                        offset("saved_search", 0, 600, true, rows.toArray(new String[0])),
                        offset("saved_search", 600, 600, true, record("tail", "", null, "", ""))),
                "Close.com");
    }

    @Test
    void rejectsConfiguredPageSizesAboveEachPagedOperationLimitBeforeNetwork() throws Exception {
        for (String[] w : WIRES) {
            if (w[2].equals("ONCE")) {
                continue;
            }
            Settings s = new Settings("cap-" + w[0], w[0]);
            s.config = "/closecom-sized.conf";
            s.pageSize = Integer.parseInt(w[4]) + 1;
            fails(s, List.of(), "page_size");
        }
    }

    @Test
    void normalizesAll21CursorFieldsAndKeepsStaticTimestampLikePayloadFieldsUntouched()
            throws Exception {
        Settings s = new Settings("legacy-time", "leads");
        String raw =
                record(
                        "L",
                        "date_updated",
                        TIME.toString().replace("T", " ").replace("Z", ""),
                        "",
                        EXTRA);
        program(s.name, List.of(offset("lead", 0, 200, false, raw)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("L", TIME.toString(), raw)));
        s = new Settings("static-date-field", "users");
        raw = record("U", "date_updated", "not-a-time", "", EXTRA);
        program(s.name, List.of(offset("user", 0, 1000, false, raw)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("U", null, raw)));
    }

    @Test
    void appliesInclusiveLocalLeadBoundsWithoutAlteringProviderRawOffsets() throws Exception {
        Settings s = new Settings("lead-window", "leads").window();
        String before = record("before", "date_updated", START.minusNanos(1).toString(), "", ""),
                lower = record("lower", "date_updated", START.toString(), "", ""),
                upper = record("upper", "date_updated", STOP.toString(), "", ""),
                after = record("after", "date_updated", STOP.plusNanos(1).toString(), "", "");
        program(
                s.name,
                List.of(
                        offset("lead", 0, 200, true, before, lower),
                        offset("lead", 2, 200, false, upper, after)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(
                s.name,
                List.of(
                        expected("lower", START.toString(), lower),
                        expected("upper", STOP.toString(), upper)));
    }

    @Test
    void sendsExclusiveServerBoundsForEveryActivityOpportunityAndTaskCollection() throws Exception {
        for (String[] w : WIRES) {
            if (w[5].isEmpty() || w[0].equals("leads") || w[0].equals("events")) {
                continue;
            }
            Settings s = new Settings("server-window-" + w[0], w[0]).window();
            String lower = record("lower", w[5], START.toString(), w[6], ""),
                    middle = record("middle", w[5], TIME.toString(), w[6], EXTRA),
                    upper = record("upper", w[5], STOP.toString(), w[6], "");
            ObjectNode step = operation(w, null, false, lower, middle, upper);
            step.put(
                    "query",
                    step.path("query").asText()
                            + "&"
                            + w[5]
                            + "__gt="
                            + encode(START.toString())
                            + "&"
                            + w[5]
                            + "__lte="
                            + encode(STOP.toString()));
            program(s.name, List.of(step));
            success(run(s));
            consumed(s.name, 1);
            assertRows(
                    s.name,
                    List.of(
                            expected("middle", TIME.toString(), middle),
                            expected("upper", STOP.toString(), upper)));
        }
    }

    @Test
    void sendsEventDateFiltersOnlyOnTheFirstPageAndStillFiltersEveryContinuationLocally()
            throws Exception {
        Settings s = new Settings("event-window", "events").window();
        String a = record("A", "date_updated", TIME.toString(), "", ""),
                old = record("old", "date_updated", START.minusSeconds(1).toString(), "", ""),
                lower = record("lower", "date_updated", START.toString(), "", ""),
                b = record("B", "date_updated", STOP.toString(), "", EXTRA);
        String cursor = "https://closecom-trap.invalid/?key=+/=&next";
        program(
                s.name,
                List.of(
                        event(null, cursor, a)
                                .put(
                                        "query",
                                        "_limit=50&date_updated__gt="
                                                + encode(START.toString())
                                                + "&date_updated__lte="
                                                + encode(STOP.toString())),
                        event(cursor, "second", old, lower),
                        event("second", null, b)));
        success(run(s));
        consumed(s.name, 3);
        assertRows(
                s.name,
                List.of(expected("A", TIME.toString(), a), expected("B", STOP.toString(), b)));
    }

    @Test
    void clampsIncrementalLookbackToTheExplicitLowerWindowAndKeepsTimestampTies() throws Exception {
        Settings s = new Settings("lookback", "leads");
        s.config = "/closecom-incremental.conf";
        s.incremental = START.plusSeconds(2).toString();
        s.lookback = 5;
        String a = record("A", "date_updated", START.toString(), "", ""),
                b = record("B", "date_updated", START.toString(), "", EXTRA);
        String old = record("too-old", "date_updated", START.minusSeconds(1).toString(), "", "");
        program(s.name, List.of(offset("lead", 0, 200, false, old, a, b)));
        success(run(s));
        consumed(s.name, 1);
        assertRows(
                s.name,
                List.of(expected("A", START.toString(), a), expected("B", START.toString(), b)));
    }

    @Test
    void continuesEmptyEventPagesButRejectsMissingNumericAndRepeatedOpaqueCursors()
            throws Exception {
        Settings s = new Settings("event-empty", "events");
        String row = record("E", "date_updated", TIME.toString(), "", EXTRA);
        program(s.name, List.of(event(null, "A"), event("A", null, row)));
        success(run(s));
        consumed(s.name, 2);
        assertRows(s.name, List.of(expected("E", TIME.toString(), row)));
        fails(
                new Settings("cursor-repeat", "events"),
                List.of(event(null, "A"), event("A", "B"), event("B", "A")),
                "Close.com");
        for (String bad :
                List.of(
                        "{\"data\":[]}",
                        "{\"data\":[],\"cursor_next\":7}",
                        "{\"data\":[],\"cursor_next\":\"\"}")) {
            fails(
                    new Settings("bad-cursor-" + Math.abs(bad.hashCode()), "events"),
                    List.of(event(null, null).put("response", bad)),
                    "Close.com");
        }
    }

    @Test
    void rejectsContradictoryPagingMetadataEmptyMorePagesAndRepeatedRawPages() throws Exception {
        for (String bad :
                List.of(
                        "{\"data\":[]}",
                        "{\"data\":[],\"has_more\":\"false\"}",
                        "{\"data\":[],\"has_more\":true}")) {
            fails(
                    new Settings("bad-offset-" + Math.abs(bad.hashCode()), "users"),
                    List.of(offset("user", 0, 1000, false).put("response", bad)),
                    "Close.com");
        }
        String row = record("same", "", null, "", "");
        fails(
                new Settings("repeat-page", "users"),
                List.of(offset("user", 0, 1000, true, row), offset("user", 1, 1000, true, row)),
                "Close.com");
        fails(
                new Settings("once-more", "roles"),
                List.of(once("role").put("response", "{\"data\":[],\"has_more\":true}")),
                "Close.com");
        fails(
                new Settings("once-cursor", "roles"),
                List.of(
                        once("role")
                                .put("response", "{\"data\":[],\"cursor_next\":\"unexpected\"}")),
                "Close.com");
    }

    @Test
    void validatesEveryNativeIdentityTimestampAndSelectedTaskTypeBeforeAnyRows() throws Exception {
        for (String row : List.of("null", "{}", "{\"id\":7}", "{\"id\":\" \"}")) {
            fails(
                    new Settings("bad-id-" + Math.abs(row.hashCode()), "users"),
                    List.of(offset("user", 0, 1000, false, row)),
                    "Close.com");
        }
        fails(
                new Settings("bad-time", "leads"),
                List.of(
                        offset(
                                "lead",
                                0,
                                200,
                                false,
                                record("L", "date_updated", "not-a-time", "", ""))),
                "Close.com");
        fails(
                new Settings("wrong-type", "lead_tasks"),
                List.of(
                        get(
                                "task",
                                "_skip=0&_limit=1000&_type=lead&_order_by=date_created",
                                envelope(
                                        false,
                                        null,
                                        record(
                                                "T",
                                                "date_created",
                                                TIME.toString(),
                                                "incoming_email",
                                                "")))),
                "Close.com");
        fails(
                new Settings("missing-type", "lead_tasks"),
                List.of(
                        get(
                                "task",
                                "_skip=0&_limit=1000&_type=lead&_order_by=date_created",
                                envelope(
                                        false,
                                        null,
                                        record("T", "date_created", TIME.toString(), "", "")))),
                "Close.com");
    }

    @Test
    void boundsAllAcceptedPagesAndNeverTruncatesAnOverfullProviderPage() throws Exception {
        Settings pages = new Settings("page-budget", "users");
        pages.pages = 1;
        fails(
                pages,
                List.of(offset("user", 0, 1000, true, record("A", "", null, "", ""))),
                "max_pages");
        Settings over = new Settings("over-page", "users");
        over.config = "/closecom-sized.conf";
        over.pageSize = 1;
        fails(
                over,
                List.of(
                        offset(
                                "user",
                                0,
                                1,
                                false,
                                record("A", "", null, "", ""),
                                record("B", "", null, "", ""))),
                "Close.com");
    }

    @Test
    void honorsFractionalRateLimitHeadersAndLegacyFallbackWithinTheReadDeadline() throws Exception {
        Settings s = new Settings("vendor-rate", "users");
        s.attempts = 2;
        program(
                s.name,
                List.of(
                        offset("user", 0, 1000, false)
                                .put("status", 429)
                                .put("response", "{\"rate_reset\":1.2}"),
                        offset("user", 0, 1000, false)));
        success(run(s));
        consumed(s.name, 2);
        delayAtLeast(s.name, 1200);
        Settings current = new Settings("ratelimit-header", "users");
        current.attempts = 2;
        current.request = 4000;
        current.operation = 5000;
        program(
                current.name,
                List.of(
                        offset("user", 0, 1000, false)
                                .put("status", 429)
                                .put("RateLimit", "limit=100, remaining=0, reset=1.2")
                                .put("Retry-After", "30")
                                .put("response", "{\"rate_reset\":30}"),
                        offset("user", 0, 1000, false)));
        success(run(current));
        consumed(current.name, 2);
        delayAtLeast(current.name, 1200);
        Settings retry = new Settings("retry-after", "users");
        retry.attempts = 2;
        program(
                retry.name,
                List.of(
                        offset("user", 0, 1000, false)
                                .put("status", 429)
                                .put("Retry-After", "1")
                                .put("response", "{}"),
                        offset("user", 0, 1000, false)));
        success(run(retry));
        consumed(retry.name, 2);
        delayAtLeast(retry.name, 1000);
        Settings deadline = new Settings("rate-deadline", "users");
        deadline.attempts = 2;
        deadline.operation = 2000;
        fails(
                deadline,
                List.of(
                        offset("user", 0, 1000, false)
                                .put("status", 429)
                                .put("response", "{\"rate_reset\":30}")),
                "Close.com");
    }

    @Test
    void retriesOnlyEligibleReadsAndNeverLeaksKeysOrProviderErrorPayloads() throws Exception {
        Settings s = new Settings("transient", "users");
        s.attempts = 2;
        program(
                s.name,
                List.of(
                        offset("user", 0, 1000, false).put("status", 503),
                        offset("user", 0, 1000, false)));
        success(run(s));
        consumed(s.name, 2);
        fails(
                new Settings("exhausted", "users"),
                List.of(offset("user", 0, 1000, false).put("status", 503)),
                "Close.com");
        for (int code : new int[] {400, 401, 403, 404}) {
            Settings denied = new Settings("denied-" + code, "users");
            denied.attempts = 3;
            fails(
                    denied,
                    List.of(
                            offset("user", 0, 1000, false)
                                    .put("status", code)
                                    .put("response", "private-provider-message")),
                    "Close.com");
        }
    }

    @Test
    void preservesCompressedRecordsAndRejectsMalformedUtf8JsonAndResponseSizeOverflow()
            throws Exception {
        Settings s = new Settings("gzip", "users");
        String row = record("U", "", null, "", EXTRA);
        program(s.name, List.of(offset("user", 0, 1000, false, row).put("mode", "gzip")));
        success(run(s));
        consumed(s.name, 1);
        assertRows(s.name, List.of(expected("U", null, row)));
        for (String mode : List.of("json", "gzip")) {
            Settings small = new Settings("body-" + mode, "users");
            small.bytes = 1024;
            fails(
                    small,
                    List.of(
                            offset(
                                            "user",
                                            0,
                                            1000,
                                            false,
                                            record(
                                                    "large",
                                                    "",
                                                    null,
                                                    "",
                                                    ",\"text\":\"" + "x".repeat(4096) + "\""))
                                    .put("mode", mode)),
                    "Close.com");
        }
        fails(
                new Settings("bad-coding", "users"),
                List.of(offset("user", 0, 1000, false).put("encoding", "br")),
                "Close.com");
        for (String bad :
                List.of(
                        "[]",
                        "{broken",
                        "{\"data\":[],\"has_more\":false} {}",
                        "{\"data\":[],\"data\":[],\"has_more\":false}")) {
            fails(
                    new Settings("bad-json-" + Math.abs(bad.hashCode()), "users"),
                    List.of(offset("user", 0, 1000, false).put("response", bad)),
                    "Close.com");
        }
        fails(
                new Settings("bad-utf8", "users"),
                List.of(
                        offset("user", 0, 1000, false)
                                .put(
                                        "bytes",
                                        Base64.getEncoder()
                                                .encodeToString(
                                                        new byte[] {
                                                            '{',
                                                            '"',
                                                            'x',
                                                            '"',
                                                            ':',
                                                            '"',
                                                            (byte) 0xc3,
                                                            (byte) 0x28,
                                                            '"',
                                                            '}'
                                                        }))),
                "Close.com");
    }

    @Test
    void rejectsInvalidResourcesCredentialsDateScopesAndBudgetsBeforeHttp() throws Exception {
        fails(new Settings("unknown", "unknown"), List.of(), "resource");
        Settings s = new Settings("bad-key", "users");
        s.token = "invalid:key";
        fails(s, List.of(), "api_key");
        s = new Settings("static-window", "roles").window();
        fails(s, List.of(), "Close.com");
        s = new Settings("reversed", "leads").window();
        s.end = START.minusSeconds(1).toString();
        fails(s, List.of(), "Close.com");
        s = new Settings("bad-date", "leads").window();
        s.start = "2026-02-30";
        fails(s, List.of(), "Close.com");
        s = new Settings("zero-pages", "users");
        s.pages = 0;
        fails(s, List.of(), "max_pages");
        s = new Settings("zero-attempts", "users");
        s.attempts = 0;
        fails(s, List.of(), "max_attempts");
    }

    @Test
    void verifiesCertificateTrustAndHostnameAndRefusesRedirectCredentialForwarding()
            throws Exception {
        Settings ca = new Settings("wrong-ca", "users");
        ca.trust = wrongTrust;
        fails(ca, List.of(), "Close.com");
        selectIdentity("wrong-name");
        try {
            Settings san = new Settings("wrong-san", "users");
            san.trust = wrongNameTrust;
            fails(san, List.of(), "Close.com");
        } finally {
            selectIdentity("trusted");
        }
        fails(
                new Settings("redirect", "users"),
                List.of(offset("user", 0, 1000, false).put("status", 302).put("mode", "redirect")),
                "HTTP 302");
    }

    @Test
    void boundsContinuousBodyTrafficAndClosesItsSocketAtTheDeadline() throws Exception {
        Settings s = new Settings("deadline", "users");
        s.request = 2000;
        s.operation = 3000;
        fails(s, List.of(offset("user", 0, 1000, false).put("mode", "trickle")), "Close.com");
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until(() -> engine.exists(s.name + ".disconnect"));
        long start = Long.parseLong(engine.lines(s.name + ".started").get(0)),
                end = Long.parseLong(engine.lines(s.name + ".disconnect").get(0));
        assertTrue(end - start < 6000);
        assertRows(s.name, List.of());
    }

    @Test
    void cancelsTheActualEngineJobWithoutPublishingAPartialResponse() throws Exception {
        Settings s = new Settings("cancel", "users");
        program(s.name, List.of(offset("user", 0, 1000, false).put("mode", "trickle")));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/closecom.conf", id, s.variables()));
        try {
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".started"));
            success(engine.cancelJob(id));
            running.get(30, TimeUnit.SECONDS);
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> engine.exists(s.name + ".disconnect"));
            assertRows(s.name, List.of());
            consumed(s.name, 1);
        } finally {
            if (!running.isDone()) {
                engine.cancelJob(id);
                running.cancel(true);
            }
        }
    }

    @Test
    void restoresAnOffsetSavepointWithoutRereadingCommittedPages() throws Exception {
        Settings s = new Settings("offset-savepoint", "users");
        String first = record("first", "", null, "", ""),
                second = record("second", "", null, "", "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                offset("user", 0, 1000, true, first),
                                offset("user", 1, 1000, false, second).put("mode", "partial")));
        program("offset-restored", List.of(offset("user", 1, 1000, false, second)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("offset-restored", 1);
        assertRows(
                s.name, List.of(expected("first", null, first), expected("second", null, second)));
    }

    @Test
    void restoresFilteredRawOffsetAndFrozenBoundsInsteadOfCountingOnlyEmittedRows()
            throws Exception {
        Settings s = new Settings("filtered-savepoint", "leads").window();
        String old = record("old", "date_updated", START.minusSeconds(1).toString(), "", ""),
                first = record("first", "date_updated", TIME.toString(), "", ""),
                second = record("second", "date_updated", STOP.toString(), "", "");
        String id =
                saveBlocked(
                        s,
                        List.of(
                                offset("lead", 0, 200, true, old, first),
                                offset("lead", 2, 200, false, second).put("mode", "partial")));
        program("filtered-restored", List.of(offset("lead", 2, 200, false, second)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("filtered-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("first", TIME.toString(), first),
                        expected("second", STOP.toString(), second)));
    }

    @Test
    void restoresAnEventCursorWithoutResendingItsFirstPageDateFilters() throws Exception {
        Settings s = new Settings("event-savepoint", "events").window();
        String first = record("first", "date_updated", TIME.toString(), "", ""),
                second = record("second", "date_updated", STOP.toString(), "", "");
        ObjectNode initial =
                event(null, "next", first)
                        .put(
                                "query",
                                "_limit=50&date_updated__gt="
                                        + encode(START.toString())
                                        + "&date_updated__lte="
                                        + encode(STOP.toString()));
        String id =
                saveBlocked(
                        s, List.of(initial, event("next", null, second).put("mode", "partial")));
        program("event-restored", List.of(event("next", null, second)));
        success(engine.restoreJob(s.config, id, s.variables()));
        consumed("event-restored", 1);
        assertRows(
                s.name,
                List.of(
                        expected("first", TIME.toString(), first),
                        expected("second", STOP.toString(), second)));
    }

    @Test
    void restoresATerminalSourceWithoutAuthenticatedTrafficOrDuplicateCommittedRows()
            throws Exception {
        Settings s = new Settings("terminal-savepoint", "roles");
        String row = record("role", "", null, "", EXTRA);
        List<JsonNode> wanted = List.of(expected("role", null, row));
        program(s.name, List.of(once("role", row)));
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob("/closecom-terminal.conf", id, s.variables()));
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
                tasks.submit(() -> engine.restoreJob("/closecom-terminal.conf", id, s.variables()));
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
    void replaysOnlyThe33rdRawRowAndRejectsChangedPublishedUnpublishedOrFilteredData()
            throws Exception {
        for (String mode :
                List.of(
                        "resume",
                        "changed-prefix",
                        "changed-suffix",
                        "filtered-resume",
                        "filtered-changed")) {
            boolean filtered = mode.startsWith("filtered");
            List<String> rows = new ArrayList<>();
            for (int i = 0; i < 33; i++) {
                rows.add(
                        record(
                                "R" + i,
                                filtered ? "date_updated" : "",
                                filtered
                                        ? (i < 32 ? START.minusSeconds(1) : TIME).toString()
                                        : null,
                                "",
                                ",\"description\":\"synthetic-response-record\""));
            }
            List<String> replay = new ArrayList<>(rows);
            if (mode.contains("changed")) {
                int at = mode.equals("changed-suffix") ? 32 : 0;
                replay.set(at, replay.get(at).replace("R" + at, "CHANGED"));
            }
            String route = filtered ? "lead" : "user";
            String name = "reader-" + mode;
            program(
                    name,
                    List.of(
                            offset(route, 0, 50, false, rows.toArray(new String[0])),
                            offset(route, 0, 50, false, replay.toArray(new String[0]))));
            success(engine.probe(mode));
            consumed(name, 2);
        }
        program("reader-zero", List.of());
        success(engine.probe("zero"));
        consumed("reader-zero", 0);
    }

    private String saveBlocked(Settings s, List<ObjectNode> steps) throws Exception {
        program(s.name, steps);
        String id = jobId();
        Future<Container.ExecResult> running =
                tasks.submit(() -> engine.executeJob(s.config, id, s.variables()));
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

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static String record(String id, String field, String time, String type, String extra) {
        return "{\"id\":\""
                + id
                + "\""
                + (field.isEmpty() ? "" : ",\"" + field + "\":\"" + time + "\"")
                + (type.isEmpty() ? "" : ",\"_type\":\"" + type + "\"")
                + extra
                + "}";
    }

    private static ObjectNode get(String path, String query, String reply) {
        return JSON.createObjectNode()
                .put("path", BASE + path + "/")
                .put("query", query)
                .put("response", reply);
    }

    private static String envelope(boolean more, String cursor, String... rows) {
        return "{\"data\":["
                + String.join(",", rows)
                + "],\"has_more\":"
                + more
                + (cursor == null
                        ? ""
                        : ",\"cursor_next\":" + JSON.getNodeFactory().textNode(cursor))
                + "}";
    }

    private static ObjectNode offset(
            String path, long skip, int limit, boolean more, String... rows) {
        return get(path, "_skip=" + skip + "&_limit=" + limit, envelope(more, null, rows));
    }

    private static ObjectNode once(String path, String... rows) {
        return get(path, "", "{\"data\":[" + String.join(",", rows) + "]}");
    }

    private static ObjectNode event(String cursor, String next, String... rows) {
        return get(
                "event",
                "_limit=50" + (cursor == null ? "" : "&_cursor=" + encode(cursor)),
                "{\"data\":["
                        + String.join(",", rows)
                        + "],\"cursor_next\":"
                        + (next == null ? "null" : JSON.getNodeFactory().textNode(next))
                        + "}");
    }

    private static ObjectNode operation(
            String[] wire, String cursor, boolean more, String... rows) {
        if (wire[2].equals("CURSOR")) {
            return event(cursor, null, rows);
        }
        if (wire[2].equals("ONCE")) {
            return once(wire[1], rows);
        }
        ObjectNode result = offset(wire[1], 0, Integer.parseInt(wire[3]), more, rows);
        String query = result.path("query").asText();
        if (wire[1].equals("task")) {
            query += "&_type=" + wire[6] + "&_order_by=date_created";
        } else if (wire[0].equals("opportunities")) {
            query += "&_order_by=date_updated";
        }
        return result.put("query", query);
    }

    private static JsonNode expected(String id, String time, String payload) throws IOException {
        ObjectNode row = JSON.createObjectNode().put("entity_id", id).put("cursor_timestamp", time);
        row.set("data", JSON.readTree(payload));
        return row;
    }

    private void assertRows(String name, List<JsonNode> expected) throws Exception {
        Map<JsonNode, Integer> actual = new HashMap<>(), wanted = new HashMap<>();
        for (String line : engine.rows(name)) {
            JsonNode parsed = JSON.readTree(line);
            assertTrue(parsed.isObject() && parsed.size() == 3, line);
            assertTrue(parsed.path("data").isTextual(), line);
            ObjectNode row = (ObjectNode) parsed;
            row.set("data", JSON.readTree(parsed.path("data").textValue()));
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
        Container.ExecResult result = run(settings);
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains(reason), output);
        assertFalse(output.contains(CloseComPeer.TOKEN), "data API key leaked");
        assertFalse(
                output.contains(
                        Base64.getEncoder()
                                .encodeToString(
                                        (CloseComPeer.TOKEN + ":")
                                                .getBytes(StandardCharsets.UTF_8))),
                "Basic credential leaked");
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
                                CloseComPeer.PASSWORD,
                                "-keypass",
                                CloseComPeer.PASSWORD)
                        .redirectErrorStream(true)
                        .start();
        String output = new String(keytool.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, keytool.waitFor(), output);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(store)) {
            keys.load(input, CloseComPeer.PASSWORD.toCharArray());
        }
        Files.writeString(
                directory.resolve(name + ".pem"),
                "-----BEGIN CERTIFICATE-----\n"
                        + Base64.getMimeEncoder(64, new byte[] {'\n'})
                                .encodeToString(keys.getCertificate("api").getEncoded())
                        + "\n-----END CERTIFICATE-----\n");
        return "/tmp/closecom-peer/" + name + ".pem";
    }

    /**
     * Synthetic job settings with explicit paging and transport limits.
     *
     * <p>Each invocation passes a fresh argument array to the real engine container.
     */
    private static final class Settings {
        final String name;
        final String resource;
        String trust = CloseComIT.trust;
        String token = CloseComPeer.TOKEN;
        int request = 60000;
        int operation = 70000;
        int attempts = 1;
        int bytes = 8388608;
        int pages = 10000;
        Integer pageSize;
        String config = "/closecom.conf";
        String start = START.toString();
        String end = STOP.toString();
        String incremental = START.plusSeconds(600).toString();
        int lookback = 1;

        Settings(String name, String resource) {
            this.name = name;
            this.resource = resource;
        }

        Settings window() {
            config = "/closecom-window.conf";
            return this;
        }

        String[] variables() {
            List<String> values =
                    new ArrayList<>(
                            List.of(
                                    "api.output=" + name,
                                    "api.resource=" + resource,
                                    "api.token=" + token,
                                    "api.certificate=" + trust,
                                    "api.read_timeout=" + request,
                                    "api.deadline=" + operation,
                                    "api.attempts=" + attempts,
                                    "api.bytes=" + bytes,
                                    "api.pages=" + pages,
                                    "api.start=" + start,
                                    "api.end=" + end,
                                    "api.incremental=" + incremental,
                                    "api.lookback=" + lookback));
            if (pageSize != null) {
                values.add("api.page_size=" + pageSize);
            }
            return values.toArray(new String[0]);
        }
    }

    /**
     * Hosts normal packaged plugins and independent Java TLS fixtures in one owned worker.
     *
     * <p>DNS and certificate trust overrides apply only to this integration-test container.
     */
    private static final class Engine extends SeaTunnelContainer {
        private static final String PEER = "/tmp/closecom-peer";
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
            container.withExtraHost(CloseComPeer.HOST, "127.0.0.1");
            container.withExtraHost("closecom-trap.invalid", "127.0.0.1");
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
                stage(container, CloseComPeer.class);
                stage(container, CloseComRecoveryProbe.class);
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
                throw new IOException("Cannot stage the Java CloseCom fixture", failure);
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
                    CloseComPeer.class.getName(),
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
                    CloseComRecoveryProbe.class.getName(),
                    PEER + "/trusted.pem",
                    mode,
                    START.toString(),
                    STOP.toString());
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
            String path = "/tmp/seatunnel_mnt/closecom-" + name;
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
